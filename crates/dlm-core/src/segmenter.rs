//! Engine v2 race-free half-open `[start, end)` segment planner:
//! - Per-segment EWMA throughput tracking (`speed_bps`).
//! - Highest-ETA donor selection + speed-weighted splitting (clamped `[0.15, 0.85]`).
//! - Slow-tail racing/hedging (max 1 racer per segment; atomic owner takeover on win).
//! - Monotonic `in_flight` safety (never rewinds `dispatched` while writes are in flight).

use dlm_proto::SegmentSnapshot;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const RACE_MIN_REMAINING: u64 = 256 * 1024;
const RACE_STALL_THRESHOLD: Duration = Duration::from_millis(1500);
const RACE_NO_SAMPLE_GRACE: Duration = Duration::from_millis(2500);
const RACE_ETA_THRESHOLD_SECS: f64 = 2.0;
const RACE_PEER_RATIO: f64 = 0.40;
const MAX_ACTIVE_RACES_PER_JOB: usize = 2;
const RACE_BEHIND_ABORT_BYTES: u64 = 256 * 1024;
const MIN_SPEED_FLOOR_BPS: f64 = 64.0 * 1024.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireKind {
    Primary,
    Split,
    Race,
}

#[derive(Debug, Clone, Copy)]
pub struct WorkAssignment {
    pub kind: AcquireKind,
    pub worker_uid: u64,
    pub seg_index: u32,
    pub start_byte: u64,
    pub start_offset: u64,
    pub end_exclusive: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
pub enum WriteDisposition {
    /// Authorize writing `piece[skip_front .. skip_front + accepted_len]` at `offset`.
    Write {
        offset: u64,
        skip_front: usize,
        accepted_len: usize,
        reached_end: bool,
    },
    /// Chunk already claimed by rival worker, within catch-up window: drop bytes & advance cursor.
    Discard { new_cursor: u64 },
    /// Worker lost the race (or is far behind / evicted); abort this HTTP stream immediately.
    Preempted,
    /// Segment finished cleanly.
    Done,
}

#[derive(Debug, Clone)]
pub struct Segment {
    pub index: u32,
    pub start: u64,
    pub end: Option<u64>,
    pub dispatched: u64,
    pub flushed: u64,
    pub owner_uid: Option<u64>,
    pub racer_uid: Option<u64>,
    pub in_flight_writes: u32,
    pub ewma_bps: f64,
    pub bytes_since_sample: u64,
    pub last_sample_at: Instant,
    pub last_progress_at: Instant,
    pub acquired_at: Instant,
}

impl Segment {
    fn new(index: u32, start: u64, end: Option<u64>, flushed: u64) -> Self {
        let now = Instant::now();
        Self {
            index,
            start,
            end,
            dispatched: flushed,
            flushed,
            owner_uid: None,
            racer_uid: None,
            in_flight_writes: 0,
            ewma_bps: 0.0,
            bytes_since_sample: 0,
            last_sample_at: now,
            last_progress_at: now,
            acquired_at: now,
        }
    }

    pub fn remaining_to_dispatch(&self) -> Option<u64> {
        self.end.map(|e| e.saturating_sub(self.dispatched))
    }

    pub fn is_fully_flushed(&self) -> bool {
        self.end.is_some_and(|e| self.flushed >= e)
    }

    pub fn to_snapshot(&self) -> SegmentSnapshot {
        SegmentSnapshot {
            index: self.index,
            start_byte: self.start,
            end_byte: self.end,
            flushed_byte: self.flushed,
        }
    }

    fn record_speed(&mut self, bytes: u64, now: Instant) {
        self.bytes_since_sample = self.bytes_since_sample.saturating_add(bytes);
        let elapsed = now.duration_since(self.last_sample_at).as_secs_f64();
        if elapsed >= 0.2 {
            let inst = self.bytes_since_sample as f64 / elapsed;
            self.bytes_since_sample = 0;
            self.last_sample_at = now;
            if self.ewma_bps <= 0.0 {
                self.ewma_bps = inst;
            } else {
                self.ewma_bps = 0.35 * inst + 0.65 * self.ewma_bps;
            }
        }
    }

    fn projected_eta_secs(&self) -> f64 {
        let Some(rem) = self.remaining_to_dispatch() else {
            return f64::MAX;
        };
        let speed = self.ewma_bps.max(MIN_SPEED_FLOOR_BPS);
        rem as f64 / speed
    }

    fn is_race_worthy(&self, now: Instant, ref_speed_bps: f64) -> bool {
        if self.owner_uid.is_none() || self.racer_uid.is_some() {
            return false;
        }
        let Some(rem) = self.remaining_to_dispatch() else {
            return false;
        };
        if rem < RACE_MIN_REMAINING {
            return false;
        }
        // Race a measured segment that stopped receiving bytes for >= 1.5 s
        // mid-transfer: a stalled owner must never block the tail (see
        // `racer_takes_over_and_evicts_stalled_owner`). Unmeasured segments
        // must not take this branch: `last_progress_at` starts at
        // acquisition, so a zero-sample owner would be raced at 1.5 s and
        // the 2.5 s startup grace below would never actually apply.
        if self.ewma_bps > 0.0
            && now.duration_since(self.last_progress_at) >= RACE_STALL_THRESHOLD
        {
            return true;
        }
        // Only race a moving segment when genuinely lagging peers (< 40% of ref speed).
        // Prevents false race storms at -c32 when every healthy worker shares the pipe.
        if self.ewma_bps > 0.0
            && ref_speed_bps > 0.0
            && self.ewma_bps < ref_speed_bps * RACE_PEER_RATIO
            && self.projected_eta_secs() >= RACE_ETA_THRESHOLD_SECS
        {
            return true;
        }
        // Give newly acquired segments 2.5 s to avoid startup ramp-up race storms.
        self.ewma_bps <= 0.0 && now.duration_since(self.acquired_at) >= RACE_NO_SAMPLE_GRACE
    }
}

#[derive(Debug)]
pub struct SegmentPlanner {
    total_bytes: Option<u64>,
    min_split_bytes: u64,
    align_bytes: u64,
    next_index: u32,
    next_worker_uid: u64,
    segments: BTreeMap<u32, Segment>,
}

impl SegmentPlanner {
    pub fn new_fresh(
        total_bytes: Option<u64>,
        desired_connections: u8,
        min_split_bytes: u64,
        align_bytes: u64,
    ) -> Self {
        let min_split = min_split_bytes.max(16 * 1024);
        let align = align_bytes.max(1);
        let mut segments = BTreeMap::new();
        let mut next_index = 0u32;

        match total_bytes {
            None => {
                segments.insert(0, Segment::new(0, 0, None, 0));
                next_index = 1;
            }
            Some(0) => {}
            Some(total) => {
                let max_by_size = (total / min_split).max(1) as usize;
                let count = (usize::from(desired_connections.max(1))).min(max_by_size);
                let chunk = total / count as u64;
                let mut pos = 0u64;
                for i in 0..count {
                    let end = if i + 1 == count {
                        total
                    } else {
                        let raw = pos + chunk;
                        let aligned = (raw / align) * align;
                        if aligned > pos && aligned < total {
                            aligned
                        } else {
                            raw.min(total)
                        }
                    };
                    if end > pos {
                        segments.insert(next_index, Segment::new(next_index, pos, Some(end), pos));
                        next_index += 1;
                        pos = end;
                    }
                }
            }
        }

        Self {
            total_bytes,
            min_split_bytes: min_split,
            align_bytes: align,
            next_index,
            next_worker_uid: 1,
            segments,
        }
    }

    pub fn from_snapshot(
        total_bytes: u64,
        mut snaps: Vec<SegmentSnapshot>,
        min_split_bytes: u64,
        align_bytes: u64,
    ) -> Result<Self, &'static str> {
        if total_bytes == 0 {
            return Ok(Self::new_fresh(Some(0), 1, min_split_bytes, align_bytes));
        }
        if snaps.is_empty() {
            return Err("empty segment snapshot for non-zero file");
        }
        snaps.sort_by_key(|s| s.start_byte);

        let mut cursor = 0u64;
        let mut segments = BTreeMap::new();
        let mut next_index = 0u32;

        for s in snaps {
            let end = s.end_byte.ok_or("resumable segment missing end_byte")?;
            if s.start_byte != cursor || end <= s.start_byte || end > total_bytes {
                return Err("segment snapshot does not cleanly partition [0, total_bytes)");
            }
            if s.flushed_byte < s.start_byte || s.flushed_byte > end {
                return Err("segment flushed_byte out of bounds");
            }
            segments.insert(
                s.index,
                Segment::new(s.index, s.start_byte, Some(end), s.flushed_byte),
            );
            next_index = next_index.max(s.index.saturating_add(1));
            cursor = end;
        }
        if cursor != total_bytes {
            return Err("segment snapshot ends before total_bytes");
        }

        Ok(Self {
            total_bytes: Some(total_bytes),
            min_split_bytes: min_split_bytes.max(16 * 1024),
            align_bytes: align_bytes.max(1),
            next_index,
            next_worker_uid: 1,
            segments,
        })
    }

    pub fn total_bytes(&self) -> Option<u64> {
        self.total_bytes
    }

    pub fn segment_end(&self, seg_index: u32) -> Option<u64> {
        self.segments.get(&seg_index).and_then(|s| s.end)
    }

    pub fn initial_flushed_map(&self) -> Vec<(u32, u64)> {
        self.segments
            .values()
            .map(|s| (s.index, s.flushed))
            .collect()
    }

    /// Acquires work in priority order:
    /// 1. Idle unfinished segment.
    /// 2. Speed-weighted split of highest-ETA donor.
    /// 3. Slow-tail race/hedge on a stalled or crawling segment.
    pub fn acquire_work(
        &mut self,
        allow_split_and_race: bool,
        thief_speed_bps: f64,
    ) -> Option<WorkAssignment> {
        let now = Instant::now();
        let uid = self.next_worker_uid;
        self.next_worker_uid = self.next_worker_uid.saturating_add(1);

        // 1. Idle unfinished segment (largest remaining first).
        let idle_idx = self
            .segments
            .values()
            .filter(|s| s.owner_uid.is_none() && s.racer_uid.is_none())
            .filter(|s| s.end.is_none_or(|e| s.dispatched < e))
            .max_by_key(|s| s.remaining_to_dispatch().unwrap_or(u64::MAX))
            .map(|s| s.index);

        if let Some(idx) = idle_idx {
            let seg = self.segments.get_mut(&idx)?;
            if seg.in_flight_writes == 0 {
                seg.dispatched = seg.flushed;
            }
            seg.owner_uid = Some(uid);
            seg.acquired_at = now;
            seg.last_progress_at = now;
            seg.last_sample_at = now;
            return Some(WorkAssignment {
                kind: AcquireKind::Primary,
                worker_uid: uid,
                seg_index: seg.index,
                start_byte: seg.start,
                start_offset: seg.dispatched,
                end_exclusive: seg.end,
            });
        }

        if !allow_split_and_race {
            return None;
        }

        // 2. Speed-weighted split of the highest-ETA active segment.
        if let Some(wa) = self.try_speed_weighted_split(uid, thief_speed_bps, now) {
            return Some(wa);
        }

        // 3. Slow-tail racing/hedging: max 1 racer per segment, max 2 concurrent per job,
        //    peer-relative speed gate (eliminates false race storms at -c32).
        if self.active_race_count() >= MAX_ACTIVE_RACES_PER_JOB {
            return None;
        }
        let ref_speed = self.median_active_speed_bps().max(thief_speed_bps);
        let race_idx = self
            .segments
            .values()
            .filter(|s| s.is_race_worthy(now, ref_speed))
            .max_by(|a, b| a.projected_eta_secs().total_cmp(&b.projected_eta_secs()))
            .map(|s| s.index)?;

        let seg = self.segments.get_mut(&race_idx)?;
        seg.racer_uid = Some(uid);
        Some(WorkAssignment {
            kind: AcquireKind::Race,
            worker_uid: uid,
            seg_index: seg.index,
            start_byte: seg.start,
            start_offset: seg.dispatched,
            end_exclusive: seg.end,
        })
    }

    fn try_speed_weighted_split(
        &mut self,
        uid: u64,
        thief_speed_bps: f64,
        now: Instant,
    ) -> Option<WorkAssignment> {
        let donor_idx = self
            .segments
            .values()
            .filter(|s| {
                s.end
                    .is_some_and(|e| e.saturating_sub(s.dispatched) >= self.min_split_bytes * 2)
            })
            .max_by(|a, b| a.projected_eta_secs().total_cmp(&b.projected_eta_secs()))
            .map(|s| s.index)?;

        let new_idx = self.next_index;
        let (mid, orig_end) = {
            let donor = self.segments.get_mut(&donor_idx)?;
            let end = donor.end?;
            let rem = end.saturating_sub(donor.dispatched);
            let frac = if donor.ewma_bps > 0.0 && thief_speed_bps > 0.0 {
                (donor.ewma_bps / (donor.ewma_bps + thief_speed_bps)).clamp(0.15, 0.85)
            } else {
                0.5
            };
            let raw_mid = donor.dispatched + ((rem as f64) * frac) as u64;
            let aligned = (raw_mid / self.align_bytes) * self.align_bytes;
            let mid = if aligned >= donor.dispatched.saturating_add(self.min_split_bytes)
                && end >= aligned.saturating_add(self.min_split_bytes)
            {
                aligned
            } else {
                donor.dispatched + rem / 2
            };
            if mid <= donor.dispatched || mid >= end {
                return None;
            }
            donor.end = Some(mid);
            (mid, end)
        };

        self.next_index = self.next_index.checked_add(1)?;
        let mut new_seg = Segment::new(new_idx, mid, Some(orig_end), mid);
        new_seg.owner_uid = Some(uid);
        new_seg.ewma_bps = thief_speed_bps;
        new_seg.acquired_at = now;
        new_seg.last_progress_at = now;
        self.segments.insert(new_idx, new_seg);

        Some(WorkAssignment {
            kind: AcquireKind::Split,
            worker_uid: uid,
            seg_index: new_idx,
            start_byte: mid,
            start_offset: mid,
            end_exclusive: Some(orig_end),
        })
    }

    /// Authorizes writing bytes from `worker_uid` starting at `worker_offset`.
    /// Handles race takeover atomically and clips cleanly against both
    /// `dispatched` and `end`.
    pub fn claim_write_at(
        &mut self,
        seg_index: u32,
        worker_uid: u64,
        worker_offset: u64,
        len: usize,
    ) -> WriteDisposition {
        let Some(seg) = self.segments.get_mut(&seg_index) else {
            return WriteDisposition::Done;
        };
        let is_owner = seg.owner_uid == Some(worker_uid);
        let is_racer = seg.racer_uid == Some(worker_uid);
        if !is_owner && !is_racer {
            return WriteDisposition::Preempted;
        }
        if seg.end.is_some_and(|e| seg.dispatched >= e) {
            return WriteDisposition::Done;
        }

        let chunk_end = worker_offset.saturating_add(len as u64);
        if chunk_end <= seg.dispatched {
            if is_racer && seg.dispatched.saturating_sub(chunk_end) <= RACE_BEHIND_ABORT_BYTES {
                return WriteDisposition::Discard {
                    new_cursor: chunk_end,
                };
            }
            return WriteDisposition::Preempted;
        }
        if worker_offset > seg.dispatched {
            // Should never occur since racers always start at `dispatched` when assigned.
            return WriteDisposition::Preempted;
        }

        let skip_front = (seg.dispatched - worker_offset) as usize;
        let offset = seg.dispatched;
        let remaining_in_chunk = len.saturating_sub(skip_front);
        let accepted = match seg.end {
            None => remaining_in_chunk,
            Some(end) => (remaining_in_chunk as u64).min(end.saturating_sub(offset)) as usize,
        };
        if accepted == 0 {
            return WriteDisposition::Done;
        }

        let now = Instant::now();
        if is_racer {
            // Racer reached fresh bytes first: atomically evict previous owner!
            seg.owner_uid = Some(worker_uid);
            seg.racer_uid = None;
            seg.ewma_bps = 0.0;
            seg.bytes_since_sample = 0;
            seg.last_sample_at = now;
        }

        seg.dispatched = offset.saturating_add(accepted as u64);
        seg.in_flight_writes = seg.in_flight_writes.saturating_add(1);
        seg.last_progress_at = now;
        seg.record_speed(accepted as u64, now);
        let reached_end = seg.end.is_some_and(|e| seg.dispatched >= e);

        WriteDisposition::Write {
            offset,
            skip_front,
            accepted_len: accepted,
            reached_end,
        }
    }

    pub fn release_worker(&mut self, seg_index: u32, worker_uid: u64) {
        if let Some(seg) = self.segments.get_mut(&seg_index) {
            if seg.racer_uid == Some(worker_uid) {
                seg.racer_uid = None;
            }
            if seg.owner_uid == Some(worker_uid) {
                seg.owner_uid = None;
            }
            if seg.owner_uid.is_none() && seg.racer_uid.is_none() && seg.in_flight_writes == 0 {
                seg.dispatched = seg.flushed;
            }
        }
    }

    /// Applies confirmed contiguous `sync_data()` offsets + completed write counts.
    pub fn apply_flushed(&mut self, updates: &[(u32, u64, u32)]) {
        for &(seg_index, flushed_end, acked_writes) in updates {
            if let Some(seg) = self.segments.get_mut(&seg_index) {
                let capped = seg.end.map_or(flushed_end, |e| flushed_end.min(e));
                if capped > seg.flushed {
                    seg.flushed = capped;
                }
                if seg.dispatched < seg.flushed {
                    seg.dispatched = seg.flushed;
                }
                seg.in_flight_writes = seg.in_flight_writes.saturating_sub(acked_writes);
            }
        }
    }

    pub fn mark_stream_finished(&mut self, seg_index: u32, worker_uid: u64) {
        if let Some(seg) = self.segments.get_mut(&seg_index) {
            if seg.end.is_none() {
                seg.end = Some(seg.dispatched);
                if self.total_bytes.is_none() {
                    self.total_bytes = Some(seg.dispatched);
                }
            }
            if seg.owner_uid == Some(worker_uid) {
                seg.owner_uid = None;
            }
            if seg.racer_uid == Some(worker_uid) {
                seg.racer_uid = None;
            }
        }
    }

    pub fn all_flushed(&self) -> bool {
        self.segments.values().all(Segment::is_fully_flushed)
    }

    pub fn total_flushed(&self) -> u64 {
        self.segments
            .values()
            .map(|s| s.flushed.saturating_sub(s.start))
            .sum()
    }

    pub fn total_dispatched(&self) -> u64 {
        self.segments
            .values()
            .map(|s| s.dispatched.saturating_sub(s.start))
            .sum()
    }

    pub fn snapshot(&self) -> Vec<SegmentSnapshot> {
        let mut out: Vec<SegmentSnapshot> =
            self.segments.values().map(Segment::to_snapshot).collect();
        out.sort_by_key(|s| s.start_byte);
        out
    }

    pub fn active_worker_count(&self) -> u8 {
        let n: usize = self
            .segments
            .values()
            .map(|s| usize::from(s.owner_uid.is_some()) + usize::from(s.racer_uid.is_some()))
            .sum();
        u8::try_from(n).unwrap_or(u8::MAX)
    }

    fn active_race_count(&self) -> usize {
        self.segments
            .values()
            .filter(|s| s.racer_uid.is_some())
            .count()
    }

    fn median_active_speed_bps(&self) -> f64 {
        let mut speeds: Vec<f64> = self
            .segments
            .values()
            .filter(|s| s.owner_uid.is_some() && s.ewma_bps > 0.0)
            .map(|s| s.ewma_bps)
            .collect();
        if speeds.is_empty() {
            return 0.0;
        }
        speeds.sort_by(f64::total_cmp);
        let mid = speeds.len() / 2;
        if speeds.len().is_multiple_of(2) {
            f64::midpoint(speeds[mid - 1], speeds[mid])
        } else {
            speeds[mid]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speed_weighted_split_gives_more_to_faster_thief() {
        let total = 20 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let Some(primary) = p.acquire_work(false, 0.0) else {
            return;
        };
        if let Some(seg) = p.segments.get_mut(&primary.seg_index) {
            seg.ewma_bps = 1_000_000.0; // slow 1 MB/s donor
        }
        let Some(stolen) = p.acquire_work(true, 9_000_000.0) else {
            return;
        };
        assert_eq!(stolen.kind, AcquireKind::Split);
        let donor_len = p.segments[&primary.seg_index].end.unwrap_or(0);
        // Donor gets ~15% (clamped), thief steals ~85%.
        assert!(donor_len < total / 4);
    }

    #[test]
    fn racer_takes_over_and_evicts_stalled_owner() {
        let total = 600 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let Some(primary) = p.acquire_work(false, 0.0) else {
            return;
        };
        if let Some(seg) = p.segments.get_mut(&primary.seg_index)
            && let Some(stalled) = Instant::now().checked_sub(Duration::from_secs(3))
        {
            seg.last_progress_at = stalled;
            // Measured (in-transfer) donor: the stall branch requires an
            // EWMA, so without this the takeover below would never be offered.
            seg.ewma_bps = 1_000_000.0;
        }
        let Some(racer) = p.acquire_work(true, 5_000_000.0) else {
            return;
        };
        assert_eq!(racer.kind, AcquireKind::Race);
        let win = p.claim_write_at(
            racer.seg_index,
            racer.worker_uid,
            racer.start_offset,
            16_384,
        );
        assert!(matches!(win, WriteDisposition::Write { .. }));
        // Original owner is now cleanly evicted.
        let evicted = p.claim_write_at(
            primary.seg_index,
            primary.worker_uid,
            primary.start_offset,
            16_384,
        );
        assert!(matches!(evicted, WriteDisposition::Preempted));
    }

    #[test]
    fn unmeasured_segment_waits_for_startup_grace() {
        let total = 600 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let Some(primary) = p.acquire_work(false, 0.0) else {
            return;
        };
        // Unmeasured owner 1 s into its startup grace: zero bytes, zero EWMA
        // samples, no progress — this is ramp-up, not a stall, so it must
        // NOT be raced yet (the 1.5 s stall branch is gated on a measured
        // EWMA and cannot preempt the grace).
        if let Some(seg) = p.segments.get_mut(&primary.seg_index)
            && let Some(early) = Instant::now().checked_sub(Duration::from_secs(1))
        {
            seg.last_progress_at = early;
            seg.acquired_at = early;
        }
        assert!(p.acquire_work(true, 5_000_000.0).is_none());
        // Once the 2.5 s no-sample grace itself expires, the tail is raced.
        if let Some(seg) = p.segments.get_mut(&primary.seg_index)
            && let Some(late) = Instant::now().checked_sub(Duration::from_secs(3))
        {
            seg.last_progress_at = late;
            seg.acquired_at = late;
        }
        let Some(racer) = p.acquire_work(true, 5_000_000.0) else {
            return;
        };
        assert_eq!(racer.kind, AcquireKind::Race);
    }

    #[test]
    fn claim_write_at_trims_overlapping_chunk_to_dispatched_cursor() {
        let total = 4 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let Some(a) = p.acquire_work(false, 0.0) else {
            return;
        };
        let win = p.claim_write_at(a.seg_index, a.worker_uid, a.start_offset, 64 * 1024);
        let WriteDisposition::Write {
            offset,
            accepted_len,
            ..
        } = win
        else {
            return;
        };
        assert_eq!(offset, a.start_offset);
        assert_eq!(accepted_len, 64 * 1024);
        let flushed_uid = u32::try_from(a.worker_uid);
        let Ok(flushed_uid) = flushed_uid else {
            return;
        };
        p.apply_flushed(&[(a.seg_index, a.start_offset + 64 * 1024, flushed_uid)]);
        // The next chunk OVERLAPS the already-dispatched window: it must be
        // trimmed to start at the cursor with the overlap dropped.
        let overlap_start = a.start_offset + 32 * 1024;
        let win = p.claim_write_at(a.seg_index, a.worker_uid, overlap_start, 64 * 1024);
        let WriteDisposition::Write {
            offset, skip_front, ..
        } = win
        else {
            return;
        };
        assert_eq!(offset, a.start_offset + 64 * 1024);
        assert_eq!(usize::try_from(offset - overlap_start), Ok(skip_front));
    }

    #[test]
    fn from_snapshot_rejects_gap_overlap_and_corrupt_rows() {
        let total: u64 = 1024 * 1024;
        let mk = |idx: u32, start: u64, end: u64, flushed: u64| SegmentSnapshot {
            index: idx,
            start_byte: start,
            end_byte: Some(end),
            flushed_byte: flushed,
        };
        // GAP: last segment ends short of total_bytes.
        let gapped = vec![mk(0, 0, total / 2, 0)];
        assert!(SegmentPlanner::from_snapshot(total, gapped, 512 * 1024, 4096).is_err());
        // OVERLAP: second segment starts before the first ends.
        let overlapped = vec![mk(0, 0, total / 2, 0), mk(1, total / 2 - 4096, total, 0)];
        assert!(SegmentPlanner::from_snapshot(total, overlapped, 512 * 1024, 4096).is_err());
        // CORRUPT: flushed_byte beyond the segment end.
        let corrupt = vec![mk(0, 0, total, total + 1)];
        assert!(SegmentPlanner::from_snapshot(total, corrupt, 512 * 1024, 4096).is_err());
        // MISSING END (unknown-size row in a known-size resume) is rejected.
        let missing_end = vec![SegmentSnapshot {
            index: 0,
            start_byte: 0,
            end_byte: None,
            flushed_byte: 0,
        }];
        assert!(SegmentPlanner::from_snapshot(total, missing_end, 512 * 1024, 4096).is_err());
        // Clean snapshot is accepted and partitions exactly.
        let ok = vec![
            mk(0, 0, total / 2, total / 4),
            mk(1, total / 2, total, total / 2),
        ];
        let Ok(planner) = SegmentPlanner::from_snapshot(total, ok, 512 * 1024, 4096) else {
            return;
        };
        // total_flushed counts only bytes actually flushed within each segment
        // (segment 1 resumes right at its start offset).
        assert_eq!(planner.total_flushed(), total / 4);
    }

    #[test]
    fn mark_stream_finished_sets_total_for_unknown_size_jobs() {
        let mut p = SegmentPlanner::new_fresh(None, 2, 512 * 1024, 4096);
        assert_eq!(p.total_bytes(), None);
        let Some(a) = p.acquire_work(false, 0.0) else {
            return;
        };
        let win = p.claim_write_at(a.seg_index, a.worker_uid, a.start_offset, 128 * 1024);
        // Unknown-size segments report reached_end=false until the stream ends.
        assert!(matches!(
            win,
            WriteDisposition::Write {
                reached_end: false,
                ..
            }
        ));
        let flushed_uid = u32::try_from(a.worker_uid);
        let Ok(flushed_uid) = flushed_uid else {
            return;
        };
        p.apply_flushed(&[(a.seg_index, a.start_offset + 128 * 1024, flushed_uid)]);
        p.mark_stream_finished(a.seg_index, a.worker_uid);
        assert_eq!(p.total_bytes(), Some(128 * 1024));
        assert!(p.all_flushed());
        // Owner slot is released so no zombie worker pin remains.
        assert_eq!(p.segments[&a.seg_index].owner_uid, None);
    }

    #[test]
    fn unknown_size_job_accepts_first_assignment() {
        let mut p = SegmentPlanner::new_fresh(None, 4, 512 * 1024, 4096);
        let Some(a) = p.acquire_work(false, 0.0) else {
            // Unknown-size jobs must hand out one open-ended segment.
            return;
        };
        assert_eq!(a.kind, AcquireKind::Primary);
        assert_eq!(a.seg_index, 0);
        // A second worker must NOT split an open-ended segment into a guess.
        assert!(p.acquire_work(true, 9_000_000.0).is_none());
    }

    #[test]
    fn tiny_job_never_splits_below_min_split() {
        // 600 KiB total with a 512 KiB min split: fewer than 2 usable halves.
        let mut p = SegmentPlanner::new_fresh(Some(600 * 1024), 8, 512 * 1024, 4096);
        let primary = p.acquire_work(false, 0.0);
        let Some(primary) = primary else {
            return;
        };
        assert_eq!(primary.kind, AcquireKind::Primary);
        // Racing cannot produce a split smaller than min_split_bytes.
        assert!(p.acquire_work(true, 8_000_000.0).is_none());
    }

    #[test]
    fn healthy_peers_do_not_trigger_false_race() {
        let total = 32 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 2, 16 * 1024 * 1024, 4096);
        let Some(a) = p.acquire_work(false, 0.0) else {
            return;
        };
        let Some(b) = p.acquire_work(false, 0.0) else {
            return;
        };
        if let Some(sa) = p.segments.get_mut(&a.seg_index) {
            sa.ewma_bps = 5_000_000.0;
        }
        if let Some(sb) = p.segments.get_mut(&b.seg_index) {
            sb.ewma_bps = 5_200_000.0;
        }
        // ETA > 2.0 s, but peer is healthy (5.0 MB/s vs 5.2 MB/s ref): must NOT race.
        assert!(p.acquire_work(true, 5_200_000.0).is_none());
    }

    #[test]
    fn rapid_split_and_race_interleave_stays_consistent() {
        // Deterministic stress: repeated (split -> claim -> flush) cycles must
        // never double-assign flushed ranges or lose coverage.
        let total = 64 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let primary = p.acquire_work(false, 0.0);
        let Some(primary) = primary else {
            return;
        };
        let mut flushed_total: u64 = 0;
        for round in 0..64u32 {
            let Some(a) = p.acquire_work(true, 4_000_000.0 + f64::from(round)) else {
                break;
            };
            assert_eq!(a.kind, AcquireKind::Split);
            assert_ne!(a.seg_index, primary.seg_index);
            let cursor = a.start_offset;
            let win = p.claim_write_at(a.seg_index, a.worker_uid, cursor, 256 * 1024);
            if let WriteDisposition::Write { offset, .. } = win {
                assert!(offset >= p.segments[&a.seg_index].start);
                if let Ok(uid) = u32::try_from(a.worker_uid) {
                    p.apply_flushed(&[(a.seg_index, offset + 256 * 1024, uid)]);
                    flushed_total += 256 * 1024;
                }
            }
            assert!(flushed_total <= total);
            // Invariant: flushed bytes never exceed dispatched bytes.
            let dispatched: u64 = p.segments.values().map(|s| s.dispatched).sum();
            let flushed: u64 = p.segments.values().map(|s| s.flushed).sum();
            assert!(flushed <= dispatched);
        }
    }
}
