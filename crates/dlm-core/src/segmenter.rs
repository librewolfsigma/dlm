//! Race-free half-open `[start, end)` segment planner with dynamic work-stealing.
//! Both `claim_write` and `try_split_largest` execute under the same mutex, making
//! overlapping writes and skipped bytes mathematically impossible.

use dlm_proto::SegmentSnapshot;
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct Segment {
    pub index: u32,
    pub start: u64,
    /// Exclusive upper bound (`None` only for unknown-size single-stream downloads).
    pub end: Option<u64>,
    /// Next offset authorized to be sent to the disk writer.
    pub dispatched: u64,
    /// Next offset CONFIRMED written and `sync_data()`'d to disk.
    pub flushed: u64,
    pub active: bool,
}

impl Segment {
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
}

#[derive(Debug)]
pub struct ClaimedWrite {
    pub offset: u64,
    pub accepted_len: usize,
    pub reached_end: bool,
}

#[derive(Debug)]
pub struct SegmentPlanner {
    total_bytes: Option<u64>,
    min_split_bytes: u64,
    align_bytes: u64,
    next_index: u32,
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
                segments.insert(
                    0,
                    Segment {
                        index: 0,
                        start: 0,
                        end: None,
                        dispatched: 0,
                        flushed: 0,
                        active: false,
                    },
                );
                next_index = 1;
            }
            Some(0) => {}
            Some(total) => {
                let max_by_size = (total / min_split).max(1) as usize;
                let count = (desired_connections.max(1) as usize).min(max_by_size);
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
                        segments.insert(
                            next_index,
                            Segment {
                                index: next_index,
                                start: pos,
                                end: Some(end),
                                dispatched: pos,
                                flushed: pos,
                                active: false,
                            },
                        );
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
            segments,
        }
    }

    /// Restores from a validated SQLite snapshot. Falls back to error if intervals are corrupt.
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
                Segment {
                    index: s.index,
                    start: s.start_byte,
                    end: Some(end),
                    dispatched: s.flushed_byte,
                    flushed: s.flushed_byte,
                    active: false,
                },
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
            segments,
        })
    }

    pub fn total_bytes(&self) -> Option<u64> {
        self.total_bytes
    }

    /// Acquires an idle unfinished segment, or steals half of the largest remaining active segment.
    /// Returns `(seg_index, start_offset, end_exclusive)`.
    pub fn acquire_work(&mut self, allow_split: bool) -> Option<(u32, u64, Option<u64>)> {
        // First: pick any inactive unfinished segment with the largest remaining range.
        let idle_idx = self
            .segments
            .values()
            .filter(|s| !s.active)
            .filter(|s| match s.end {
                None => true,
                Some(e) => s.dispatched < e,
            })
            .max_by_key(|s| s.remaining_to_dispatch().unwrap_or(u64::MAX))
            .map(|s| s.index);

        if let Some(idx) = idle_idx {
            let seg = self.segments.get_mut(&idx)?;
            seg.active = true;
            // Rewind dispatched to flushed in case a previous worker died mid-flight.
            seg.dispatched = seg.flushed;
            return Some((seg.index, seg.dispatched, seg.end));
        }

        if !allow_split {
            return None;
        }

        // Second: dynamic work-stealing from the active segment with most undispatched bytes.
        let donor = self
            .segments
            .values()
            .filter_map(|s| {
                let end = s.end?;
                let rem = end.saturating_sub(s.dispatched);
                (rem >= self.min_split_bytes.saturating_mul(2)).then_some((s.index, rem))
            })
            .max_by_key(|(_, rem)| *rem)
            .map(|(idx, _)| idx)?;

        let new_idx = self.next_index;
        let (mid, orig_end) = {
            let seg = self.segments.get_mut(&donor)?;
            let end = seg.end?;
            let raw_mid = seg.dispatched + (end - seg.dispatched) / 2;
            let aligned = (raw_mid / self.align_bytes) * self.align_bytes;
            let mid = if aligned >= seg.dispatched + self.min_split_bytes
                && end >= aligned + self.min_split_bytes
            {
                aligned
            } else {
                raw_mid
            };
            if mid <= seg.dispatched || mid >= end {
                return None;
            }
            seg.end = Some(mid);
            (mid, end)
        };

        self.next_index = self.next_index.checked_add(1)?;
        self.segments.insert(
            new_idx,
            Segment {
                index: new_idx,
                start: mid,
                end: Some(orig_end),
                dispatched: mid,
                flushed: mid,
                active: true,
            },
        );
        Some((new_idx, mid, Some(orig_end)))
    }

    /// Authorizes writing up to `len` bytes at `seg.dispatched`, strictly clipped to `seg.end`.
    /// Must be called under the planner mutex before sending a chunk to the disk writer.
    pub fn claim_write(&mut self, seg_index: u32, len: usize) -> Option<ClaimedWrite> {
        let seg = self.segments.get_mut(&seg_index)?;
        let offset = seg.dispatched;
        let accepted = match seg.end {
            None => len,
            Some(end) => {
                if offset >= end {
                    return None;
                }
                let rem = end - offset;
                (len as u64).min(rem) as usize
            }
        };
        if accepted == 0 {
            return None;
        }
        seg.dispatched = offset.saturating_add(accepted as u64);
        let reached_end = seg.end.is_some_and(|e| seg.dispatched >= e);
        Some(ClaimedWrite {
            offset,
            accepted_len: accepted,
            reached_end,
        })
    }

    pub fn release_worker(&mut self, seg_index: u32) {
        if let Some(seg) = self.segments.get_mut(&seg_index) {
            seg.active = false;
            // Any undispatched gap will restart from confirmed flushed position.
            seg.dispatched = seg.flushed;
        }
    }

    /// Applies confirmed `sync_data()` offsets monotonically from the disk writer.
    pub fn apply_flushed(&mut self, updates: &[(u32, u64)]) {
        for &(seg_index, flushed_end) in updates {
            if let Some(seg) = self.segments.get_mut(&seg_index) {
                let capped = match seg.end {
                    Some(e) => flushed_end.min(e),
                    None => flushed_end,
                };
                if capped > seg.flushed {
                    seg.flushed = capped;
                }
                if seg.dispatched < seg.flushed {
                    seg.dispatched = seg.flushed;
                }
            }
        }
    }

    pub fn mark_stream_finished(&mut self, seg_index: u32) {
        if let Some(seg) = self.segments.get_mut(&seg_index) {
            if seg.end.is_none() {
                seg.end = Some(seg.dispatched);
                if self.total_bytes.is_none() {
                    self.total_bytes = Some(seg.dispatched);
                }
            }
            seg.active = false;
        }
    }

    pub fn all_dispatched(&self) -> bool {
        self.segments
            .values()
            .all(|s| s.end.is_some_and(|e| s.dispatched >= e))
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
        u8::try_from(self.segments.values().filter(|s| s.active).count()).unwrap_or(u8::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_partition_and_steal_invariants() {
        let total = 100 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 4, 512 * 1024, 4096);
        let w0 = p.acquire_work(true);
        let w1 = p.acquire_work(true);
        let w2 = p.acquire_work(true);
        let w3 = p.acquire_work(true);
        assert!(w0.is_some() && w1.is_some() && w2.is_some() && w3.is_some());

        // Steal 5th segment from active donor.
        let w4 = p.acquire_work(true);
        assert!(w4.is_some());

        let snaps = p.snapshot();
        let mut cursor = 0u64;
        for s in snaps {
            assert_eq!(s.start_byte, cursor);
            cursor = s.end_byte.unwrap_or(0);
        }
        assert_eq!(cursor, total);
    }

    #[test]
    fn claim_write_clips_after_split() {
        let total = 4 * 1024 * 1024;
        let mut p = SegmentPlanner::new_fresh(Some(total), 1, 512 * 1024, 4096);
        let (idx, _, _) = p.acquire_work(false).unwrap_or((0, 0, None));
        let _stolen = p.acquire_work(true);
        let new_end = p.snapshot()[0].end_byte.unwrap_or(0);

        let mut written = 0u64;
        while let Some(c) = p.claim_write(idx, 700 * 1024) {
            written += c.accepted_len as u64;
            if c.reached_end {
                break;
            }
        }
        assert_eq!(written, new_end);
    }
}
