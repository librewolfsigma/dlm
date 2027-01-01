//! Single range worker loop: acquires work/stolen/raced segments, enforces `206` +
//! `Content-Range`, coalesces bulk reads for lower syscall/lock overhead while
//! keeping speculative races instant, acquires bounded RAM permits, obeys
//! global/per-job speed limiters, fails over across mirrors, and retries cleanly.
//!
//! Engine v2 flow: `WorkAssignment`, `claim_write_at`, per-worker EWMA speed
//! feeding speed-weighted splits, atomic race takeover, and health-scored
//! `MirrorPool` failover with cross-origin credential and `If-Range` scoping.

use crate::alloc_budget::BufferBudget;
use crate::auth_detect::check_needs_browser_auth;
use crate::buffer_pool::{BufferPool, PooledBuf};
use crate::config::EngineConfig;
use crate::disk_writer::WriterMsg;
use crate::error::CoreError;
use crate::host_policy::HostPolicyRegistry;
use crate::http_client::{HttpClient, map_reqwest_err};
use crate::limiter::SpeedLimiter;
use crate::metrics::JobMetrics;
use crate::mirrors::MirrorPool;
use crate::probe::parse_content_range;
use crate::retry::{backoff_delay, parse_retry_after};
use crate::segmenter::{AcquireKind, SegmentPlanner, WorkAssignment, WriteDisposition};
use reqwest::header::{CONTENT_RANGE, HeaderMap, HeaderValue, IF_RANGE, RANGE};
use reqwest::{Method, StatusCode};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use url::Url;

/// Connect timeout cap for `AcquireKind::Race` hedge connections: a racer that
/// cannot even connect within 5 s is useless; the primary keeps retrying.
const RACE_CONNECT_CAP: Duration = Duration::from_secs(5);
/// Lower bound for adaptive worker coalescing (keeps low-`--limit` transfers smooth).
const MIN_BATCH_BYTES: usize = 32 * 1024;
/// Ignore EWMA samples whose elapsed window exceeded this gap (prevents retry/sleep
/// pauses from dragging measured throughput down to near zero).
const MAX_EWMA_GAP_SECS: f64 = 5.0;

pub struct WorkerContext {
    pub config: EngineConfig,
    pub client: HttpClient,
    pub url: Url,
    pub host: String,
    pub filename: String,
    pub base_headers: HeaderMap,
    pub supports_ranges: bool,
    pub expected_total: Option<u64>,
    pub if_range_value: Option<HeaderValue>,
    pub force_http1: bool,
    pub planner: Arc<Mutex<SegmentPlanner>>,
    pub writer_tx: mpsc::Sender<WriterMsg>,
    pub global_budget: BufferBudget,
    pub job_budget: BufferBudget,
    /// Scaled per-job in-flight budget (B4); feeds adaptive coalescing targets.
    pub effective_job_budget_bytes: usize,
    /// Bounded per-job slab pool for flush batches; exact-fit reuse (Patch 1).
    pub buffer_pool: Arc<BufferPool>,
    pub global_limiter: Arc<SpeedLimiter>,
    pub job_limiter: Arc<SpeedLimiter>,
    pub host_policy: HostPolicyRegistry,
    pub metrics: Arc<JobMetrics>,
    pub cancel: watch::Receiver<bool>,
    /// Per-worker EWMA throughput feeding speed-weighted splits (Engine v2).
    pub worker_speed: WorkerSpeed,
    /// Health-scored mirror pool (`None` = single-URL job).
    pub mirrors: Option<MirrorPool>,
    /// Job-level connection ceiling (from `JobSpec::max_connections`); seeds
    /// the host-policy lookup instead of a hardcoded global cap.
    pub max_connections: u8,
}

impl std::fmt::Debug for WorkerContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerContext")
            .field("url", &self.url)
            .field("host", &self.host)
            .field("filename", &self.filename)
            .field("supports_ranges", &self.supports_ranges)
            .field("force_http1", &self.force_http1)
            .field("max_connections", &self.max_connections)
            .field(
                "effective_job_budget_bytes",
                &self.effective_job_budget_bytes,
            )
            .field("pool_slot_bytes", &self.buffer_pool.slot_bytes())
            .field("expected_total", &self.expected_total)
            .finish_non_exhaustive()
    }
}

/// Per-worker EWMA throughput sampler feeding speed-weighted splits: a fast
/// worker announces itself to the planner and steals proportionally more.
#[derive(Debug)]
pub struct WorkerSpeed {
    ewma_bps: f64,
    bytes_since: u64,
    last_sample: Instant,
}

impl Default for WorkerSpeed {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerSpeed {
    pub fn new() -> Self {
        Self {
            ewma_bps: 0.0,
            bytes_since: 0,
            last_sample: Instant::now(),
        }
    }

    /// Resets the sampling clock after a backoff sleep or new segment open so
    /// idle time never poisons the EWMA speed estimate.
    fn reset_window(&mut self) {
        self.bytes_since = 0;
        self.last_sample = Instant::now();
    }

    fn record(&mut self, bytes: u64) {
        self.bytes_since = self.bytes_since.saturating_add(bytes);
        let elapsed = self.last_sample.elapsed().as_secs_f64();
        if elapsed > MAX_EWMA_GAP_SECS {
            self.reset_window();
            return;
        }
        if elapsed >= 0.2 {
            let inst = self.bytes_since as f64 / elapsed;
            self.bytes_since = 0;
            self.last_sample = Instant::now();
            self.ewma_bps = if self.ewma_bps <= 0.0 {
                inst
            } else {
                0.35 * inst + 0.65 * self.ewma_bps
            };
        }
    }
}

struct StreamErr {
    err: CoreError,
    progressed_to: u64,
    retry_after: Option<Duration>,
    mirror_idx: Option<usize>,
    took_over: bool,
}

impl StreamErr {
    fn plain(err: CoreError, progressed_to: u64, mirror_idx: Option<usize>) -> Self {
        Self {
            err,
            progressed_to,
            retry_after: None,
            mirror_idx,
            took_over: false,
        }
    }
}

struct OpenedSegment {
    resp: reqwest::Response,
    mirror_idx: Option<usize>,
    is_primary_origin: bool,
}

struct BodyState {
    cur: u64,
    is_racing: bool,
    took_over: bool,
    received_any: bool,
    target: usize,
    acc: PooledBuf,
    mirror_idx: Option<usize>,
}

enum FlushStatus {
    Continue,
    Stop,
}

pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), CoreError> {
    let mut active_cap_hint = ctx
        .host_policy
        .effective_connections(&ctx.host, ctx.max_connections);
    ctx.worker_speed = WorkerSpeed::new();

    loop {
        if *ctx.cancel.borrow() {
            return Ok(());
        }

        let work = {
            let mut planner = ctx
                .planner
                .lock()
                .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
            planner.acquire_work(
                ctx.supports_ranges && ctx.expected_total.is_some(),
                ctx.worker_speed.ewma_bps,
            )
        };
        let Some(wa) = work else {
            return Ok(());
        };
        if wa.kind == AcquireKind::Race {
            ctx.metrics.add_race();
        }

        let mut is_race = wa.kind == AcquireKind::Race;
        let result =
            run_assignment(worker_id, &mut ctx, &wa, &mut is_race, &mut active_cap_hint).await;

        {
            let mut planner = ctx
                .planner
                .lock()
                .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
            // Only mark a non-range stream finished when it truly ran to completion;
            // a mid-stream cancel must release the segment so resume restarts cleanly.
            if result.is_ok() && !ctx.supports_ranges && !*ctx.cancel.borrow() {
                planner.mark_stream_finished(wa.seg_index, wa.worker_uid);
            } else {
                planner.release_worker(wa.seg_index, wa.worker_uid);
            }
        }

        if let Err(err) = result {
            if !is_race {
                return Err(err);
            }
            // A speculative racer that never took ownership must never fail the job.
            ctx.metrics.add_retry();
            tracing::debug!(
                worker = worker_id,
                seg = wa.seg_index,
                "race hedge failed, releasing worker: {err}"
            );
            tokio::select! {
                () = tokio::time::sleep(backoff_delay(1, None)) => {}
                _ = ctx.cancel.changed() => return Ok(()),
            }
        }
    }
}

async fn run_assignment(
    worker_id: u8,
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    is_race: &mut bool,
    active_cap_hint: &mut u8,
) -> Result<(), CoreError> {
    let mut attempt = 0u32;
    let mut consecutive_stalls = 0u32;
    let mut cur_offset = wa.start_offset;
    let mut avoid_mirror: Option<usize> = None;

    loop {
        if *ctx.cancel.borrow() {
            return Ok(());
        }
        // Re-read the live segment end on every attempt so retries never re-request a stolen tail.
        let end_now = ctx
            .planner
            .lock()
            .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?
            .segment_end(wa.seg_index);

        ctx.worker_speed.reset_window();
        match stream_segment(ctx, wa, cur_offset, end_now, *is_race, avoid_mirror).await {
            Ok(()) => return Ok(()),
            Err(se) => {
                if matches!(se.err, CoreError::Cancelled) {
                    return Ok(());
                }
                // Once a racer claims fresh bytes and evicts the old owner, promote it to
                // primary so transient drops retry cleanly instead of abandoning the segment.
                if se.took_over {
                    *is_race = false;
                }
                let failed_on_primary = se.mirror_idx.is_none_or(|idx| idx == 0);
                // Do not penalize the primary mirror when a speculative racer fails to connect.
                if let Some(m_idx) = se.mirror_idx
                    && let Some(pool) = &ctx.mirrors
                    && (!*is_race || m_idx != 0)
                {
                    pool.record_failure(m_idx);
                    avoid_mirror = Some(m_idx);
                }
                if *is_race {
                    return Err(se.err);
                }
                if matches!(se.err, CoreError::Timeout) {
                    consecutive_stalls = consecutive_stalls.saturating_add(1);
                } else if se.progressed_to > cur_offset {
                    consecutive_stalls = 0;
                }
                if se.progressed_to > cur_offset {
                    cur_offset = se.progressed_to;
                    attempt = 0;
                } else {
                    attempt = attempt.saturating_add(1);
                }
                if consecutive_stalls >= 3 {
                    return Err(se.err);
                }
                // A non-range server cannot resume mid-body; retrying would overwrite from byte 0.
                if !ctx.supports_ranges && cur_offset > 0 {
                    return Err(se.err);
                }
                if failed_on_primary && matches!(se.err, CoreError::HttpStatus(429 | 503)) {
                    *active_cap_hint = ctx
                        .host_policy
                        .record_rate_limit(&ctx.host, *active_cap_hint);
                }
                if !se.err.is_retryable() || attempt > ctx.config.max_retries_per_segment {
                    return Err(se.err);
                }
                ctx.metrics.add_retry();
                let wait = backoff_delay(attempt, se.retry_after);
                tracing::debug!(
                    worker = worker_id,
                    seg = wa.seg_index,
                    attempt,
                    wait_ms = wait.as_millis() as u64,
                    "retrying segment after error: {}",
                    se.err
                );
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    _ = ctx.cancel.changed() => return Ok(()),
                }
            }
        }
    }
}

async fn stream_segment(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    start_offset: u64,
    initial_end: Option<u64>,
    is_race: bool,
    avoid_mirror: Option<usize>,
) -> Result<(), StreamErr> {
    let Some(opened) =
        open_segment_response(ctx, wa, start_offset, initial_end, is_race, avoid_mirror).await?
    else {
        return Ok(());
    };
    pump_segment_body(ctx, wa, opened, start_offset, initial_end, is_race).await
}

async fn open_segment_response(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    start_offset: u64,
    initial_end: Option<u64>,
    is_race: bool,
    initial_avoid: Option<usize>,
) -> Result<Option<OpenedSegment>, StreamErr> {
    let use_range = ctx.supports_ranges && (start_offset > 0 || initial_end.is_some());
    let force_h1 = ctx.force_http1 && use_range;
    let Some(base_extra) = build_range_headers(use_range, start_offset, initial_end)? else {
        return Ok(None);
    };
    let connect_cap = if is_race {
        ctx.config.connect_timeout.min(RACE_CONNECT_CAP)
    } else {
        ctx.config.connect_timeout
    };

    if let Some(pool) = ctx.mirrors.clone() {
        return open_via_mirrors(
            ctx,
            wa,
            &pool,
            &base_extra,
            use_range,
            force_h1,
            connect_cap,
            start_offset,
            initial_avoid,
            is_race,
        )
        .await
        .map(Some);
    }

    let mut extra = base_extra;
    if use_range && let Some(ir) = &ctx.if_range_value {
        extra.insert(IF_RANGE, ir.clone());
    }
    let resp = request_one(
        &ctx.client,
        &ctx.filename,
        ctx.expected_total,
        &mut ctx.cancel,
        ctx.url.clone(),
        &ctx.base_headers,
        &extra,
        force_h1,
        connect_cap,
        start_offset,
        None,
    )
    .await?;
    Ok(Some(OpenedSegment {
        resp,
        mirror_idx: None,
        is_primary_origin: true,
    }))
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn open_via_mirrors(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    pool: &MirrorPool,
    base_extra: &HeaderMap,
    use_range: bool,
    force_h1: bool,
    connect_cap: Duration,
    start_offset: u64,
    initial_avoid: Option<usize>,
    is_race: bool,
) -> Result<OpenedSegment, StreamErr> {
    let mut avoid = initial_avoid;
    let mut tried: Vec<usize> = Vec::with_capacity(pool.len());
    let mut primary_retryable_err: Option<StreamErr> = None;
    let mut last_err: Option<StreamErr> = None;

    for _ in 0..pool.len() {
        let (mirror_idx, mirror_url) = pool.pick(avoid);
        if tried.contains(&mirror_idx) {
            break;
        }
        tried.push(mirror_idx);

        let is_primary = mirror_idx == 0 && same_origin_safe(&ctx.url, &mirror_url);
        let headers = pool.headers_for_mirror(&ctx.base_headers, &mirror_url);
        let mut extra = base_extra.clone();
        // Primary `If-Range` ETag applies ONLY to the primary origin; different CDNs
        // routinely emit distinct strong ETags for identical file bytes.
        if use_range
            && is_primary
            && let Some(ir) = &ctx.if_range_value
        {
            extra.insert(IF_RANGE, ir.clone());
        }

        match request_one(
            &ctx.client,
            &ctx.filename,
            ctx.expected_total,
            &mut ctx.cancel,
            mirror_url,
            &headers,
            &extra,
            force_h1,
            connect_cap,
            start_offset,
            Some(mirror_idx),
        )
        .await
        {
            Ok(resp) => {
                return Ok(OpenedSegment {
                    resp,
                    mirror_idx: Some(mirror_idx),
                    is_primary_origin: is_primary,
                });
            }
            Err(se) => {
                if matches!(se.err, CoreError::Cancelled) {
                    return Err(se);
                }
                if is_primary && se.err.is_retryable() {
                    primary_retryable_err = Some(StreamErr {
                        err: se.err,
                        progressed_to: se.progressed_to,
                        retry_after: se.retry_after,
                        mirror_idx: se.mirror_idx,
                        took_over: se.took_over,
                    });
                    // Fail over when another mirror exists; re-create `se` cleanly if returning.
                    let has_other = tried.len() < pool.len();
                    if !has_other {
                        return Err(primary_retryable_err.unwrap_or_else(|| {
                            StreamErr::plain(
                                CoreError::Internal("missing primary error".to_owned()),
                                start_offset,
                                Some(mirror_idx),
                            )
                        }));
                    }
                    if !is_race {
                        pool.record_failure(mirror_idx);
                    }
                    avoid = Some(mirror_idx);
                    continue;
                }
                let has_other = tried.len() < pool.len();
                let failover = if !is_primary && has_other {
                    true
                } else {
                    match &se.err {
                        CoreError::RemoteFileChanged(_)
                        | CoreError::TooManyRedirects(_)
                        | CoreError::Timeout
                        | CoreError::Network(_)
                        | CoreError::RangeNotSupported(_) => true,
                        CoreError::HttpStatus(s) => {
                            *s >= 500 || *s == 404 || *s == 410 || *s == 429
                        }
                        _ => false,
                    }
                };
                if !failover || !has_other {
                    // Preserve a retryable primary error over a fatal secondary-mirror error.
                    if !is_primary && let Some(p_err) = primary_retryable_err {
                        return Err(p_err);
                    }
                    return Err(se);
                }
                if !is_race || !is_primary {
                    pool.record_failure(mirror_idx);
                }
                tracing::debug!(
                    seg = wa.seg_index,
                    mirror = mirror_idx,
                    "mirror rejected, failing over: {}",
                    se.err
                );
                avoid = Some(mirror_idx);
                last_err = Some(se);
            }
        }
    }

    Err(primary_retryable_err.or(last_err).unwrap_or_else(|| {
        StreamErr::plain(
            CoreError::Internal("mirror pool exhausted without error".to_owned()),
            start_offset,
            None,
        )
    }))
}

fn build_range_headers(
    use_range: bool,
    start_offset: u64,
    initial_end: Option<u64>,
) -> Result<Option<HeaderMap>, StreamErr> {
    let mut extra = HeaderMap::new();
    if use_range {
        let range_val = match initial_end {
            Some(end) => {
                if end <= start_offset {
                    return Ok(None);
                }
                format!("bytes={}-{}", start_offset, end - 1)
            }
            None => format!("bytes={start_offset}-"),
        };
        let hv = HeaderValue::from_str(&range_val).map_err(|e| {
            StreamErr::plain(CoreError::Internal(e.to_string()), start_offset, None)
        })?;
        extra.insert(RANGE, hv);
    }
    Ok(Some(extra))
}

#[allow(clippy::too_many_arguments)]
async fn request_one(
    client: &HttpClient,
    filename: &str,
    expected_total: Option<u64>,
    cancel: &mut watch::Receiver<bool>,
    url: Url,
    base_headers: &HeaderMap,
    extra: &HeaderMap,
    force_h1: bool,
    connect_cap: Duration,
    start_offset: u64,
    mirror_idx: Option<usize>,
) -> Result<reqwest::Response, StreamErr> {
    let req_fut =
        client.send_following_redirects_for(force_h1, Method::GET, url, base_headers, extra);

    let redirected = tokio::select! {
        res = tokio::time::timeout(connect_cap, req_fut) => match res {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => return Err(StreamErr::plain(e, start_offset, mirror_idx)),
            Err(_) => return Err(StreamErr::plain(CoreError::Timeout, start_offset, mirror_idx)),
        },
        _ = cancel.changed() => return Err(StreamErr::plain(CoreError::Cancelled, start_offset, None)),
    };

    let resp = redirected.response;
    let status = resp.status();
    let retry_after = parse_retry_after(resp.headers());

    if let Some(reason) = check_needs_browser_auth(status, resp.headers(), filename) {
        return Err(StreamErr::plain(
            CoreError::NeedsBrowserAuth {
                status: Some(status.as_u16()),
                reason,
            },
            start_offset,
            mirror_idx,
        ));
    }

    validate_segment_response(
        expected_total,
        status,
        resp.headers(),
        extra.contains_key(&RANGE),
        start_offset,
        retry_after,
        mirror_idx,
    )?;

    Ok(resp)
}

fn validate_segment_response(
    expected_total: Option<u64>,
    status: StatusCode,
    headers: &HeaderMap,
    use_range: bool,
    start_offset: u64,
    retry_after: Option<Duration>,
    mirror_idx: Option<usize>,
) -> Result<(), StreamErr> {
    let mk = |err: CoreError, ra: Option<Duration>| StreamErr {
        err,
        progressed_to: start_offset,
        retry_after: ra,
        mirror_idx,
        took_over: false,
    };

    if use_range {
        if status == StatusCode::OK {
            return Err(mk(
                CoreError::RemoteFileChanged("server returned 200 OK instead of 206".to_owned()),
                None,
            ));
        }
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            return Err(mk(
                CoreError::RemoteFileChanged("HTTP 416 Range Not Satisfiable".to_owned()),
                None,
            ));
        }
        if status != StatusCode::PARTIAL_CONTENT {
            return Err(mk(CoreError::HttpStatus(status.as_u16()), retry_after));
        }
        let cr_raw = headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                mk(
                    CoreError::RangeNotSupported("missing Content-Range header".to_owned()),
                    None,
                )
            })?;
        let cr = parse_content_range(cr_raw).ok_or_else(|| {
            mk(
                CoreError::RangeNotSupported(format!("invalid Content-Range: {cr_raw}")),
                None,
            )
        })?;
        if cr.start != start_offset {
            return Err(mk(
                CoreError::RangeNotSupported(format!(
                    "expected Content-Range start {start_offset}, got {}",
                    cr.start
                )),
                None,
            ));
        }
        if let (Some(expected), Some(actual)) = (expected_total, cr.total)
            && expected != actual
        {
            return Err(mk(
                CoreError::RemoteFileChanged(format!(
                    "remote total changed from {expected} to {actual}"
                )),
                None,
            ));
        }
    } else if !status.is_success() {
        return Err(mk(CoreError::HttpStatus(status.as_u16()), retry_after));
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn pump_segment_body(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    mut opened: OpenedSegment,
    start_offset: u64,
    end_now: Option<u64>,
    is_race: bool,
) -> Result<(), StreamErr> {
    let init_target = compute_batch_target(ctx, is_race);
    let mut st = BodyState {
        cur: start_offset,
        is_racing: is_race,
        took_over: false,
        received_any: false,
        target: init_target,
        acc: PooledBuf::empty(),
        mirror_idx: opened.mirror_idx,
    };

    loop {
        if *ctx.cancel.borrow() {
            return Err(body_err(CoreError::Cancelled, &st, None));
        }
        let chunk_res = tokio::select! {
            res = tokio::time::timeout(ctx.config.read_stall_timeout, opened.resp.chunk()) => res,
            _ = ctx.cancel.changed() => return Err(body_err(CoreError::Cancelled, &st, None)),
        };

        let chunk_opt = match chunk_res {
            Ok(Ok(opt)) => opt,
            Ok(Err(e)) => {
                if !st.acc.is_empty()
                    && let Err(fe) = flush_acc(ctx, wa, &mut st).await
                    && matches!(fe.err, CoreError::Internal(_))
                {
                    return Err(fe);
                }
                return Err(body_err(map_reqwest_err(&e), &st, st.mirror_idx));
            }
            Err(_) => {
                ctx.metrics.add_stall();
                if !st.acc.is_empty()
                    && let Err(fe) = flush_acc(ctx, wa, &mut st).await
                    && matches!(fe.err, CoreError::Internal(_))
                {
                    return Err(fe);
                }
                return Err(body_err(CoreError::Timeout, &st, st.mirror_idx));
            }
        };

        let Some(mut bytes) = chunk_opt else {
            if !st.acc.is_empty() && matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop)
            {
                return Ok(());
            }
            // Re-read live segment end: a clean FIN before `live_end` (even after
            // receiving bytes) must retry and consume `attempt` rather than returning
            // `Ok(())` and resetting the retry counter in a fresh `run_assignment`.
            let live_end = ctx
                .planner
                .lock()
                .map_err(|_| {
                    body_err(
                        CoreError::Internal("planner mutex poisoned".to_owned()),
                        &st,
                        None,
                    )
                })?
                .segment_end(wa.seg_index);
            if ctx.supports_ranges && live_end.is_some_and(|e| st.cur < e) {
                let msg = if opened.is_primary_origin {
                    "premature EOF before segment end"
                } else {
                    "mirror closed stream before segment end"
                };
                return Err(body_err(
                    CoreError::Network(msg.to_owned()),
                    &st,
                    st.mirror_idx,
                ));
            }
            return Ok(());
        };

        if bytes.is_empty() {
            continue;
        }
        st.received_any = true;

        while !bytes.is_empty() {
            let target = compute_batch_target(ctx, st.is_racing);
            st.target = target;

            // Racing path: bypass accumulator so takeover fires on the first network chunk.
            if target <= 1 {
                let take = bytes.len().min(ctx.config.worker_chunk_cap_bytes);
                let piece = bytes.split_to(take);
                let buf = PooledBuf::unpooled(piece.to_vec());
                if matches!(submit_buf(ctx, wa, &mut st, buf).await?, FlushStatus::Stop) {
                    return Ok(());
                }
                continue;
            }

            if st.acc.is_empty() {
                st.acc = if target == ctx.buffer_pool.slot_bytes() {
                    ctx.buffer_pool.take()
                } else {
                    PooledBuf::empty_with_capacity(target)
                };
            }

            let room = target.saturating_sub(st.acc.len());
            if room == 0 {
                if matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop) {
                    return Ok(());
                }
                continue;
            }

            let take = bytes.len().min(room);
            let copied = st.acc.extend_within_capacity(&bytes[..take]);
            if copied == 0 {
                if matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop) {
                    return Ok(());
                }
                continue;
            }
            let _ = bytes.split_to(copied);

            let hit_end = end_now.is_some_and(|e| st.cur.saturating_add(st.acc.len() as u64) >= e);
            if (st.acc.len() >= target || hit_end)
                && matches!(flush_acc(ctx, wa, &mut st).await?, FlushStatus::Stop)
            {
                return Ok(());
            }
        }
    }
}

async fn flush_acc(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    st: &mut BodyState,
) -> Result<FlushStatus, StreamErr> {
    let data = std::mem::take(&mut st.acc);
    if data.is_empty() {
        return Ok(FlushStatus::Continue);
    }
    submit_buf(ctx, wa, st, data).await
}

async fn submit_buf(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    st: &mut BodyState,
    mut data: PooledBuf,
) -> Result<FlushStatus, StreamErr> {
    let piece_len = data.len();
    let disposition = ctx
        .planner
        .lock()
        .map_err(|_| {
            body_err(
                CoreError::Internal("planner mutex poisoned".to_owned()),
                st,
                None,
            )
        })?
        .claim_write_at(wa.seg_index, wa.worker_uid, st.cur, piece_len);

    match disposition {
        WriteDisposition::Write {
            offset,
            skip_front,
            accepted_len,
            reached_end,
        } => {
            if st.is_racing {
                st.is_racing = false;
                st.took_over = true;
                ctx.metrics.add_race_takeover();
            }
            if skip_front > 0 {
                ctx.metrics.add_race_discarded(skip_front as u64);
            }
            data.slice_in_place(skip_front, accepted_len);
            let len = data.len();

            ctx.global_limiter.acquire(len, &mut ctx.cancel).await;
            ctx.job_limiter.acquire(len, &mut ctx.cancel).await;
            let Some(lease) =
                BufferBudget::acquire_pair(&ctx.global_budget, &ctx.job_budget, len).await
            else {
                return Err(body_err(CoreError::Cancelled, st, None));
            };

            let msg = WriterMsg::Write {
                seg_index: wa.seg_index,
                seg_start: wa.start_byte,
                offset,
                data,
                _lease: lease,
            };
            if ctx.writer_tx.send(msg).await.is_err() {
                return Err(body_err(
                    CoreError::Internal("disk writer exited unexpectedly".to_owned()),
                    st,
                    None,
                ));
            }

            ctx.metrics.add_bytes(len as u64);
            ctx.worker_speed.record(len as u64);
            if let Some(m_idx) = st.mirror_idx
                && let Some(pool) = &ctx.mirrors
                && ctx.worker_speed.ewma_bps > 0.0
            {
                pool.record_speed(m_idx, ctx.worker_speed.ewma_bps);
            }
            st.cur = offset.saturating_add(len as u64);
            if reached_end {
                return Ok(FlushStatus::Stop);
            }
        }
        WriteDisposition::Discard { new_cursor } => {
            ctx.metrics
                .add_race_discarded(new_cursor.saturating_sub(st.cur));
            st.cur = new_cursor;
        }
        WriteDisposition::Preempted | WriteDisposition::Done => {
            return Ok(FlushStatus::Stop);
        }
    }
    Ok(FlushStatus::Continue)
}

fn compute_batch_target(ctx: &WorkerContext, is_racing: bool) -> usize {
    if is_racing {
        return 1; // Claim immediately on first chunk while racing a slow tail.
    }
    let per_worker = ctx
        .job_budget
        .max_chunk_bytes()
        .checked_div(usize::from(ctx.max_connections.max(1)))
        .unwrap_or(ctx.config.worker_chunk_cap_bytes);
    let mut target = ctx
        .config
        .worker_chunk_cap_bytes
        .min(per_worker)
        .max(MIN_BATCH_BYTES);
    if let Some(rate) = ctx.job_limiter.rate().or_else(|| ctx.global_limiter.rate()) {
        let tenth = usize::try_from((rate / 10).max(MIN_BATCH_BYTES as u64)).unwrap_or(target);
        target = target.min(tenth);
    }
    target
}

fn body_err(err: CoreError, st: &BodyState, mirror_idx: Option<usize>) -> StreamErr {
    StreamErr {
        err,
        progressed_to: st.cur,
        retry_after: None,
        mirror_idx,
        took_over: st.took_over,
    }
}

/// Compares origins without calling `Url::origin()` (avoids RUSTSEC-2026-0592).
fn same_origin_safe(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}
