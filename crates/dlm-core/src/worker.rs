//! Single range worker loop: acquires work/stolen/raced segments, enforces `206` +
//! `Content-Range`, acquires bounded RAM permits, obeys global/per-job speed
//! limiters, fails over across mirrors, and retries cleanly.
//!
//! Wave 1: Engine v2 flow (`WorkAssignment`, `claim_write_at`, per-worker EWMA
//! speed feeding speed-weighted splits, no retries for failed racers).
//! Wave 2: health-scored mirror failover with cross-origin credential stripping.

use crate::alloc_budget::BufferBudget;
use crate::auth_detect::check_needs_browser_auth;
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
    pub global_limiter: Arc<SpeedLimiter>,
    pub job_limiter: Arc<SpeedLimiter>,
    pub host_policy: HostPolicyRegistry,
    pub metrics: Arc<JobMetrics>,
    pub cancel: watch::Receiver<bool>,
    /// Per-worker EWMA throughput feeding speed-weighted splits (Engine v2).
    pub worker_speed: WorkerSpeed,
    /// Health-scored mirror pool (`None` = single-URL job, legacy behavior).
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

    fn record(&mut self, bytes: u64) {
        self.bytes_since = self.bytes_since.saturating_add(bytes);
        let elapsed = self.last_sample.elapsed().as_secs_f64();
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

pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), CoreError> {
    #![allow(clippy::too_many_lines)]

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
        let is_race = wa.kind == AcquireKind::Race;

        let mut attempt = 0u32;
        let mut cur_offset = wa.start_offset;
        let result: Result<(), CoreError> = loop {
            if *ctx.cancel.borrow() {
                break Ok(());
            }

            // Re-read the live segment end on every attempt: a retried segment
            // must never re-request a tail that was stolen by a split.
            let end_now = {
                let planner = ctx.planner.lock().map_err(|_| {
                    CoreError::Internal("segment planner mutex poisoned".to_owned())
                })?;
                planner.segment_end(wa.seg_index)
            };

            let step = stream_segment(&mut ctx, &wa, cur_offset, end_now, is_race).await;

            match step {
                Ok(new_offset) => {
                    let _ = new_offset;
                    break Ok(());
                }
                Err((err, progressed_to, retry_after)) => {
                    if matches!(err, CoreError::Cancelled) {
                        break Ok(());
                    }
                    // Racers never retry: a failed hedge simply goes back to
                    // `acquire_work`; only the primary owns retry/backoff.
                    if is_race {
                        break Err(err);
                    }
                    if progressed_to > cur_offset {
                        cur_offset = progressed_to;
                        attempt = 0; // reset retry counter when making real forward progress
                    } else {
                        attempt = attempt.saturating_add(1);
                    }

                    // P0: a non-range server cannot resume mid-body. Retrying after
                    // any forward progress would re-receive the body from byte 0 and
                    // overwrite the part file, so fail the job instead of retrying.
                    if !ctx.supports_ranges && cur_offset > 0 {
                        break Err(err);
                    }

                    if matches!(err, CoreError::HttpStatus(429 | 503)) {
                        active_cap_hint = ctx
                            .host_policy
                            .record_rate_limit(&ctx.host, active_cap_hint);
                    }

                    if !err.is_retryable() || attempt > ctx.config.max_retries_per_segment {
                        break Err(err);
                    }

                    ctx.metrics.add_retry();
                    let wait = backoff_delay(attempt, retry_after);
                    tracing::debug!(
                        worker = worker_id,
                        seg = wa.seg_index,
                        attempt,
                        wait_ms = wait.as_millis() as u64,
                        "retrying segment after error: {err}"
                    );
                    tokio::select! {
                        () = tokio::time::sleep(wait) => {}
                        _ = ctx.cancel.changed() => break Ok(()),
                    }
                }
            }
        };

        {
            let mut planner = ctx
                .planner
                .lock()
                .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
            // P0: only mark a non-range stream as finished when it truly ran to
            // completion; a mid-stream cancel must release the segment so a
            // later resume can re-run it from the checkpoint.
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
            // A failed racer must never fail the job: swallow the error,
            // back off briefly, and look for other work.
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

type StreamErr = (CoreError, u64, Option<std::time::Duration>);

async fn stream_segment(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    start_offset: u64,
    initial_end: Option<u64>,
    is_race: bool,
) -> Result<u64, StreamErr> {
    let Some(resp) = open_segment_response(ctx, wa, start_offset, initial_end, is_race).await?
    else {
        return Ok(start_offset);
    };
    pump_segment_body(ctx, wa, resp, start_offset).await
}

/// Sends the (optionally ranged) GET, validates status, `Content-Range`, and
/// total-size agreement before any body byte is trusted — failing over across
/// mirrors when the active mirror is unhealthy or serving a different file.
async fn open_segment_response(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    start_offset: u64,
    initial_end: Option<u64>,
    is_race: bool,
) -> Result<Option<reqwest::Response>, StreamErr> {
    let mut extra = HeaderMap::new();
    let use_range = ctx.supports_ranges && (start_offset > 0 || initial_end.is_some());
    // Phase 6 multi-socket mode: ranged segment requests go over the
    // HTTP/1.1-only client so each worker owns one TCP socket.
    let force_h1 = ctx.force_http1 && use_range;
    if use_range {
        let range_val = match initial_end {
            Some(end) => {
                if end <= start_offset {
                    // Nothing left to fetch in this segment; skip the request.
                    return Ok(None);
                }
                format!("bytes={}-{}", start_offset, end - 1)
            }
            None => format!("bytes={start_offset}-"),
        };
        let hv = HeaderValue::from_str(&range_val)
            .map_err(|e| (CoreError::Internal(e.to_string()), start_offset, None))?;
        extra.insert(RANGE, hv);
        if let Some(ir) = &ctx.if_range_value {
            extra.insert(IF_RANGE, ir.clone());
        }
    }
    let connect_cap = if is_race {
        ctx.config.connect_timeout.min(RACE_CONNECT_CAP)
    } else {
        ctx.config.connect_timeout
    };

    let Some(pool) = ctx.mirrors.clone() else {
        let fallback_url = ctx.url.clone();
        let resp = request_one(
            &ctx.client,
            &ctx.filename,
            ctx.expected_total,
            &mut ctx.cancel,
            fallback_url,
            &ctx.base_headers,
            &extra,
            force_h1,
            connect_cap,
            start_offset,
        )
        .await?;
        return Ok(Some(resp));
    };

    // Mirror failover loop: rejectable mirror failures (wrong file, hard
    // connection errors, 5xx) are recorded and the next mirror is tried.
    let mut avoid: Option<usize> = None;
    let mut last_err: Option<StreamErr> = None;
    for _ in 0..pool.len() {
        let (mirror_idx, mirror_url) = pool.pick(avoid);
        let headers = pool.headers_for_mirror(&ctx.base_headers, &mirror_url);
        match request_one(
            &ctx.client,
            &ctx.filename,
            ctx.expected_total,
            &mut ctx.cancel,
            mirror_url.clone(),
            &headers,
            &extra,
            force_h1,
            connect_cap,
            start_offset,
        )
        .await
        {
            Ok(resp) => return Ok(Some(resp)),
            Err((err, _, retry_after)) => {
                let rejectable = match &err {
                    CoreError::RemoteFileChanged(_)
                    | CoreError::TooManyRedirects(_)
                    | CoreError::Timeout
                    | CoreError::Network(_) => true,
                    CoreError::HttpStatus(s) => *s >= 500,
                    _ => false,
                };
                if !rejectable {
                    return Err((err, start_offset, retry_after));
                }
                pool.record_failure(mirror_idx);
                tracing::debug!(
                    seg = wa.seg_index,
                    mirror = mirror_idx,
                    "mirror rejected, failing over: {err}"
                );
                avoid = Some(mirror_idx);
                last_err = Some((err, start_offset, retry_after));
            }
        }
    }
    Err(last_err.unwrap_or((
        CoreError::Internal("mirror pool exhausted without error".to_owned()),
        start_offset,
        None,
    )))
}

/// Sends one request to one URL and validates the segment contract.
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
) -> Result<reqwest::Response, StreamErr> {
    let req_fut =
        client.send_following_redirects_for(force_h1, Method::GET, url, base_headers, extra);

    let redirected = tokio::select! {
        res = tokio::time::timeout(connect_cap, req_fut) => {
            match res {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => return Err((e, start_offset, None)),
                Err(_) => return Err((CoreError::Timeout, start_offset, None)),
            }
        }
        _ = cancel.changed() => {
            return Err((CoreError::Cancelled, start_offset, None));
        }
    };

    let resp = redirected.response;
    let status = resp.status();
    let retry_after = parse_retry_after(resp.headers());

    if let Some(reason) = check_needs_browser_auth(status, resp.headers(), filename) {
        return Err((
            CoreError::NeedsBrowserAuth {
                status: Some(status.as_u16()),
                reason,
            },
            start_offset,
            None,
        ));
    }

    validate_segment_response(
        expected_total,
        status,
        resp.headers(),
        extra.contains_key(&RANGE),
        start_offset,
        retry_after,
    )?;

    Ok(resp)
}

/// Enforces the `206` + `Content-Range` + total-size contract for ranged
/// requests, and plain success for full-body requests.
fn validate_segment_response(
    expected_total: Option<u64>,
    status: StatusCode,
    headers: &HeaderMap,
    use_range: bool,
    start_offset: u64,
    retry_after: Option<std::time::Duration>,
) -> Result<(), StreamErr> {
    if use_range {
        // P0: a 200 in answer to a Range request means the server ignored the
        // range — with or without `If-Range`. Streaming its body at our current
        // offset would corrupt the file, so reject it unconditionally.
        if status == StatusCode::OK {
            return Err((
                CoreError::RemoteFileChanged("server returned 200 OK instead of 206".to_owned()),
                start_offset,
                None,
            ));
        }
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            return Err((
                CoreError::RemoteFileChanged("HTTP 416 Range Not Satisfiable".to_owned()),
                start_offset,
                None,
            ));
        }
        if status != StatusCode::PARTIAL_CONTENT {
            return Err((
                CoreError::HttpStatus(status.as_u16()),
                start_offset,
                retry_after,
            ));
        }
        let cr_raw = headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                (
                    CoreError::RangeNotSupported("missing Content-Range header".to_owned()),
                    start_offset,
                    None,
                )
            })?;
        let cr = parse_content_range(cr_raw).ok_or_else(|| {
            (
                CoreError::RangeNotSupported(format!("invalid Content-Range: {cr_raw}")),
                start_offset,
                None,
            )
        })?;
        if cr.start != start_offset {
            return Err((
                CoreError::RangeNotSupported(format!(
                    "expected Content-Range start {start_offset}, got {}",
                    cr.start
                )),
                start_offset,
                None,
            ));
        }
        if let (Some(expected), Some(actual)) = (expected_total, cr.total)
            && expected != actual
        {
            return Err((
                CoreError::RemoteFileChanged(format!(
                    "remote total changed from {expected} to {actual}"
                )),
                start_offset,
                None,
            ));
        }
    } else if !status.is_success() {
        return Err((
            CoreError::HttpStatus(status.as_u16()),
            start_offset,
            retry_after,
        ));
    }
    Ok(())
}

/// Pumps the validated response body into the disk writer with RAM permits,
/// limiter pacing, claim-checked positional writes, and worker speed tracking.
async fn pump_segment_body(
    ctx: &mut WorkerContext,
    wa: &WorkAssignment,
    mut resp: reqwest::Response,
    start_offset: u64,
) -> Result<u64, StreamErr> {
    let mut cur = start_offset;
    loop {
        if *ctx.cancel.borrow() {
            return Err((CoreError::Cancelled, cur, None));
        }

        let chunk_res = tokio::select! {
            res = tokio::time::timeout(ctx.config.read_stall_timeout, resp.chunk()) => res,
            _ = ctx.cancel.changed() => return Err((CoreError::Cancelled, cur, None)),
        };

        let chunk_opt = match chunk_res {
            Ok(Ok(opt)) => opt,
            Ok(Err(e)) => return Err((map_reqwest_err(&e), cur, None)),
            Err(_) => {
                ctx.metrics.add_stall();
                return Err((CoreError::Timeout, cur, None));
            }
        };

        let Some(mut bytes) = chunk_opt else {
            return Ok(cur);
        };
        if bytes.is_empty() {
            continue;
        }

        // Split oversized network chunks so RAM permits remain fine-grained.
        while !bytes.is_empty() {
            if *ctx.cancel.borrow() {
                return Err((CoreError::Cancelled, cur, None));
            }
            let take = bytes.len().min(ctx.config.worker_chunk_cap_bytes);
            let piece = bytes.split_to(take);

            // Authorize exact write slice under planner mutex BEFORE sending.
            let disposition = {
                let mut planner = ctx.planner.lock().map_err(|_| {
                    (
                        CoreError::Internal("planner mutex poisoned".to_owned()),
                        cur,
                        None,
                    )
                })?;
                planner.claim_write_at(wa.seg_index, wa.worker_uid, cur, piece.len())
            };

            let (write_offset, skip_front, accepted_len, reached_end) = match disposition {
                WriteDisposition::Write {
                    offset,
                    skip_front,
                    accepted_len,
                    reached_end,
                } => (offset, skip_front, accepted_len, reached_end),
                // Chunk already claimed by the rival owner within catch-up
                // window: drop the bytes and keep reading.
                WriteDisposition::Discard { new_cursor } => {
                    cur = new_cursor;
                    continue;
                }
                // Lost the race or the segment finished: drop this slower
                // socket cleanly and let the planner reassign work.
                WriteDisposition::Preempted | WriteDisposition::Done => {
                    return Ok(cur);
                }
            };

            let send_bytes = piece.slice(skip_front..skip_front + accepted_len);
            let len = send_bytes.len();

            ctx.global_limiter.acquire(len, &mut ctx.cancel).await;
            ctx.job_limiter.acquire(len, &mut ctx.cancel).await;

            let Some(lease) =
                BufferBudget::acquire_pair(&ctx.global_budget, &ctx.job_budget, len).await
            else {
                return Err((CoreError::Cancelled, cur, None));
            };

            let msg = WriterMsg::Write {
                seg_index: wa.seg_index,
                seg_start: wa.start_byte,
                offset: write_offset,
                data: send_bytes,
                _lease: lease,
            };
            if ctx.writer_tx.send(msg).await.is_err() {
                return Err((
                    CoreError::Internal("disk writer exited unexpectedly".to_owned()),
                    cur,
                    None,
                ));
            }

            ctx.metrics.add_bytes(len as u64);
            ctx.worker_speed.record(len as u64);
            cur = write_offset.saturating_add(len as u64);

            if reached_end {
                return Ok(cur);
            }
        }
    }
}
