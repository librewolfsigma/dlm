//! Single range worker loop: acquires work/stolen segments, enforces `206` + `Content-Range`,
//! acquires bounded RAM permits, obeys global/per-job speed limiters, and retries cleanly.

use crate::alloc_budget::BufferBudget;
use crate::auth_detect::check_needs_browser_auth;
use crate::config::EngineConfig;
use crate::disk_writer::WriterMsg;
use crate::error::CoreError;
use crate::host_policy::HostPolicyRegistry;
use crate::http_client::{HttpClient, map_reqwest_err};
use crate::limiter::SpeedLimiter;
use crate::metrics::JobMetrics;
use crate::probe::parse_content_range;
use crate::retry::{backoff_delay, parse_retry_after};
use crate::segmenter::SegmentPlanner;
use reqwest::header::{CONTENT_RANGE, HeaderMap, HeaderValue, IF_RANGE, RANGE};
use reqwest::{Method, StatusCode};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, watch};
use url::Url;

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

pub async fn run_worker(worker_id: u8, mut ctx: WorkerContext) -> Result<(), CoreError> {
    let mut active_cap_hint = ctx.host_policy.effective_connections(&ctx.host, 32);

    loop {
        if *ctx.cancel.borrow() {
            return Ok(());
        }

        let work = {
            let mut planner = ctx
                .planner
                .lock()
                .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
            planner.acquire_work(ctx.supports_ranges && ctx.expected_total.is_some())
        };

        let Some((seg_idx, mut cur_offset, seg_end)) = work else {
            return Ok(());
        };

        let mut attempt = 0u32;
        let result: Result<(), CoreError> = loop {
            if *ctx.cancel.borrow() {
                break Ok(());
            }

            let step = stream_segment(&mut ctx, seg_idx, cur_offset, seg_end).await;

            match step {
                Ok(new_offset) => {
                    let _ = new_offset;
                    break Ok(());
                }
                Err((err, progressed_to, retry_after)) => {
                    if matches!(err, CoreError::Cancelled) {
                        break Ok(());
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
                        seg = seg_idx,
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
                planner.mark_stream_finished(seg_idx);
            } else {
                planner.release_worker(seg_idx);
            }
        }

        result?;
    }
}

type StreamErr = (CoreError, u64, Option<std::time::Duration>);

async fn stream_segment(
    ctx: &mut WorkerContext,
    seg_idx: u32,
    start_offset: u64,
    initial_end: Option<u64>,
) -> Result<u64, StreamErr> {
    let Some(resp) = open_segment_response(ctx, start_offset, initial_end).await? else {
        return Ok(start_offset);
    };
    pump_segment_body(ctx, seg_idx, resp, start_offset).await
}

/// Sends the (optionally ranged) GET and validates status, `Content-Range`,
/// and total-size agreement before any body byte is trusted.
async fn open_segment_response(
    ctx: &mut WorkerContext,
    start_offset: u64,
    initial_end: Option<u64>,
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

    let req_fut = ctx.client.send_following_redirects_for(
        force_h1,
        Method::GET,
        ctx.url.clone(),
        &ctx.base_headers,
        &extra,
    );

    let redirected = tokio::select! {
        res = tokio::time::timeout(ctx.config.connect_timeout, req_fut) => {
            match res {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => return Err((e, start_offset, None)),
                Err(_) => return Err((CoreError::Timeout, start_offset, None)),
            }
        }
        _ = ctx.cancel.changed() => {
            return Err((CoreError::Cancelled, start_offset, None));
        }
    };

    let resp = redirected.response;
    let status = resp.status();
    let retry_after = parse_retry_after(resp.headers());

    if let Some(reason) = check_needs_browser_auth(status, resp.headers(), &ctx.filename) {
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
        ctx,
        status,
        resp.headers(),
        use_range,
        start_offset,
        retry_after,
    )?;

    Ok(Some(resp))
}

/// Enforces the `206` + `Content-Range` + total-size contract for ranged
/// requests, and plain success for full-body requests.
fn validate_segment_response(
    ctx: &WorkerContext,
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
        if let (Some(expected), Some(actual)) = (ctx.expected_total, cr.total)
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
/// limiter pacing, and claim-checked positional writes.
async fn pump_segment_body(
    ctx: &mut WorkerContext,
    seg_idx: u32,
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
            let claim = {
                let mut planner = ctx.planner.lock().map_err(|_| {
                    (
                        CoreError::Internal("planner mutex poisoned".to_owned()),
                        cur,
                        None,
                    )
                })?;
                planner.claim_write(seg_idx, piece.len())
            };
            let Some(claim) = claim else {
                // Another worker stole the tail of our segment; stop cleanly.
                return Ok(cur);
            };

            let send_bytes = if claim.accepted_len < piece.len() {
                piece.slice(..claim.accepted_len)
            } else {
                piece
            };
            let len = send_bytes.len();

            ctx.global_limiter.acquire(len, &mut ctx.cancel).await;
            ctx.job_limiter.acquire(len, &mut ctx.cancel).await;

            let Some(lease) =
                BufferBudget::acquire_pair(&ctx.global_budget, &ctx.job_budget, len).await
            else {
                return Err((CoreError::Cancelled, cur, None));
            };

            let msg = WriterMsg::Write {
                seg_index: seg_idx,
                offset: claim.offset,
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
            cur = claim.offset.saturating_add(len as u64);

            if claim.reached_end {
                return Ok(cur);
            }
        }
    }
}
