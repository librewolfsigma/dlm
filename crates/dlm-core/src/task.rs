//! Full lifecycle orchestrator for a single download job.
//! Coordinates cancelable probe -> prealloc -> workers -> periodic `sync_data` checkpoint ->
//! finalization -> optional checksum verification.

use crate::alloc_budget::BufferBudget;
use crate::buffer_pool::BufferPool;
use crate::checksum::verify_file_checksum;
use crate::config::{EngineConfig, JobSpec};
use crate::disk_writer::{FlushReplyRx, finalize_file, spawn_disk_writer, write_zone_identifier};
use crate::error::CoreError;
use crate::host_policy::HostPolicyRegistry;
use crate::http_client::HttpClient;
use crate::limiter::SpeedLimiter;
use crate::metrics::JobMetrics;
use crate::mirrors::MirrorPool;
use crate::probe::probe_url;
use crate::segmenter::SegmentPlanner;
use crate::speed::SpeedEstimator;
use crate::worker::{WorkerContext, WorkerSpeed, run_worker};
use dlm_proto::{JobState, SegmentSnapshot};
use reqwest::header::HeaderValue;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio::task::JoinSet;

const MAX_MIRRORS: usize = 16;

#[derive(Debug, Clone)]
pub struct CheckpointPayload {
    pub final_url: String,
    pub total_bytes: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub etag_is_strong: bool,
    pub last_modified: Option<String>,
    pub mime_type: Option<String>,
    pub segments: Vec<SegmentSnapshot>,
}

#[derive(Debug, Clone)]
pub struct ProgressTick {
    pub state: JobState,
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub active_connections: u8,
    pub segments: Vec<SegmentSnapshot>,
}

#[derive(Debug)]
pub enum JobOutcome {
    Completed {
        final_url: String,
        total_bytes: u64,
        actual_checksum: Option<String>,
        segments: Vec<SegmentSnapshot>,
    },
    Paused {
        checkpoint: CheckpointPayload,
    },
    NeedsBrowserAuth {
        url: String,
        http_status: Option<u16>,
        reason: String,
        checkpoint: Option<CheckpointPayload>,
    },
    Failed {
        error: CoreError,
        checkpoint: Option<CheckpointPayload>,
    },
}

/// Trait implemented by `dlm-daemon` or `dlm-cli` to persist checkpoints and emit UI ticks.
pub trait JobCallbacks: Send + Sync + 'static {
    fn on_state(
        &self,
        state: JobState,
        final_url: &str,
        total_bytes: Option<u64>,
        mime: Option<&str>,
    );
    fn on_progress(&self, tick: ProgressTick);
    fn on_checkpoint(&self, checkpoint: CheckpointPayload);
}

struct PlannedJob {
    final_url: String,
    total_bytes: Option<u64>,
    supports_ranges: bool,
    etag: Option<String>,
    etag_is_strong: bool,
    last_modified: Option<String>,
    mime_type: Option<String>,
    truncate_fresh: bool,
    planner: SegmentPlanner,
}

// Nine contextual inputs are inherent to a full download job; grouping them
// behind a struct would obscure the call sites without improving safety.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn run_job(
    config: EngineConfig,
    client: HttpClient,
    host_policy: HostPolicyRegistry,
    global_budget: BufferBudget,
    global_limiter: Arc<SpeedLimiter>,
    job_limiter: Arc<SpeedLimiter>,
    spec: JobSpec,
    mut cancel: watch::Receiver<bool>,
    callbacks: Arc<dyn JobCallbacks>,
) -> JobOutcome {
    // Reject invalid budget ordering before any side effects: B4's
    // `usize::clamp(per_job, max_job_cap)` panics when the per-job cap exceeds
    // the global cap (single-job mode caps a job at the global budget).
    if let Err(error) = config.validate_budget_ordering() {
        return JobOutcome::Failed {
            error,
            checkpoint: None,
        };
    }

    // Capture initial cancel state before probing so a pre-cancelled job never
    // creates or truncates `.dlmpart`, while preserving an existing resumable
    // snapshot so `commit_checkpoint` never wipes saved segments.
    if *cancel.borrow_and_update() {
        return paused_outcome_preserving_resume(&spec);
    }

    // Step 1: Resume from validated snapshot (only if `.dlmpart` is a regular file
    // exactly `total_bytes` long) or perform a cancelable probe.
    let planned = match plan_job(&config, &client, &spec, callbacks.as_ref(), &mut cancel).await {
        Ok(p) => p,
        Err(outcome) => return *outcome,
    };

    if *cancel.borrow_and_update() {
        return JobOutcome::Paused {
            checkpoint: CheckpointPayload {
                final_url: planned.final_url,
                total_bytes: planned.total_bytes,
                supports_ranges: planned.supports_ranges,
                etag: planned.etag,
                etag_is_strong: planned.etag_is_strong,
                last_modified: planned.last_modified,
                mime_type: planned.mime_type,
                segments: planned.planner.snapshot(),
            },
        };
    }

    let final_url_str = planned.final_url;
    let total_bytes = planned.total_bytes;
    let supports_ranges = planned.supports_ranges;
    let etag = planned.etag;
    let etag_is_strong = planned.etag_is_strong;
    let last_modified = planned.last_modified;
    let mime_type = planned.mime_type;
    let truncate_fresh = planned.truncate_fresh;
    let planner = planned.planner;

    let final_url = match HttpClient::validate_url(&final_url_str) {
        Ok(u) => u,
        Err(e) => {
            return JobOutcome::Failed {
                error: e,
                checkpoint: None,
            };
        }
    };
    let host = final_url
        .host_str()
        .unwrap_or_default()
        .to_ascii_lowercase();

    let mirror_pool = match build_mirror_pool(&final_url, &spec.mirrors) {
        Ok(pool) => pool,
        Err(e) => {
            return JobOutcome::Failed {
                error: e,
                checkpoint: None,
            };
        }
    };

    // Strong `ETag` preferred for `If-Range`; fall back to `Last-Modified` (RFC 9110 §13.1.5).
    let if_range_value = if etag_is_strong {
        etag.as_deref().and_then(|e| HeaderValue::from_str(e).ok())
    } else {
        last_modified
            .as_deref()
            .and_then(|lm| HeaderValue::from_str(lm).ok())
    };

    let effective_conns = if supports_ranges {
        host_policy.effective_connections(&host, spec.max_connections)
    } else {
        1
    };

    let make_checkpoint = |p: &Arc<Mutex<SegmentPlanner>>| -> Result<CheckpointPayload, CoreError> {
        let segs = p
            .lock()
            .map(|g| g.snapshot())
            .map_err(|_| CoreError::Internal("segment planner mutex poisoned".to_owned()))?;
        Ok(CheckpointPayload {
            final_url: final_url_str.clone(),
            total_bytes,
            supports_ranges,
            etag: etag.clone(),
            etag_is_strong,
            last_modified: last_modified.clone(),
            mime_type: mime_type.clone(),
            segments: segs,
        })
    };

    callbacks.on_state(
        JobState::Downloading,
        &final_url_str,
        total_bytes,
        mime_type.as_deref(),
    );

    // Compute before wrapping in `Arc<Mutex<_>>` so no lock can fail here.
    let initial_flushed = planner.initial_flushed_map();

    // Handle 0-byte file cleanly without spawning network workers.
    if total_bytes == Some(0) {
        let writer = match spawn_disk_writer(
            &spec.part_path,
            Some(0),
            true,
            config.writer_channel_capacity,
            initial_flushed,
        ) {
            Ok(w) => w,
            Err(e) => {
                return JobOutcome::Failed {
                    error: e,
                    checkpoint: None,
                };
            }
        };
        if let Err(e) = writer.finish().await {
            return JobOutcome::Failed {
                error: e,
                checkpoint: None,
            };
        }
        return finish_and_verify(&spec, final_url_str, 0, Vec::new(), callbacks.as_ref()).await;
    }

    let planner = Arc::new(Mutex::new(planner));
    let writer = match spawn_disk_writer(
        &spec.part_path,
        total_bytes,
        truncate_fresh,
        config.writer_channel_capacity,
        initial_flushed,
    ) {
        Ok(w) => w,
        Err(e) => {
            return JobOutcome::Failed {
                error: e,
                checkpoint: None,
            };
        }
    };

    let base_headers = client.build_headers(
        spec.referer.as_deref(),
        spec.user_agent.as_deref(),
        &spec.headers,
    );
    // B4: scale the per-job in-flight buffer with the connection count (BDP-style),
    // bounded by the global budget (standalone) or half of it (daemon fairness).
    let max_job_cap = if config.single_job_mode {
        config.global_buffer_budget_bytes
    } else {
        (config.global_buffer_budget_bytes / 2).max(config.per_job_buffer_budget_bytes)
    };
    let effective_job_budget_bytes = usize::from(effective_conns)
        .saturating_mul(2 * 1024 * 1024)
        .clamp(config.per_job_buffer_budget_bytes, max_job_cap);
    let job_budget = BufferBudget::new(effective_job_budget_bytes);
    let max_idle_slots = usize::from(effective_conns).clamp(4, 16);
    let buffer_pool = BufferPool::new(config.worker_chunk_cap_bytes, max_idle_slots);
    let metrics = Arc::new(JobMetrics::default());

    // Seed from current external state and fan in fatal worker errors so siblings stop immediately.
    let (inner_cancel_tx, inner_cancel) = watch::channel(*cancel.borrow_and_update());

    let mut workers = JoinSet::new();
    for worker_id in 0..effective_conns {
        let w_ctx = WorkerContext {
            config: config.clone(),
            client: client.clone(),
            url: final_url.clone(),
            host: host.clone(),
            filename: spec
                .final_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("download")
                .to_owned(),
            base_headers: base_headers.clone(),
            supports_ranges,
            expected_total: total_bytes,
            if_range_value: if_range_value.clone(),
            force_http1: spec.force_http1 && config.force_http1_for_segments,
            planner: Arc::clone(&planner),
            writer_tx: writer.tx.clone(),
            global_budget: global_budget.clone(),
            job_budget: job_budget.clone(),
            effective_job_budget_bytes,
            buffer_pool: Arc::clone(&buffer_pool),
            global_limiter: Arc::clone(&global_limiter),
            job_limiter: Arc::clone(&job_limiter),
            host_policy: host_policy.clone(),
            metrics: Arc::clone(&metrics),
            cancel: inner_cancel.clone(),
            worker_speed: WorkerSpeed::new(),
            mirrors: mirror_pool.clone(),
            max_connections: spec.max_connections,
        };
        workers.spawn(run_worker(worker_id, w_ctx));
    }

    let mut progress_tick = tokio::time::interval(config.progress_interval);
    let mut checkpoint_tick = tokio::time::interval(config.checkpoint_interval);
    progress_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    checkpoint_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut estimator = SpeedEstimator::new();
    let mut first_error: Option<CoreError> = None;
    let mut cancel_closed = false;
    let mut pending_flush: Option<FlushReplyRx> = None;
    let mut last_progress_bytes = planner.lock().map_or(0, |g| g.total_dispatched());
    let mut last_progress_at = std::time::Instant::now();

    while !workers.is_empty() {
        tokio::select! {
            res = workers.join_next() => {
                match res {
                    Some(Ok(Ok(()) | Err(CoreError::Cancelled))) => {}
                    Some(Ok(Err(err))) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                            let _ = inner_cancel_tx.send(true);
                        }
                    }
                    Some(Err(join_err)) => {
                        if first_error.is_none() {
                            first_error = Some(CoreError::Internal(format!("worker join error: {join_err}")));
                            let _ = inner_cancel_tx.send(true);
                        }
                    }
                    None => break,
                }
            }
            _ = progress_tick.tick() => {
                estimator.record(metrics.drain_received());
                let speed = estimator.sample();
                let snapshot = planner
                    .lock()
                    .map(|g| (g.total_dispatched(), g.active_worker_count(), g.snapshot()));
                match snapshot {
                    Ok((downloaded, active, segs)) => {
                        callbacks.on_progress(ProgressTick {
                            state: JobState::Downloading,
                            downloaded_bytes: downloaded,
                            total_bytes,
                            speed_bps: speed,
                            eta_seconds: SpeedEstimator::eta_seconds(speed, downloaded, total_bytes),
                            active_connections: active,
                            segments: segs,
                        });
                        if downloaded > last_progress_bytes {
                            last_progress_bytes = downloaded;
                            last_progress_at = std::time::Instant::now();
                        } else if last_progress_at.elapsed() >= config.max_no_progress_timeout
                            && first_error.is_none()
                        {
                            first_error = Some(CoreError::Timeout);
                            let _ = inner_cancel_tx.send(true);
                        }
                    }
                    Err(_) => {
                        if first_error.is_none() {
                            first_error = Some(CoreError::Internal("segment planner mutex poisoned".to_owned()));
                            let _ = inner_cancel_tx.send(true);
                        }
                    }
                }
            }
            _ = checkpoint_tick.tick(), if pending_flush.is_none() => {
                if let Ok(rx) = writer.start_flush().await {
                    pending_flush = Some(rx);
                }
            }
            flush_done = async {
                match pending_flush.as_mut() {
                    Some(rx) => rx.await,
                    None => std::future::pending().await,
                }
            }, if pending_flush.is_some() => {
                pending_flush = None;
                if let Ok(Ok(flushed)) = flush_done
                    && !flushed.is_empty()
                {
                    if let Ok(mut g) = planner.lock() {
                        g.apply_flushed(&flushed);
                    }
                    if let Ok(cp) = make_checkpoint(&planner) {
                        callbacks.on_checkpoint(cp);
                    }
                }
            }
            cancel_res = cancel.changed(), if !cancel_closed => {
                match cancel_res {
                    Ok(()) => {
                        if *cancel.borrow_and_update() {
                            let _ = inner_cancel_tx.send(true);
                        }
                    }
                    // Sender dropped: disable branch so `select!` never busy-spins.
                    Err(_) => cancel_closed = true,
                }
            }
        }
    }

    // Drain the outstanding non-blocking flush, then run the final barrier.
    if let Some(rx) = pending_flush
        && let Ok(Ok(flushed)) = rx.await
        && !flushed.is_empty()
        && let Ok(mut g) = planner.lock()
    {
        g.apply_flushed(&flushed);
    }
    let final_flushed = match writer.finish().await {
        Ok(f) => f,
        Err(e) => {
            buffer_pool.close();
            return JobOutcome::Failed {
                error: e,
                checkpoint: make_checkpoint(&planner).ok(),
            };
        }
    };
    buffer_pool.close();
    let (pool_hits, pool_misses) = buffer_pool.stats();
    tracing::debug!(
        pool_hits,
        pool_misses,
        races = metrics
            .race_launches
            .load(std::sync::atomic::Ordering::Relaxed),
        takeovers = metrics
            .race_takeovers
            .load(std::sync::atomic::Ordering::Relaxed),
        race_discarded_bytes = metrics
            .race_discarded_bytes
            .load(std::sync::atomic::Ordering::Relaxed),
        "job buffer & race metrics"
    );
    if let Ok(mut g) = planner.lock() {
        g.apply_flushed(&final_flushed);
    } else {
        return JobOutcome::Failed {
            error: CoreError::Internal("segment planner mutex poisoned".to_owned()),
            checkpoint: None,
        };
    }

    let cp = match make_checkpoint(&planner) {
        Ok(cp) => cp,
        Err(e) => {
            return JobOutcome::Failed {
                error: e,
                checkpoint: None,
            };
        }
    };

    if let Some(err) = first_error {
        return match err {
            CoreError::NeedsBrowserAuth { status, reason } => JobOutcome::NeedsBrowserAuth {
                url: final_url_str,
                http_status: status,
                reason,
                checkpoint: Some(cp),
            },
            other => JobOutcome::Failed {
                error: other,
                checkpoint: Some(cp),
            },
        };
    }

    let (all_flushed, total_done) = match planner.lock() {
        Ok(g) => (g.all_flushed(), g.total_flushed()),
        Err(_) => {
            return JobOutcome::Failed {
                error: CoreError::Internal("segment planner mutex poisoned".to_owned()),
                checkpoint: Some(cp),
            };
        }
    };

    // If every segment finished and flushed safely before exit, complete instead of pausing at 100%.
    if all_flushed {
        return finish_and_verify(
            &spec,
            final_url_str,
            total_done,
            cp.segments,
            callbacks.as_ref(),
        )
        .await;
    }

    if *cancel.borrow_and_update() {
        return JobOutcome::Paused { checkpoint: cp };
    }

    JobOutcome::Failed {
        error: CoreError::Internal("workers exited before all segments flushed".to_owned()),
        checkpoint: Some(cp),
    }
}

fn build_mirror_pool(
    primary: &url::Url,
    raw_mirrors: &[String],
) -> Result<Option<MirrorPool>, CoreError> {
    if raw_mirrors.is_empty() {
        return Ok(None);
    }
    if raw_mirrors.len() > MAX_MIRRORS {
        tracing::warn!(
            count = raw_mirrors.len(),
            max = MAX_MIRRORS,
            "more than {MAX_MIRRORS} mirrors configured; only the first {MAX_MIRRORS} participate in failover"
        );
    }
    let mut extras = Vec::with_capacity(raw_mirrors.len().min(MAX_MIRRORS));
    for m in raw_mirrors.iter().take(MAX_MIRRORS) {
        match HttpClient::validate_url(m) {
            Ok(u) => extras.push(u),
            Err(e) => {
                return Err(CoreError::InvalidUrl(format!(
                    "invalid mirror URL `{m}`: {e}"
                )));
            }
        }
    }
    Ok(Some(MirrorPool::new(primary.clone(), extras)))
}

async fn plan_job(
    config: &EngineConfig,
    client: &HttpClient,
    spec: &JobSpec,
    callbacks: &dyn JobCallbacks,
    cancel: &mut watch::Receiver<bool>,
) -> Result<PlannedJob, Box<JobOutcome>> {
    if let Some(res) = spec.resume.clone() {
        let part_len_ok = std::fs::metadata(&spec.part_path)
            .is_ok_and(|m| m.is_file() && m.len() == res.total_bytes);
        if res.supports_ranges && part_len_ok {
            let has_validator = (res.etag_is_strong && res.etag.is_some())
                || res.last_modified.is_some()
                || spec.expected_checksum.is_some();
            if !has_validator {
                tracing::warn!(
                    url = %res.final_url,
                    "resuming without strong ETag, Last-Modified, or expected checksum; same-size remote changes cannot be detected"
                );
            }
            let (truncate_fresh, planner) = match SegmentPlanner::from_snapshot(
                res.total_bytes,
                res.segments,
                config.min_split_bytes,
                config.segment_align_bytes,
            ) {
                Ok(p) => (false, p),
                Err(_) => (
                    true,
                    SegmentPlanner::new_fresh(
                        Some(res.total_bytes),
                        spec.max_connections,
                        config.min_split_bytes,
                        config.segment_align_bytes,
                    ),
                ),
            };
            return Ok(PlannedJob {
                final_url: res.final_url,
                total_bytes: Some(res.total_bytes),
                supports_ranges: true,
                etag: res.etag,
                etag_is_strong: res.etag_is_strong,
                last_modified: res.last_modified,
                mime_type: None,
                truncate_fresh,
                planner,
            });
        }
    }

    probe_cancelable(config, client, spec, callbacks, cancel).await
}

async fn probe_cancelable(
    config: &EngineConfig,
    client: &HttpClient,
    spec: &JobSpec,
    callbacks: &dyn JobCallbacks,
    cancel: &mut watch::Receiver<bool>,
) -> Result<PlannedJob, Box<JobOutcome>> {
    let mut fut = Box::pin(probe_and_plan(config, client, spec, callbacks));
    let mut cancel_closed = false;

    loop {
        tokio::select! {
            res = &mut fut => return res,
            c = cancel.changed(), if !cancel_closed => {
                match c {
                    Ok(()) if *cancel.borrow_and_update() => {
                        return Err(Box::new(empty_paused_outcome(&spec.url)));
                    }
                    Ok(()) => {}
                    Err(_) => cancel_closed = true,
                }
            }
        }
    }
}

async fn probe_and_plan(
    config: &EngineConfig,
    client: &HttpClient,
    spec: &JobSpec,
    callbacks: &dyn JobCallbacks,
) -> Result<PlannedJob, Box<JobOutcome>> {
    let probe = if let Some(existing) = spec.initial_probe.clone() {
        existing
    } else {
        callbacks.on_state(JobState::Probing, &spec.url, None, None);
        probe_url(
            client,
            &spec.url,
            spec.referer.as_deref(),
            spec.user_agent.as_deref(),
            &spec.headers,
            spec.filename_hint.as_deref(),
        )
        .await
        .map_err(|e| {
            Box::new(JobOutcome::Failed {
                error: e,
                checkpoint: None,
            })
        })?
    };

    if probe.needs_browser_auth {
        return Err(Box::new(JobOutcome::NeedsBrowserAuth {
            url: probe.final_url,
            http_status: Some(probe.http_status),
            reason: probe
                .auth_reason
                .unwrap_or_else(|| "browser authorization required".to_owned()),
            checkpoint: None,
        }));
    }

    let conns = if probe.supports_ranges {
        spec.max_connections
    } else {
        1
    };
    let planner = SegmentPlanner::new_fresh(
        probe.total_bytes,
        conns,
        config.min_split_bytes,
        config.segment_align_bytes,
    );

    Ok(PlannedJob {
        final_url: probe.final_url,
        total_bytes: probe.total_bytes,
        supports_ranges: probe.supports_ranges,
        etag: probe.etag,
        etag_is_strong: probe.etag_is_strong,
        last_modified: probe.last_modified,
        mime_type: probe.mime_type,
        truncate_fresh: true,
        planner,
    })
}

fn empty_paused_outcome(url: &str) -> JobOutcome {
    JobOutcome::Paused {
        checkpoint: CheckpointPayload {
            final_url: url.to_owned(),
            total_bytes: None,
            supports_ranges: false,
            etag: None,
            etag_is_strong: false,
            last_modified: None,
            mime_type: None,
            segments: Vec::new(),
        },
    }
}

/// A pre-cancelled job with a resumable on-disk snapshot must report the saved
/// segments; otherwise `commit_checkpoint` would wipe them (`DELETE FROM segments`).
fn paused_outcome_preserving_resume(spec: &JobSpec) -> JobOutcome {
    if let Some(res) = &spec.resume
        && res.supports_ranges
        && std::fs::metadata(&spec.part_path)
            .is_ok_and(|m| m.is_file() && m.len() == res.total_bytes)
    {
        return JobOutcome::Paused {
            checkpoint: CheckpointPayload {
                final_url: res.final_url.clone(),
                total_bytes: Some(res.total_bytes),
                supports_ranges: true,
                etag: res.etag.clone(),
                etag_is_strong: res.etag_is_strong,
                last_modified: res.last_modified.clone(),
                mime_type: None,
                segments: res.segments.clone(),
            },
        };
    }
    empty_paused_outcome(&spec.url)
}

async fn finish_and_verify(
    spec: &JobSpec,
    final_url: String,
    total_bytes: u64,
    segments: Vec<SegmentSnapshot>,
    callbacks: &dyn JobCallbacks,
) -> JobOutcome {
    let actual_checksum = if let Some((algo, expected)) = &spec.expected_checksum {
        callbacks.on_state(JobState::Verifying, &final_url, Some(total_bytes), None);
        match verify_file_checksum(&spec.part_path, *algo, expected).await {
            Ok(hex) => Some(hex),
            Err(e) => {
                return JobOutcome::Failed {
                    error: e,
                    checkpoint: None,
                };
            }
        }
    } else {
        None
    };

    if let Err(e) = finalize_file(&spec.part_path, &spec.final_path) {
        return JobOutcome::Failed {
            error: CoreError::DiskIo(e),
            checkpoint: None,
        };
    }
    // Windows Mark-of-the-Web: `ZoneId=3` always; source URLs recorded for
    // Explorer/SmartScreen (stripped of CR/LF inside the writer).
    write_zone_identifier(
        &spec.final_path,
        Some(final_url.as_str()),
        spec.referer.as_deref(),
    );

    JobOutcome::Completed {
        final_url,
        total_bytes,
        actual_checksum,
        segments,
    }
}
