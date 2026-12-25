//! Full lifecycle orchestrator for a single download job.
//! Coordinates probe -> prealloc -> workers -> periodic `sync_data` checkpoint ->
//! finalization -> optional checksum verification.

use crate::alloc_budget::BufferBudget;
use crate::checksum::verify_file_checksum;
use crate::config::{EngineConfig, JobSpec};
use crate::disk_writer::{finalize_file, spawn_disk_writer, write_zone_identifier};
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

/// Trait implemented by `dlm-daemon` or `dlm-cli` to persist checkpoints & emit UI ticks.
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
    // Step 1: Probe remote resource (unless resuming with verified metadata).
    let (
        final_url_str,
        total_bytes,
        supports_ranges,
        etag,
        etag_is_strong,
        last_modified,
        mime_type,
        truncate_fresh,
        planner,
    ) = if let Some(res) = spec.resume.clone() {
        let can_use_snap = res.supports_ranges && spec.part_path.exists();
        if can_use_snap {
            if let Ok(p) = SegmentPlanner::from_snapshot(
                res.total_bytes,
                res.segments,
                config.min_split_bytes,
                config.segment_align_bytes,
            ) {
                (
                    res.final_url,
                    Some(res.total_bytes),
                    true,
                    res.etag,
                    res.etag_is_strong,
                    res.last_modified,
                    None,
                    false,
                    p,
                )
            } else {
                let p = SegmentPlanner::new_fresh(
                    Some(res.total_bytes),
                    spec.max_connections,
                    config.min_split_bytes,
                    config.segment_align_bytes,
                );
                (
                    res.final_url,
                    Some(res.total_bytes),
                    true,
                    res.etag,
                    res.etag_is_strong,
                    res.last_modified,
                    None,
                    true,
                    p,
                )
            }
        } else {
            // Re-probe fresh because server does not support resume or `.dlmpart` is missing.
            match probe_and_plan(&config, &client, &spec, callbacks.as_ref()).await {
                Ok(v) => v,
                Err(outcome) => return *outcome,
            }
        }
    } else {
        match probe_and_plan(&config, &client, &spec, callbacks.as_ref()).await {
            Ok(v) => v,
            Err(outcome) => return *outcome,
        }
    };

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

    // Wave 2: validate mirrors up front and build the health-scored failover
    // pool. Bytes must never be mixed from a mismatched file, so every mirror
    // is checked against `expected_total` at request-validation time.
    let mirror_pool = if spec.mirrors.is_empty() {
        None
    } else {
        if spec.mirrors.len() > 16 {
            tracing::warn!(
                count = spec.mirrors.len(),
                "more than 16 mirrors configured; only the first 16 participate in failover"
            );
        }
        let mut extras = Vec::with_capacity(spec.mirrors.len().min(16));
        for m in spec.mirrors.iter().take(16) {
            match HttpClient::validate_url(m) {
                Ok(u) => extras.push(u),
                Err(e) => {
                    return JobOutcome::Failed {
                        error: CoreError::InvalidUrl(format!("invalid mirror URL `{m}`: {e}")),
                        checkpoint: None,
                    };
                }
            }
        }
        Some(MirrorPool::new(final_url.clone(), extras))
    };

    // Strong ETag preferred for If-Range; fall back to Last-Modified (RFC 9110 §13.1.5).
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
        // Mutex poisoning here means a worker panicked mid-download: surface it
        // to the caller instead of silently emitting an empty checkpoint.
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

    // Handle 0-byte file cleanly without spawning network workers.
    if total_bytes == Some(0) {
        let writer = match spawn_disk_writer(
            &spec.part_path,
            Some(0),
            true,
            config.writer_channel_capacity,
            planner.initial_flushed_map(),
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
    let initial_flushed = match planner.lock() {
        Ok(g) => g.initial_flushed_map(),
        Err(_) => Vec::new(),
    };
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
    let job_budget = BufferBudget::new(config.per_job_buffer_budget_bytes);
    let metrics = Arc::new(JobMetrics::default());

    // P0: fan the external cancel signal and any worker's fatal error into one
    // internal cancel channel so sibling workers abort immediately instead of
    // racing on after one of them already hit a fatal error.
    let (inner_cancel_tx, inner_cancel) = watch::channel(false);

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

    while !workers.is_empty() {
        tokio::select! {
            res = workers.join_next() => {
                match res {
                    Some(Ok(Ok(()))) => {}
                    Some(Ok(Err(err))) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                            // P0: abort sibling workers immediately on fatal error.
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
                let (downloaded, active, segs) = match planner.lock() {
                    Ok(g) => (g.total_dispatched(), g.active_worker_count(), g.snapshot()),
                    Err(_) => (0, 0, Vec::new()),
                };
                callbacks.on_progress(ProgressTick {
                    state: JobState::Downloading,
                    downloaded_bytes: downloaded,
                    total_bytes,
                    speed_bps: speed,
                    eta_seconds: SpeedEstimator::eta_seconds(speed, downloaded, total_bytes),
                    active_connections: active,
                    segments: segs,
                });
            }
            _ = checkpoint_tick.tick() => {
                if let Ok(flushed) = writer.flush_and_report().await {
                    if let Ok(mut g) = planner.lock() {
                        g.apply_flushed(&flushed);
                    }
                    match make_checkpoint(&planner) {
                        Ok(cp) => callbacks.on_checkpoint(cp),
                        Err(e) => {
                            tracing::error!(error = %e, "checkpoint skipped: planner mutex poisoned");
                        }
                    }
                }
            }
            _ = cancel.changed() => {
                // P0: forward external pause/shutdown into the workers' channel.
                if *cancel.borrow() {
                    let _ = inner_cancel_tx.send(true);
                }
            }
        }
    }

    // Drain writer cleanly & issue final `sync_data()` barrier.
    let final_flushed = match writer.finish().await {
        Ok(f) => f,
        Err(e) => {
            return JobOutcome::Failed {
                error: e,
                checkpoint: make_checkpoint(&planner).ok(),
            };
        }
    };
    if let Ok(mut g) = planner.lock() {
        g.apply_flushed(&final_flushed);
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

    if *cancel.borrow() {
        return JobOutcome::Paused { checkpoint: cp };
    }

    let (all_flushed, total_done) = match planner.lock() {
        Ok(g) => (g.all_flushed(), g.total_flushed()),
        Err(_) => {
            return JobOutcome::Failed {
                error: CoreError::Internal("planner mutex poisoned".to_owned()),
                checkpoint: Some(cp),
            };
        }
    };

    if !all_flushed {
        return JobOutcome::Failed {
            error: CoreError::Internal("workers exited before all segments flushed".to_owned()),
            checkpoint: Some(cp),
        };
    }

    finish_and_verify(
        &spec,
        final_url_str,
        total_done,
        cp.segments,
        callbacks.as_ref(),
    )
    .await
}

#[allow(clippy::type_complexity)]
async fn probe_and_plan(
    config: &EngineConfig,
    client: &HttpClient,
    spec: &JobSpec,
    callbacks: &dyn JobCallbacks,
) -> Result<
    (
        String,
        Option<u64>,
        bool,
        Option<String>,
        bool,
        Option<String>,
        Option<String>,
        bool,
        SegmentPlanner,
    ),
    Box<JobOutcome>,
> {
    callbacks.on_state(JobState::Probing, &spec.url, None, None);
    let probe = match probe_url(
        client,
        &spec.url,
        spec.referer.as_deref(),
        spec.user_agent.as_deref(),
        &spec.headers,
        spec.filename_hint.as_deref(),
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            return Err(Box::new(JobOutcome::Failed {
                error: e,
                checkpoint: None,
            }));
        }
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

    Ok((
        probe.final_url,
        probe.total_bytes,
        probe.supports_ranges,
        probe.etag,
        probe.etag_is_strong,
        probe.last_modified,
        probe.mime_type,
        true,
        planner,
    ))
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
    // Windows Mark-of-the-Web: ZoneId=3 always; source URLs recorded for the
    // "show file origin" UI (stripped of CR/LF by the writer itself).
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
