//! Core daemon coordinator: owns active jobs, queue pump, event fan-out, and IPC dispatcher.

use crate::batch::expand_batch_pattern;
use crate::db::AsyncDb;
use crate::disk_space::{DiskSpaceCache, free_bytes_for_path};
use crate::memory_trim::trim_idle_memory;
use crate::naming::unique_destination;
use crate::power::SleepInhibitor;
use crate::scheduler::parse_hhmm;
use dlm_core::config::{EngineConfig, JobSpec, ResumeState};
use dlm_core::filename::{file_extension_lower, sanitize_filename};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter, probe_url};
use dlm_ipc::IpcPaths;
use dlm_ipc::auth::constant_time_eq;
use dlm_proto::event::{
    CategorySummary, Event, HostRuleSummary, JobProgress, MediaProbeResult, QueueSummary,
    ServerMessage,
};
use dlm_proto::request::{
    AddJobRequest, DeleteMode, Request, RequestEnvelope, Response, ResponseEnvelope,
};
use dlm_proto::{
    AppSettings, ErrorCode, JobId, JobState, JobSummary, PROTOCOL_VERSION, ProtocolError, QueueId,
};
use dlm_storage::segments_repo::CheckpointMeta;
use dlm_storage::{JobFilter, NewJobRow, StorageError};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::JoinHandle;

const SUBSCRIBER_QUEUE_CAP: usize = 64;
const PROGRESS_TICK_MS: u64 = 200; // 5 Hz — silky smooth without burning UI/CPU.

#[derive(Debug)]
struct ActiveJob {
    cancel_tx: watch::Sender<bool>,
    limiter: Arc<SpeedLimiter>,
    latest_tick: Arc<Mutex<Option<ProgressTick>>>,
    join: JoinHandle<()>,
}

#[derive(Debug)]
struct Subscriber {
    tx: mpsc::Sender<ServerMessage>,
}

#[derive(Debug)]
enum BgWork {
    Checkpoint {
        job_id: JobId,
        payload: CheckpointPayload,
    },
    StateChange {
        job_id: JobId,
        state: JobState,
        final_url: String,
        total_bytes: Option<u64>,
        mime_type: Option<String>,
    },
}

pub struct DaemonApp {
    pub paths: IpcPaths,
    pub token: String,
    pub db: AsyncDb,
    pub settings: RwLock<AppSettings>,
    pub engine_config: EngineConfig,
    pub http_client: HttpClient,
    pub host_policy: HostPolicyRegistry,
    pub global_budget: BufferBudget,
    pub global_limiter: Arc<SpeedLimiter>,
    active: Mutex<HashMap<JobId, ActiveJob>>,
    subscribers: Mutex<HashMap<u64, Subscriber>>,
    next_sub_id: std::sync::atomic::AtomicU64,
    bg_tx: mpsc::Sender<BgWork>,
    pub shutdown_tx: watch::Sender<bool>,
    /// Keeps the system awake while at least one job is actively transferring.
    pub sleep_inhibitor: Mutex<SleepInhibitor>,
}

struct DaemonCallbacks {
    job_id: JobId,
    latest_tick: Arc<Mutex<Option<ProgressTick>>>,
    bg_tx: mpsc::Sender<BgWork>,
}

impl JobCallbacks for DaemonCallbacks {
    fn on_state(
        &self,
        state: JobState,
        final_url: &str,
        total_bytes: Option<u64>,
        mime: Option<&str>,
    ) {
        let _ = self.bg_tx.try_send(BgWork::StateChange {
            job_id: self.job_id,
            state,
            final_url: final_url.to_owned(),
            total_bytes,
            mime_type: mime.map(ToOwned::to_owned),
        });
    }

    fn on_progress(&self, tick: ProgressTick) {
        if let Ok(mut slot) = self.latest_tick.lock() {
            *slot = Some(tick);
        }
    }

    fn on_checkpoint(&self, checkpoint: CheckpointPayload) {
        let _ = self.bg_tx.try_send(BgWork::Checkpoint {
            job_id: self.job_id,
            payload: checkpoint,
        });
    }
}

impl DaemonApp {
    pub async fn init(
        paths: IpcPaths,
        token: String,
    ) -> Result<Arc<Self>, Box<dyn std::error::Error>> {
        let db = AsyncDb::open(&paths.db_path)?;
        let now = now_unix();
        db.call(move |s| s.recover_interrupted_jobs(now)).await?;

        let mut settings = db.call(|s| s.load_settings()).await?;
        if settings.default_save_dir.trim().is_empty() {
            settings.default_save_dir = paths.default_downloads_dir.to_string_lossy().into_owned();
            let save_copy = settings.clone();
            db.call(move |s| s.save_settings(&save_copy, now)).await?;
        }

        let engine_config = EngineConfig {
            global_buffer_budget_bytes: settings.global_buffer_budget_bytes as usize,
            per_job_buffer_budget_bytes: settings.per_job_buffer_budget_bytes as usize,
            default_user_agent: settings.user_agent.clone(),
            ..EngineConfig::default()
        };
        let http_client = HttpClient::new(&engine_config)?;
        let global_budget = BufferBudget::new(engine_config.global_buffer_budget_bytes);
        let global_limiter = SpeedLimiter::new(settings.global_speed_limit_bps);
        let (shutdown_tx, _) = watch::channel(false);
        let (bg_tx, bg_rx) = mpsc::channel::<BgWork>(512);

        // Preload persisted 429/503 host caps so a restart keeps the learned caps.
        let host_policy = HostPolicyRegistry::new();
        if let Ok(rules) = db.call(|s| s.list_host_rules()).await {
            for rule in rules {
                host_policy.seed_host_cap(&rule.host, rule.max_connections, rule.last_429_at);
            }
        }

        let app = Arc::new(Self {
            paths,
            token,
            db,
            settings: RwLock::new(settings),
            engine_config,
            http_client,
            host_policy,
            global_budget,
            global_limiter,
            active: Mutex::new(HashMap::new()),
            subscribers: Mutex::new(HashMap::new()),
            next_sub_id: std::sync::atomic::AtomicU64::new(1),
            bg_tx,
            shutdown_tx,
            sleep_inhibitor: Mutex::new(SleepInhibitor::new()),
        });

        spawn_bg_writer(Arc::clone(&app), bg_rx);
        spawn_progress_broadcaster(Arc::clone(&app));
        crate::scheduler::spawn_queue_scheduler(Arc::clone(&app));
        Ok(app)
    }

    pub fn register_subscriber(&self, tx: mpsc::Sender<ServerMessage>) -> u64 {
        let id = self
            .next_sub_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(mut map) = self.subscribers.lock() {
            map.insert(id, Subscriber { tx });
        }
        id
    }

    pub fn unregister_subscriber(&self, id: u64) {
        if let Ok(mut map) = self.subscribers.lock() {
            map.remove(&id);
        }
    }

    fn broadcast_event(&self, event: Event) {
        let msg = ServerMessage::Event(event);
        let mut stale = Vec::new();
        if let Ok(map) = self.subscribers.lock() {
            for (&id, sub) in map.iter() {
                if let Err(mpsc::error::TrySendError::Closed(_)) = sub.tx.try_send(msg.clone()) {
                    stale.push(id);
                }
            }
        }
        if !stale.is_empty() {
            if let Ok(mut map) = self.subscribers.lock() {
                for id in stale {
                    map.remove(&id);
                }
            }
        }
    }

    pub async fn handle_request(
        self: &Arc<Self>,
        env: RequestEnvelope,
        client_tx: &mpsc::Sender<ServerMessage>,
        subscribed_id: &mut Option<u64>,
    ) -> ResponseEnvelope {
        if !constant_time_eq(&env.token, &self.token) {
            return ResponseEnvelope {
                id: env.id,
                result: Err(ProtocolError::new(
                    ErrorCode::Unauthorized,
                    "invalid IPC session token",
                )),
            };
        }

        let result = self.dispatch(env.request, client_tx, subscribed_id).await;
        ResponseEnvelope { id: env.id, result }
    }

    #[allow(clippy::too_many_lines)]
    async fn dispatch(
        self: &Arc<Self>,
        req: Request,
        client_tx: &mpsc::Sender<ServerMessage>,
        subscribed_id: &mut Option<u64>,
    ) -> Result<Response, ProtocolError> {
        match req {
            Request::Handshake {
                protocol_version,
                client_name: _,
                subscribe_events,
            } => {
                if protocol_version != PROTOCOL_VERSION {
                    return Err(ProtocolError::new(
                        ErrorCode::ProtocolMismatch,
                        format!("client protocol {protocol_version} != daemon {PROTOCOL_VERSION}"),
                    ));
                }
                if subscribe_events && subscribed_id.is_none() {
                    *subscribed_id = Some(self.register_subscriber(client_tx.clone()));
                }
                Ok(Response::HandshakeOk {
                    protocol_version: PROTOCOL_VERSION,
                    daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
                })
            }
            Request::Ping => Ok(Response::Pong),
            Request::ProbeUrl {
                url,
                referer,
                user_agent,
                headers,
            } => {
                let outcome = probe_url(
                    &self.http_client,
                    &url,
                    referer.as_deref(),
                    user_agent.as_deref(),
                    &headers,
                    None,
                )
                .await
                .map_err(|e| e.to_protocol_error())?;
                Ok(Response::Probe(outcome.to_proto()))
            }
            Request::AddJob(req) => {
                let job = self.add_job(req).await?;
                Ok(Response::JobCreated { job })
            }
            Request::ListJobs {
                state,
                category_id,
                queue_id,
                search,
                limit,
                offset,
            } => {
                let filter = JobFilter {
                    state,
                    category_id,
                    queue_id,
                    search,
                    limit: limit.unwrap_or(500),
                    offset: offset.unwrap_or(0),
                };
                let (rows, total) = self
                    .db
                    .call(move |s| s.list_jobs(&filter))
                    .await
                    .map_err(storage_err)?;
                let mut items: Vec<JobSummary> = rows.into_iter().map(|r| r.summary).collect();
                self.overlay_live_metrics(&mut items);
                Ok(Response::Jobs { items, total })
            }
            Request::GetJob { job_id } => {
                let row = self
                    .db
                    .call(move |s| s.get_job(job_id))
                    .await
                    .map_err(storage_err)?
                    .ok_or_else(|| ProtocolError::new(ErrorCode::NotFound, "job not found"))?;
                let mut items = vec![row.summary];
                self.overlay_live_metrics(&mut items);
                match items.pop() {
                    Some(job) => Ok(Response::Job { job }),
                    None => Err(ProtocolError::new(ErrorCode::NotFound, "job not found")),
                }
            }
            Request::PauseJob { job_id } => {
                self.pause_job(job_id).await?;
                Ok(Response::Ok)
            }
            Request::PauseAll => {
                self.pause_all().await?;
                Ok(Response::Ok)
            }
            Request::ResumeJob { job_id } => {
                self.resume_job(job_id).await?;
                Ok(Response::Ok)
            }
            Request::RefreshJobAuth {
                job_id,
                new_url,
                referer,
                user_agent,
                headers,
                resume_now,
            } => {
                HttpClient::validate_url(&new_url).map_err(|e| e.to_protocol_error())?;
                let now = now_unix();
                self.db
                    .call(move |s| {
                        s.update_job_auth(
                            job_id,
                            &new_url,
                            referer.as_deref(),
                            user_agent.as_deref(),
                            &headers,
                            now,
                        )
                    })
                    .await
                    .map_err(storage_err)?;
                if resume_now {
                    self.resume_job(job_id).await?;
                }
                Ok(Response::Ok)
            }
            Request::DeleteJob { job_id, mode } => {
                self.delete_job(job_id, mode).await?;
                Ok(Response::Affected { count: 1 })
            }
            Request::DeleteCompleted { mode } => {
                let removed = self
                    .db
                    .call(|s| s.delete_completed())
                    .await
                    .map_err(storage_err)?;
                let count = removed.len() as u64;
                if mode == DeleteMode::WithFiles {
                    for job in &removed {
                        remove_regular_file(
                            Path::new(&job.summary.save_dir).join(&job.summary.filename),
                        );
                        remove_regular_file(PathBuf::from(&job.part_path));
                    }
                }
                for job in removed {
                    self.broadcast_event(Event::JobRemoved {
                        job_id: job.summary.id,
                    });
                }
                Ok(Response::Affected { count })
            }
            Request::SetGlobalSpeedLimit { bytes_per_sec } => {
                let clean = bytes_per_sec.filter(|&v| v > 0);
                self.global_limiter.set_rate(clean);
                let mut settings = self.settings.write().await;
                settings.global_speed_limit_bps = clean;
                let save_copy = settings.clone();
                drop(settings);
                let now = now_unix();
                self.db
                    .call(move |s| s.save_settings(&save_copy, now))
                    .await
                    .map_err(storage_err)?;
                Ok(Response::Ok)
            }
            Request::SetJobSpeedLimit {
                job_id,
                bytes_per_sec,
            } => {
                let clean = bytes_per_sec.filter(|&v| v > 0);
                if let Ok(map) = self.active.lock() {
                    if let Some(aj) = map.get(&job_id) {
                        aj.limiter.set_rate(clean);
                    }
                }
                let now = now_unix();
                self.db
                    .call(move |s| {
                        s.conn().execute(
                            "UPDATE jobs SET speed_limit_bps = ?1, updated_at = ?2 WHERE id = ?3",
                            rusqlite_params_limit(clean, now, job_id),
                        )?;
                        Ok(())
                    })
                    .await
                    .map_err(storage_err)?;
                Ok(Response::Ok)
            }
            Request::StartQueue { queue_id } => {
                self.db
                    .call(move |s| s.set_queue_running(&queue_id, true))
                    .await
                    .map_err(storage_err)?;
                self.pump_scheduler().await;
                Ok(Response::Ok)
            }
            Request::StopQueue { queue_id } => {
                self.db
                    .call(move |s| s.set_queue_running(&queue_id, false))
                    .await
                    .map_err(storage_err)?;
                Ok(Response::Ok)
            }
            Request::GetSettings => Ok(Response::Settings {
                settings: self.settings.read().await.clone(),
            }),
            Request::UpdateSettings { mut settings } => {
                settings.sanitize();
                self.global_limiter
                    .set_rate(settings.global_speed_limit_bps);
                let save_copy = settings.clone();
                *self.settings.write().await = settings;
                let now = now_unix();
                self.db
                    .call(move |s| s.save_settings(&save_copy, now))
                    .await
                    .map_err(storage_err)?;
                self.pump_scheduler().await;
                Ok(Response::Ok)
            }
            Request::ListQueues => {
                let rows = self
                    .db
                    .call(|s| s.list_queues())
                    .await
                    .map_err(storage_err)?;
                let items = rows
                    .into_iter()
                    .map(|q| QueueSummary {
                        id: q.id,
                        name: q.name,
                        max_concurrent: q.max_concurrent,
                        start_time: q.start_time,
                        stop_time: q.stop_time,
                        post_action: q.post_action,
                        is_running: q.is_running,
                    })
                    .collect();
                Ok(Response::Queues { items })
            }
            Request::UpdateQueue {
                queue_id,
                name,
                max_concurrent,
                start_time,
                stop_time,
                post_action,
            } => {
                if let Some(s) = start_time.as_deref()
                    && parse_hhmm(s).is_none()
                {
                    return Err(ProtocolError::new(
                        ErrorCode::InvalidRequest,
                        format!("invalid start_time HH:MM: {s}"),
                    ));
                }
                if let Some(s) = stop_time.as_deref()
                    && parse_hhmm(s).is_none()
                {
                    return Err(ProtocolError::new(
                        ErrorCode::InvalidRequest,
                        format!("invalid stop_time HH:MM: {s}"),
                    ));
                }
                self.db
                    .call(move |s| {
                        s.update_queue(
                            &queue_id,
                            name.as_deref(),
                            max_concurrent,
                            start_time.as_deref(),
                            stop_time.as_deref(),
                            post_action,
                        )
                    })
                    .await
                    .map_err(storage_err)?;
                Ok(Response::Ok)
            }
            Request::ListCategories => {
                let rows = self
                    .db
                    .call(|s| s.list_categories())
                    .await
                    .map_err(storage_err)?;
                let items = rows
                    .into_iter()
                    .map(|c| CategorySummary {
                        id: c.id,
                        name_key: c.name_key,
                        extensions: c.extensions,
                        default_dir: c.default_dir,
                    })
                    .collect();
                Ok(Response::Categories { items })
            }
            Request::ListHostRules => {
                let rows = self
                    .db
                    .call(|s| s.list_host_rules())
                    .await
                    .map_err(storage_err)?;
                let items = rows
                    .into_iter()
                    .map(|r| HostRuleSummary {
                        host: r.host,
                        max_connections: r.max_connections,
                        last_429_at: r.last_429_at,
                    })
                    .collect();
                Ok(Response::HostRules { items })
            }
            Request::DeleteHostRule { host } => {
                let deleted = self
                    .db
                    .call(move |s| s.delete_host_rule(&host))
                    .await
                    .map_err(storage_err)?;
                Ok(Response::Affected {
                    count: u64::from(deleted),
                })
            }
            Request::AddBatchJobs {
                url_pattern,
                save_dir,
                queue_id,
                max_connections,
                start_immediately,
            } => {
                let urls = expand_batch_pattern(&url_pattern)
                    .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, e))?;
                let mut ids = Vec::new();
                for url in urls {
                    let req = AddJobRequest {
                        url: url.clone(),
                        filename: None,
                        save_dir: save_dir.clone(),
                        category_id: None,
                        queue_id: queue_id.clone(),
                        max_connections,
                        speed_limit_bps: None,
                        start_immediately: false,
                        referer: None,
                        user_agent: None,
                        headers: Vec::new(),
                        tab_url: None,
                        description: None,
                        checksum: None,
                    };
                    let job = self.add_job(req).await?;
                    ids.push(job.id);
                }
                let count = ids.len() as u64;
                if start_immediately {
                    self.pump_scheduler().await;
                }
                Ok(Response::JobsCreated { count, ids })
            }
            Request::ProbeMedia {
                url,
                referer,
                user_agent,
            } => {
                let info = dlm_protocols::ytdlp::probe_media(
                    &url,
                    referer.as_deref(),
                    user_agent.as_deref(),
                    None,
                )
                .await
                .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, e.to_string()))?;
                Ok(Response::MediaProbe(MediaProbeResult {
                    title: info.title,
                    duration_secs: info.duration_secs.map(|d| d.max(0.0) as u64),
                    formats: info
                        .formats
                        .into_iter()
                        .map(|f| dlm_proto::event::MediaFormatSummary {
                            format_id: f.format_id,
                            ext: f.ext,
                            height: f.height,
                            filesize: f.filesize,
                            vcodec: f.vcodec,
                            acodec: f.acodec,
                        })
                        .collect(),
                }))
            }
            Request::AddMediaJob {
                url,
                format_selector,
                filename,
                save_dir,
                referer,
                user_agent,
                headers,
            } => {
                let job = self
                    .add_media_job(
                        url,
                        format_selector,
                        filename,
                        save_dir,
                        referer,
                        user_agent,
                        headers,
                    )
                    .await?;
                Ok(Response::JobCreated { job })
            }
            Request::Shutdown => {
                let _ = self.shutdown_tx.send(true);
                Ok(Response::Ok)
            }
        }
    }

    async fn add_job(self: &Arc<Self>, req: AddJobRequest) -> Result<JobSummary, ProtocolError> {
        let parsed = HttpClient::validate_url(&req.url).map_err(|e| e.to_protocol_error())?;
        let settings = self.settings.read().await.clone();

        let raw_name = req
            .filename
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| dlm_core::filename::filename_from_url(&parsed))
            .unwrap_or_else(|| "download".to_owned());
        let safe_name = sanitize_filename(&raw_name);

        let category_id = match req.category_id {
            Some(c) => Some(c),
            None => match file_extension_lower(&safe_name) {
                Some(ext) => self
                    .db
                    .call(move |s| s.match_category_by_ext(&ext))
                    .await
                    .map_err(storage_err)?,
                None => None,
            },
        };

        let save_dir_str = req
            .save_dir
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(settings.default_save_dir);
        let save_dir = PathBuf::from(&save_dir_str);
        std::fs::create_dir_all(&save_dir)
            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;

        let existing_names: HashSet<String> = self
            .db
            .call(|s| {
                let (rows, _) = s.list_jobs(&JobFilter {
                    limit: 5000,
                    ..JobFilter::default()
                })?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.summary.filename.to_ascii_lowercase())
                    .collect())
            })
            .await
            .map_err(storage_err)?;

        let (filename, _final_path, part_path) =
            unique_destination(&save_dir, &safe_name, &existing_names);

        let id = JobId::new();
        let initial_state = if req.start_immediately {
            JobState::Queued
        } else {
            JobState::Paused
        };
        let queue_id = req.queue_id.unwrap_or_else(QueueId::main);
        let max_conns = req
            .max_connections
            .unwrap_or(settings.default_connections_per_job)
            .clamp(1, 32);
        let now = now_unix();
        let (algo, exp_hex) = match req.checksum {
            Some(c) => (Some(c.algo), Some(c.hex_digest)),
            None => (None, None),
        };

        let row = NewJobRow {
            id,
            url: req.url,
            filename,
            save_dir: save_dir_str,
            part_path: part_path.to_string_lossy().into_owned(),
            category_id,
            queue_id: Some(queue_id),
            state: initial_state,
            max_connections: max_conns,
            speed_limit_bps: req.speed_limit_bps.filter(|&v| v > 0),
            referer: req.referer,
            user_agent: req.user_agent,
            headers: req.headers,
            tab_url: req.tab_url,
            description: req.description,
            checksum_algo: algo,
            expected_checksum: exp_hex,
            now_unix: now,
        };

        self.db
            .call(move |s| s.insert_job(&row))
            .await
            .map_err(storage_err)?;

        let stored = self
            .db
            .call(move |s| s.get_job(id))
            .await
            .map_err(storage_err)?
            .ok_or_else(|| ProtocolError::new(ErrorCode::Internal, "inserted job missing"))?;

        self.broadcast_event(Event::JobAdded {
            job: stored.summary.clone(),
        });

        if req.start_immediately {
            self.pump_scheduler().await;
        }
        Ok(stored.summary)
    }

    async fn pause_job(self: &Arc<Self>, job_id: JobId) -> Result<(), ProtocolError> {
        let cancel_and_join = self.active.lock().ok().and_then(|mut map| {
            map.remove(&job_id).map(|aj| {
                let _ = aj.cancel_tx.send(true);
                aj.join
            })
        });
        if let Some(join) = cancel_and_join {
            let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
        } else {
            let now = now_unix();
            self.db
                .call(move |s| s.update_job_state(job_id, JobState::Paused, None, None, false, now))
                .await
                .map_err(storage_err)?;
        }
        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;
        Ok(())
    }

    pub async fn pause_all(self: &Arc<Self>) -> Result<(), ProtocolError> {
        let now = now_unix();
        // Pause queued rows FIRST so exiting workers don't trigger
        // pump_scheduler() on them while we are draining.
        let _ = self
            .db
            .call(move |s| {
                s.conn().execute(
                    "UPDATE jobs SET state = 'paused', updated_at = ?1 WHERE state = 'queued'",
                    [now],
                )?;
                Ok(())
            })
            .await;

        let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = self
            .active
            .lock()
            .map(|mut m| {
                m.drain()
                    .map(|(id, aj)| (id, aj.cancel_tx, aj.join))
                    .collect()
            })
            .unwrap_or_default();

        for (_, tx, _) in &handles {
            let _ = tx.send(true);
        }
        for (_, _, join) in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
        }
        trim_idle_memory();
        Ok(())
    }

    async fn resume_job(self: &Arc<Self>, job_id: JobId) -> Result<(), ProtocolError> {
        let existing = self
            .db
            .call(move |s| s.get_job(job_id))
            .await
            .map_err(storage_err)?
            .ok_or_else(|| ProtocolError::new(ErrorCode::NotFound, "job not found"))?;
        if !existing.summary.state.can_resume() {
            return Ok(());
        }
        let now = now_unix();
        self.db
            .call(move |s| s.update_job_state(job_id, JobState::Queued, None, None, false, now))
            .await
            .map_err(storage_err)?;
        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;
        Ok(())
    }

    async fn delete_job(
        self: &Arc<Self>,
        job_id: JobId,
        mode: DeleteMode,
    ) -> Result<(), ProtocolError> {
        if let Some(aj) = self.active.lock().ok().and_then(|mut m| m.remove(&job_id)) {
            let _ = aj.cancel_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(5), aj.join).await;
        }
        let removed = self
            .db
            .call(move |s| s.delete_job(job_id))
            .await
            .map_err(storage_err)?;
        if let Some(job) = removed {
            if mode == DeleteMode::WithFiles {
                remove_regular_file(Path::new(&job.summary.save_dir).join(&job.summary.filename));
                remove_regular_file(PathBuf::from(&job.part_path));
            }
            self.broadcast_event(Event::JobRemoved { job_id });
        }
        self.pump_scheduler().await;
        Ok(())
    }

    pub async fn pump_scheduler(self: &Arc<Self>) {
        if *self.shutdown_tx.borrow() {
            return;
        }
        let max_active = self.settings.read().await.max_active_jobs as usize;
        let current_active = self.active.lock().map_or(0, |m| m.len());
        if current_active >= max_active {
            return;
        }
        let slots = max_active - current_active;

        let queued = self
            .db
            .call(move |s| {
                s.list_jobs(&JobFilter {
                    state: Some(JobState::Queued),
                    limit: slots as u32,
                    offset: 0,
                    ..JobFilter::default()
                })
            })
            .await;

        let Ok((jobs, _)) = queued else {
            return;
        };

        for stored in jobs {
            self.spawn_job(stored).await;
        }
    }

    /// Type-erased future so the async-recursion cycle (`spawn_job` ->
    /// spawned job task -> `finish_job` -> `pump_scheduler` -> `spawn_job`)
    /// never has to prove a concrete future's `Send` bound against itself.
    fn spawn_job(
        self: &Arc<Self>,
        stored: dlm_storage::StoredJob,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(Self::spawn_job_inner(self, stored))
    }

    async fn spawn_job_inner(self: &Arc<Self>, stored: dlm_storage::StoredJob) {
        let job_id = stored.summary.id;
        let already = self.active.lock().map_or(true, |m| m.contains_key(&job_id));
        if already {
            return;
        }

        // Guard against starting when disk space is below the configured
        // reserve, or when the remaining bytes of a known-size download cannot
        // possibly fit (so sparse NTFS pre-alloc cannot start a 20 GB file onto
        // a 1 GB drive).
        let save_dir = PathBuf::from(&stored.summary.save_dir);
        let min_free = self.settings.read().await.min_free_disk_bytes;
        let remaining = stored.summary.total_bytes.map_or(0, |total| {
            total.saturating_sub(stored.summary.downloaded_bytes)
        });
        if let Some(avail) = free_bytes_for_path(&save_dir) {
            if avail < min_free.saturating_add(remaining) {
                let now = now_unix();
                let msg = format!(
                    "free disk {avail} bytes is below required {} bytes (reserve {min_free} + remaining {remaining})",
                    min_free.saturating_add(remaining)
                );
                let _ = self
                    .db
                    .call(move |s| {
                        s.update_job_state(
                            job_id,
                            JobState::Failed,
                            Some(ErrorCode::InsufficientDiskSpace),
                            Some(&msg),
                            false,
                            now,
                        )
                    })
                    .await;
                self.emit_job_updated(job_id).await;
                return;
            }
        }

        let segs = self
            .db
            .call(move |s| s.load_segments(job_id))
            .await
            .unwrap_or_default();

        let resume = match (stored.summary.total_bytes, stored.summary.supports_ranges) {
            (Some(total), true) if !segs.is_empty() => Some(ResumeState {
                final_url: stored
                    .summary
                    .final_url
                    .clone()
                    .unwrap_or_else(|| stored.summary.url.clone()),
                total_bytes: total,
                supports_ranges: true,
                etag: stored.etag.clone(),
                etag_is_strong: stored.etag_is_strong,
                last_modified: stored.last_modified.clone(),
                segments: segs,
            }),
            _ => None,
        };

        let force_http1 = self.settings.read().await.force_http1_for_segments;
        let spec = JobSpec {
            url: stored
                .summary
                .final_url
                .clone()
                .unwrap_or_else(|| stored.summary.url.clone()),
            referer: stored.referer,
            user_agent: stored.user_agent,
            headers: stored.headers,
            filename_hint: Some(stored.summary.filename.clone()),
            final_path: save_dir.join(&stored.summary.filename),
            part_path: PathBuf::from(&stored.part_path),
            max_connections: stored.summary.max_connections,
            speed_limit_bps: stored.summary.speed_limit_bps,
            expected_checksum: stored
                .summary
                .checksum_algo
                .zip(stored.summary.expected_checksum),
            resume,
            force_http1_for_segments: force_http1,
        };

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let job_limiter = SpeedLimiter::new(spec.speed_limit_bps);
        let latest_tick = Arc::new(Mutex::new(None));
        let callbacks = Arc::new(DaemonCallbacks {
            job_id,
            latest_tick: Arc::clone(&latest_tick),
            bg_tx: self.bg_tx.clone(),
        });

        let app = Arc::clone(self);
        let config = self.engine_config.clone();
        let client = self.http_client.clone();
        let policy = self.host_policy.clone();
        let g_budget = self.global_budget.clone();
        let g_limiter = Arc::clone(&self.global_limiter);
        let j_limiter = Arc::clone(&job_limiter);

        let join = tokio::spawn(async move {
            let outcome = run_job(
                config, client, policy, g_budget, g_limiter, j_limiter, spec, cancel_rx, callbacks,
            )
            .await;

            app.finish_job(job_id, outcome).await;
        });

        if let Ok(mut map) = self.active.lock() {
            map.insert(
                job_id,
                ActiveJob {
                    cancel_tx,
                    limiter: job_limiter,
                    latest_tick,
                    join,
                },
            );
        }
        if let Ok(mut p) = self.sleep_inhibitor.lock() {
            p.set_active(true);
        }
    }

    async fn finish_job(self: &Arc<Self>, job_id: JobId, outcome: JobOutcome) {
        if let Ok(mut map) = self.active.lock() {
            map.remove(&job_id);
        }
        let now = now_unix();
        let keep_secrets = self.settings.read().await.keep_secrets_after_completion;
        let completed_final_url = match &outcome {
            JobOutcome::Completed { final_url, .. } => Some(final_url.clone()),
            _ => None,
        };

        match outcome {
            JobOutcome::Completed {
                final_url,
                total_bytes,
                actual_checksum,
                segments,
            } => {
                let _ = self
                    .db
                    .call(move |s| {
                        s.commit_checkpoint(
                            job_id,
                            &CheckpointMeta {
                                final_url: &final_url,
                                total_bytes: Some(total_bytes),
                                supports_ranges: true,
                                etag: None,
                                etag_is_strong: false,
                                last_modified: None,
                                mime_type: None,
                                segments: &segments,
                                now_unix: now,
                            },
                        )?;
                        s.mark_job_completed(
                            job_id,
                            &final_url,
                            total_bytes,
                            actual_checksum.as_deref(),
                            !keep_secrets,
                            now,
                        )
                    })
                    .await;
            }
            JobOutcome::Paused { checkpoint } => {
                let _ = persist_checkpoint(&self.db, job_id, checkpoint, now).await;
                let _ = self
                    .db
                    .call(move |s| {
                        s.update_job_state(job_id, JobState::Paused, None, None, false, now)
                    })
                    .await;
            }
            JobOutcome::NeedsBrowserAuth {
                url,
                http_status,
                reason,
                checkpoint,
            } => {
                if let Some(cp) = checkpoint {
                    let _ = persist_checkpoint(&self.db, job_id, cp, now).await;
                }
                let r_copy = reason.clone();
                let _ = self
                    .db
                    .call(move |s| {
                        s.update_job_state(
                            job_id,
                            JobState::NeedsBrowserAuth,
                            Some(ErrorCode::NeedsBrowserAuth),
                            Some(&r_copy),
                            false,
                            now,
                        )
                    })
                    .await;
                self.broadcast_event(Event::NeedsBrowserAuth {
                    job_id,
                    url,
                    http_status,
                    reason,
                });
            }
            JobOutcome::Failed { error, checkpoint } => {
                if let Some(cp) = checkpoint {
                    let _ = persist_checkpoint(&self.db, job_id, cp, now).await;
                }
                let code = error.code();
                let detail = error.to_string();
                let _ = self
                    .db
                    .call(move |s| {
                        s.update_job_state(
                            job_id,
                            JobState::Failed,
                            Some(code),
                            Some(&detail),
                            false,
                            now,
                        )
                    })
                    .await;
            }
        }

        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;

        // Persist the learned (or manual) 429/503 cap for this job's host so a
        // restart keeps the back-off instead of hammering the server again.
        if let Some(final_url) = completed_final_url
            && let Some(host) = url::Url::parse(&final_url)
                .ok()
                .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
            && let Some(cap) = self.host_policy.current_cap_override(&host)
        {
            let _ = self
                .db
                .call(move |s| s.upsert_host_cap(&host, cap, Some(now)))
                .await;
        }

        let active_left = self.active.lock().map_or(0, |m| m.len());
        if active_left == 0 {
            if let Ok(mut p) = self.sleep_inhibitor.lock() {
                p.set_active(false);
            }
            trim_idle_memory();
        }
    }

    async fn add_media_job(
        self: &Arc<Self>,
        url: String,
        format_selector: String,
        filename: Option<String>,
        save_dir: Option<String>,
        referer: Option<String>,
        user_agent: Option<String>,
        headers: Vec<dlm_proto::HeaderEntry>,
    ) -> Result<JobSummary, ProtocolError> {
        HttpClient::validate_url(&url).map_err(|e| e.to_protocol_error())?;
        dlm_protocols::ytdlp::validate_format_selector(&format_selector)
            .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, e.to_string()))?;

        let settings = self.settings.read().await.clone();
        let save_dir_str = save_dir
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(settings.default_save_dir);
        let save_dir_path = PathBuf::from(&save_dir_str);
        std::fs::create_dir_all(&save_dir_path)
            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;

        let raw_name = filename
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "media-download".to_owned());
        let safe_name = sanitize_filename(&raw_name);
        let existing_names: HashSet<String> = self
            .db
            .call(|s| {
                let (rows, _) = s.list_jobs(&JobFilter {
                    limit: 5000,
                    ..JobFilter::default()
                })?;
                Ok(rows
                    .into_iter()
                    .map(|r| r.summary.filename.to_ascii_lowercase())
                    .collect())
            })
            .await
            .map_err(storage_err)?;
        let (final_name, _final_path, part_path) =
            unique_destination(&save_dir_path, &safe_name, &existing_names);

        let id = JobId::new();
        let now = now_unix();
        let row = NewJobRow {
            id,
            url: url.clone(),
            filename: final_name,
            save_dir: save_dir_str,
            part_path: part_path.to_string_lossy().into_owned(),
            category_id: None,
            queue_id: Some(QueueId::main()),
            state: JobState::Downloading,
            max_connections: 1,
            speed_limit_bps: None,
            referer: referer.clone(),
            user_agent: user_agent.clone(),
            headers,
            tab_url: None,
            description: Some("media job (yt-dlp)".to_owned()),
            checksum_algo: None,
            expected_checksum: None,
            now_unix: now,
        };
        self.db
            .call(move |s| s.insert_job(&row))
            .await
            .map_err(storage_err)?;

        let stored = self
            .db
            .call(move |s| s.get_job(id))
            .await
            .map_err(storage_err)?
            .ok_or_else(|| ProtocolError::new(ErrorCode::Internal, "inserted job missing"))?;
        self.broadcast_event(Event::JobAdded {
            job: stored.summary.clone(),
        });

        self.spawn_media_job(
            id,
            url,
            format_selector,
            filename,
            referer,
            user_agent,
            save_dir_path,
        )
        .await;
        Ok(stored.summary)
    }

    async fn spawn_media_job(
        self: &Arc<Self>,
        job_id: JobId,
        url: String,
        format_selector: String,
        filename: Option<String>,
        referer: Option<String>,
        user_agent: Option<String>,
        output_dir: PathBuf,
    ) {
        let already = self.active.lock().map_or(true, |m| m.contains_key(&job_id));
        if already {
            return;
        }

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let latest_tick = Arc::new(Mutex::new(None));
        let job_limiter = SpeedLimiter::new(None);

        let app = Arc::clone(self);
        let tick_slot = Arc::clone(&latest_tick);
        let limiter = Arc::clone(&job_limiter);
        let join = tokio::spawn(async move {
            let ffmpeg_dir = dlm_protocols::find_tool("ffmpeg").and_then(|p| {
                p.parent()
                    .map(std::path::Path::to_path_buf)
                    .filter(|d| !d.as_os_str().is_empty())
            });
            let args = dlm_protocols::ytdlp::YtdlpDownloadArgs {
                url,
                format_selector,
                output_dir,
                fixed_filename: filename,
                referer,
                user_agent,
                netscape_cookies: None,
                ffmpeg_location: ffmpeg_dir,
            };
            let result = dlm_protocols::ytdlp::download_media(&args, &mut cancel_rx, |prog| {
                let tick = ProgressTick {
                    state: JobState::Downloading,
                    downloaded_bytes: prog.downloaded_bytes.unwrap_or(0),
                    total_bytes: prog.total_bytes,
                    speed_bps: prog.speed_bps.unwrap_or(0),
                    eta_seconds: prog.eta_seconds,
                    active_connections: 1,
                    segments: Vec::new(),
                };
                if let Ok(mut slot) = tick_slot.lock() {
                    *slot = Some(tick);
                }
            })
            .await;
            app.finish_media_job(job_id, result, cancel_rx, limiter)
                .await;
        });

        if let Ok(mut map) = self.active.lock() {
            map.insert(
                job_id,
                ActiveJob {
                    cancel_tx,
                    limiter: job_limiter,
                    latest_tick,
                    join,
                },
            );
        }
        if let Ok(mut p) = self.sleep_inhibitor.lock() {
            p.set_active(true);
        }
    }

    async fn finish_media_job(
        self: &Arc<Self>,
        job_id: JobId,
        result: Result<(), dlm_protocols::ProtocolAdapterError>,
        cancel_rx: watch::Receiver<bool>,
        _limiter: Arc<SpeedLimiter>,
    ) {
        if let Ok(mut map) = self.active.lock() {
            map.remove(&job_id);
        }
        let now = now_unix();
        if *cancel_rx.borrow() {
            let _ = self
                .db
                .call(move |s| s.update_job_state(job_id, JobState::Paused, None, None, false, now))
                .await;
        } else {
            match result {
                Ok(()) => {
                    let _ = self
                        .db
                        .call(move |s| {
                            s.update_job_state(job_id, JobState::Completed, None, None, false, now)
                        })
                        .await;
                }
                Err(e) => {
                    let code = ErrorCode::InvalidRequest;
                    let detail = e.to_string();
                    let _ = self
                        .db
                        .call(move |s| {
                            s.update_job_state(
                                job_id,
                                JobState::Failed,
                                Some(code),
                                Some(&detail),
                                false,
                                now,
                            )
                        })
                        .await;
                }
            }
        }
        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;

        let active_left = self.active.lock().map_or(0, |m| m.len());
        if active_left == 0 {
            if let Ok(mut p) = self.sleep_inhibitor.lock() {
                p.set_active(false);
            }
            trim_idle_memory();
        }
    }

    async fn emit_job_updated(&self, job_id: JobId) {
        if let Ok(Some(row)) = self.db.call(move |s| s.get_job(job_id)).await {
            self.broadcast_event(Event::JobUpdated { job: row.summary });
        }
    }

    fn overlay_live_metrics(&self, items: &mut [JobSummary]) {
        let Ok(map) = self.active.lock() else {
            return;
        };
        for item in items {
            if let Some(aj) = map.get(&item.id) {
                if let Ok(guard) = aj.latest_tick.lock() {
                    if let Some(tick) = guard.as_ref() {
                        item.state = tick.state;
                        item.downloaded_bytes = tick.downloaded_bytes;
                        if tick.total_bytes.is_some() {
                            item.total_bytes = tick.total_bytes;
                        }
                        item.speed_bps = tick.speed_bps;
                        item.eta_seconds = tick.eta_seconds;
                        item.active_connections = tick.active_connections;
                    }
                }
            }
        }
    }
}

fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
    tokio::spawn(async move {
        while let Some(work) = rx.recv().await {
            let now = now_unix();
            match work {
                BgWork::Checkpoint { job_id, payload } => {
                    let _ = persist_checkpoint(&app.db, job_id, payload, now).await;
                }
                BgWork::StateChange {
                    job_id,
                    state,
                    final_url,
                    total_bytes,
                    mime_type,
                } => {
                    let _ = app
                        .db
                        .call(move |s| {
                            s.conn().execute(
                                "UPDATE jobs
                                 SET state = ?1, final_url = ?2,
                                     total_bytes = COALESCE(?3, total_bytes),
                                     mime_type = COALESCE(?4, mime_type),
                                     updated_at = ?5
                                 WHERE id = ?6",
                                rusqlite::params![
                                    state.as_db_str(),
                                    final_url,
                                    total_bytes.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                                    mime_type,
                                    now,
                                    job_id.to_string(),
                                ],
                            )?;
                            Ok(())
                        })
                        .await;
                }
            }
        }
    });
}

fn spawn_progress_broadcaster(app: Arc<DaemonApp>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(PROGRESS_TICK_MS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = app.shutdown_tx.subscribe();
        let mut disk_cache = DiskSpaceCache::new();
        let mut last_save_dir: Option<String> = None;

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let has_subs = app.subscribers.lock().is_ok_and(|m| !m.is_empty());
                    if !has_subs {
                        continue;
                    }
                    let mut jobs = Vec::new();
                    let mut total_speed = 0u64;
                    let active_count;
                    {
                        let Ok(map) = app.active.lock() else {
                            continue;
                        };
                        active_count = u32::try_from(map.len()).unwrap_or(u32::MAX);
                        for (&id, aj) in map.iter() {
                            if let Ok(g) = aj.latest_tick.lock() {
                                if let Some(t) = g.as_ref() {
                                    total_speed = total_speed.saturating_add(t.speed_bps);
                                    jobs.push(JobProgress {
                                        id,
                                        state: t.state,
                                        downloaded_bytes: t.downloaded_bytes,
                                        total_bytes: t.total_bytes,
                                        speed_bps: t.speed_bps,
                                        eta_seconds: t.eta_seconds,
                                        active_connections: t.active_connections,
                                        segments: t.segments.clone(),
                                    });
                                }
                            }
                        }
                    }

                    let save_dir_string = app.settings.read().await.default_save_dir.clone();
                    // Invalidate the cache instantly when the default save dir changes.
                    if last_save_dir.as_deref() != Some(save_dir_string.as_str()) {
                        disk_cache.invalidate();
                        last_save_dir = Some(save_dir_string.clone());
                    }
                    let save_dir = PathBuf::from(&save_dir_string);
                    let free_disk = disk_cache.get(&save_dir).or_else(|| free_bytes_for_path(&save_dir));
                    let queued_count = app
                        .db
                        .call(|s| {
                            let n: i64 = s.conn().query_row(
                                "SELECT COUNT(*) FROM jobs WHERE state = 'queued'",
                                [],
                                |r| r.get(0),
                            )?;
                            Ok(n.max(0) as u32)
                        })
                        .await
                        .unwrap_or(0);

                    app.broadcast_event(Event::ProgressBatch {
                        total_speed_bps: total_speed,
                        global_speed_limit_bps: app.global_limiter.rate(),
                        active_count,
                        queued_count,
                        free_disk_bytes: free_disk,
                        jobs,
                    });
                }
                _ = shutdown.changed() => break,
            }
        }
    });
}

async fn persist_checkpoint(
    db: &AsyncDb,
    job_id: JobId,
    cp: CheckpointPayload,
    now_unix: i64,
) -> Result<(), StorageError> {
    db.call(move |s| {
        s.commit_checkpoint(
            job_id,
            &CheckpointMeta {
                final_url: &cp.final_url,
                total_bytes: cp.total_bytes,
                supports_ranges: cp.supports_ranges,
                etag: cp.etag.as_deref(),
                etag_is_strong: cp.etag_is_strong,
                last_modified: cp.last_modified.as_deref(),
                mime_type: cp.mime_type.as_deref(),
                segments: &cp.segments,
                now_unix,
            },
        )
    })
    .await
}

fn rusqlite_params_limit(
    limit: Option<u64>,
    now: i64,
    job_id: JobId,
) -> (Option<i64>, i64, String) {
    (limit.map(|v| v as i64), now, job_id.to_string())
}

fn remove_regular_file(path: PathBuf) {
    if let Ok(meta) = std::fs::symlink_metadata(&path) {
        if meta.file_type().is_file() {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn storage_err(e: StorageError) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageError, e.to_string())
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

pub const fn sub_queue_cap() -> usize {
    SUBSCRIBER_QUEUE_CAP
}
