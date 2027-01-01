//! Core daemon coordinator: owns active jobs, queue pump, event fan-out, and IPC dispatcher.

use crate::db::AsyncDb;
use crate::disk_space::DiskSpaceCache;
use crate::memory_trim::trim_idle_memory;
use crate::naming::unique_destination;
use crate::power::SleepInhibitor;
use dlm_core::config::{EngineConfig, JobSpec, ResumeState};
use dlm_core::filename::{file_extension_lower, sanitize_filename};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter, probe_url};
use dlm_ipc::IpcPaths;
use dlm_ipc::auth::constant_time_eq;
use dlm_proto::event::{
    CategorySummary, Event, HostRuleSummary, JobProgress, MediaFormatSummary, MediaProbeResult,
    QueueSummary, ServerMessage,
};
use dlm_proto::request::{
    AddJobRequest, DeleteMode, HeaderEntry, Request, RequestEnvelope, Response, ResponseEnvelope,
};
use dlm_proto::{
    AppSettings, ErrorCode, JobId, JobState, JobSummary, PROTOCOL_VERSION, ProtocolError, QueueId,
};
use dlm_storage::segments_repo::CheckpointMeta;
use dlm_storage::{JobFilter, NewJobRow, StorageError};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{RwLock, mpsc, watch};
use tokio::task::JoinHandle;
use url::Url;

const SUBSCRIBER_QUEUE_CAP: usize = 64;
const PROGRESS_TICK_MS: u64 = 200; // 5 Hz — smooth without burning UI/CPU.
const MAX_MIRRORS: usize = 16;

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
    pub engine_config: RwLock<EngineConfig>,
    /// Hot-swappable client: rebuilt only after proxy validation succeeds.
    pub http_client: RwLock<HttpClient>,
    pub host_policy: HostPolicyRegistry,
    pub global_budget: BufferBudget,
    pub global_limiter: Arc<SpeedLimiter>,
    pub disk_cache: DiskSpaceCache,
    pub sleep_inhibitor: SleepInhibitor,
    active: Mutex<HashMap<JobId, ActiveJob>>,
    /// Incremented on every `pause_all()` so in-flight `spawn_job_task` / `add_media_job`
    /// calls started beforehand abort instead of racing past `pause_all()`.
    pause_epoch: AtomicU64,
    subscribers: Mutex<HashMap<u64, Subscriber>>,
    next_sub_id: AtomicU64,
    bg_tx: mpsc::Sender<BgWork>,
    pub shutdown_tx: watch::Sender<bool>,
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
            force_http1_for_segments: settings.force_http1_for_segments,
            proxy: settings.proxy.clone(),
            ..EngineConfig::default()
        };
        let http_client = HttpClient::new(&engine_config)?;
        let global_budget = BufferBudget::new(engine_config.global_buffer_budget_bytes);
        let global_limiter = SpeedLimiter::new(settings.global_speed_limit_bps);
        let (shutdown_tx, _) = watch::channel(false);
        let (bg_tx, bg_rx) = mpsc::channel::<BgWork>(512);

        let app = Arc::new(Self {
            paths,
            token,
            db,
            settings: RwLock::new(settings),
            engine_config: RwLock::new(engine_config),
            http_client: RwLock::new(http_client),
            host_policy: HostPolicyRegistry::new(),
            global_budget,
            global_limiter,
            disk_cache: DiskSpaceCache::new(Duration::from_secs(5)),
            sleep_inhibitor: SleepInhibitor::spawn(),
            active: Mutex::new(HashMap::new()),
            pause_epoch: AtomicU64::new(0),
            subscribers: Mutex::new(HashMap::new()),
            next_sub_id: AtomicU64::new(1),
            bg_tx,
            shutdown_tx,
        });

        spawn_bg_writer(Arc::clone(&app), bg_rx);
        spawn_progress_broadcaster(Arc::clone(&app));
        spawn_host_cap_persister(Arc::clone(&app));

        if let Ok(rules) = app.db.call(|s| s.list_host_rules()).await {
            for rule in rules {
                app.host_policy
                    .seed_host_cap(&rule.host, rule.max_connections, rule.last_429_at);
            }
        }
        crate::scheduler::spawn_queue_scheduler(Arc::clone(&app));
        Ok(app)
    }

    pub fn register_subscriber(&self, tx: mpsc::Sender<ServerMessage>) -> u64 {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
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
        if !stale.is_empty()
            && let Ok(mut map) = self.subscribers.lock()
        {
            for id in stale {
                map.remove(&id);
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
                let client = self.http_client.read().await.clone();
                let outcome = probe_url(
                    &client,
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
                    .map_err(|e| storage_err(&e))?;
                let mut items: Vec<JobSummary> = rows.into_iter().map(|r| r.summary).collect();
                self.overlay_live_metrics(&mut items);
                Ok(Response::Jobs { items, total })
            }
            Request::GetJob { job_id } => {
                let row = self
                    .db
                    .call(move |s| s.get_job(job_id))
                    .await
                    .map_err(|e| storage_err(&e))?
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
            Request::ResumeAll => {
                self.resume_all().await?;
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
                    .map_err(|e| storage_err(&e))?;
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
                    .map_err(|e| storage_err(&e))?;
                let count = removed.len() as u64;
                if mode == DeleteMode::WithFiles {
                    for job in &removed {
                        remove_regular_file(
                            &Path::new(&job.summary.save_dir).join(&job.summary.filename),
                        );
                        remove_regular_file(Path::new(&job.part_path));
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
                let mut save_copy = self.settings.read().await.clone();
                save_copy.global_speed_limit_bps = clean;
                let save_db = save_copy.clone();
                let now = now_unix();
                self.db
                    .call(move |s| s.save_settings(&save_db, now))
                    .await
                    .map_err(|e| storage_err(&e))?;
                self.global_limiter.set_rate(clean);
                *self.settings.write().await = save_copy;
                Ok(Response::Ok)
            }
            Request::SetJobSpeedLimit {
                job_id,
                bytes_per_sec,
            } => {
                let clean = bytes_per_sec.filter(|&v| v > 0);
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
                    .map_err(|e| storage_err(&e))?;
                if let Ok(map) = self.active.lock()
                    && let Some(aj) = map.get(&job_id)
                {
                    aj.limiter.set_rate(clean);
                }
                Ok(Response::Ok)
            }
            Request::StartQueue { queue_id } => {
                self.db
                    .call(move |s| s.set_queue_running(&queue_id, true))
                    .await
                    .map_err(|e| storage_err(&e))?;
                self.pump_scheduler().await;
                Ok(Response::Ok)
            }
            Request::StopQueue { queue_id } => {
                self.db
                    .call(move |s| s.set_queue_running(&queue_id, false))
                    .await
                    .map_err(|e| storage_err(&e))?;
                Ok(Response::Ok)
            }
            Request::GetSettings => Ok(Response::Settings {
                settings: self.settings.read().await.clone(),
            }),
            Request::UpdateSettings { mut settings } => {
                settings.sanitize();

                // Build and validate everything into staging copies FIRST so a bad proxy
                // or DB error leaves live state completely untouched (atomic commit).
                let mut next_ec = self.engine_config.read().await.clone();
                next_ec.force_http1_for_segments = settings.force_http1_for_segments;
                next_ec.default_user_agent = settings.user_agent.clone();
                let client_changed = {
                    let cur = self.settings.read().await;
                    cur.proxy != settings.proxy || cur.user_agent != settings.user_agent
                };
                next_ec.proxy = settings.proxy.clone();

                let new_client = if client_changed {
                    Some(HttpClient::new(&next_ec).map_err(|e| {
                        ProtocolError::new(
                            ErrorCode::InvalidRequest,
                            format!("invalid proxy or HTTP settings: {e}"),
                        )
                    })?)
                } else {
                    None
                };

                let save_copy = settings.clone();
                let now = now_unix();
                self.db
                    .call(move |s| s.save_settings(&save_copy, now))
                    .await
                    .map_err(|e| storage_err(&e))?;

                if let Some(client) = new_client {
                    *self.http_client.write().await = client;
                }
                *self.engine_config.write().await = next_ec;
                self.global_limiter
                    .set_rate(settings.global_speed_limit_bps);
                *self.settings.write().await = settings;

                self.pump_scheduler().await;
                Ok(Response::Ok)
            }
            Request::ListQueues => {
                let rows = self
                    .db
                    .call(|s| s.list_queues())
                    .await
                    .map_err(|e| storage_err(&e))?;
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
                for t in [&start_time, &stop_time] {
                    if let Some(val) = t
                        && crate::scheduler::parse_hhmm(val).is_none()
                    {
                        return Err(ProtocolError::new(
                            ErrorCode::InvalidRequest,
                            format!("invalid HH:MM time `{val}`"),
                        ));
                    }
                }
                let mc = max_concurrent.clamp(1, 32);
                self.db
                    .call(move |s| {
                        s.update_queue(
                            &queue_id,
                            name.as_deref(),
                            mc,
                            start_time.as_deref(),
                            stop_time.as_deref(),
                            post_action,
                        )
                    })
                    .await
                    .map_err(|e| storage_err(&e))?;
                Ok(Response::Ok)
            }
            Request::ListCategories => {
                let rows = self
                    .db
                    .call(|s| s.list_categories())
                    .await
                    .map_err(|e| storage_err(&e))?;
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
                    .map_err(|e| storage_err(&e))?;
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
                let removed = self
                    .db
                    .call(move |s| s.delete_host_rule(&host))
                    .await
                    .map_err(|e| storage_err(&e))?;
                Ok(Response::Affected {
                    count: u64::from(removed),
                })
            }
            Request::AddBatchJobs {
                url_pattern,
                save_dir,
                queue_id,
                max_connections,
                start_immediately,
            } => {
                let urls = crate::batch::expand_batch_pattern(&url_pattern)
                    .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, e))?;
                let mut ids = Vec::with_capacity(urls.len());
                for u in urls {
                    let add = AddJobRequest {
                        url: u,
                        filename: None,
                        save_dir: save_dir.clone(),
                        category_id: None,
                        queue_id: queue_id.clone(),
                        referer: None,
                        user_agent: None,
                        headers: Vec::new(),
                        tab_url: None,
                        description: None,
                        max_connections,
                        speed_limit_bps: None,
                        checksum: None,
                        mirrors: Vec::new(),
                        start_immediately,
                    };
                    let job = self.add_job(add).await?;
                    ids.push(job.id);
                }
                Ok(Response::JobsCreated {
                    count: ids.len() as u64,
                    ids,
                })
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
                .map_err(|e| e.to_protocol_error())?;
                let result = MediaProbeResult {
                    title: info.title,
                    duration_secs: info.duration_secs.map(|d| d.max(0.0) as u64),
                    formats: info
                        .formats
                        .into_iter()
                        .map(|f| MediaFormatSummary {
                            format_id: f.format_id,
                            ext: f.ext,
                            height: f.height,
                            filesize: f.filesize,
                            vcodec: f.vcodec,
                            acodec: f.acodec,
                        })
                        .collect(),
                };
                Ok(Response::MediaProbe(result))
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
                HttpClient::validate_url(&url).map_err(|e| e.to_protocol_error())?;
                dlm_protocols::ytdlp::validate_format_selector(&format_selector)
                    .map_err(|e| e.to_protocol_error())?;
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
                    .map_err(|e| storage_err(&e))?,
                None => None,
            },
        };

        let save_dir_str = req
            .save_dir
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(settings.default_save_dir);
        let save_dir = PathBuf::from(&save_dir_str);
        tokio::fs::create_dir_all(&save_dir)
            .await
            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;

        let existing_names = load_reserved_filenames(&self.db, &save_dir_str).await?;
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
            mirrors: validate_mirrors(req.mirrors)?,
            now_unix: now,
        };

        self.db
            .call(move |s| s.insert_job(&row))
            .await
            .map_err(|e| storage_err(&e))?;

        let stored = self
            .db
            .call(move |s| s.get_job(id))
            .await
            .map_err(|e| storage_err(&e))?
            .ok_or_else(|| ProtocolError::new(ErrorCode::Internal, "inserted job missing"))?;

        self.broadcast_event(Event::JobAdded {
            job: stored.summary.clone(),
        });

        if req.start_immediately {
            self.pump_scheduler().await;
        }
        Ok(stored.summary)
    }

    /// Registers a browser-media job (`yt-dlp` / HLS / DASH) that runs outside the
    /// segmented queue pump, honoring disk reserve, `pause_epoch`, and sleep inhibition.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    async fn add_media_job(
        self: &Arc<Self>,
        url: String,
        format_selector: String,
        filename: Option<String>,
        save_dir: Option<String>,
        referer: Option<String>,
        user_agent: Option<String>,
        headers: Vec<HeaderEntry>,
    ) -> Result<JobSummary, ProtocolError> {
        let parsed = HttpClient::validate_url(&url).map_err(|e| e.to_protocol_error())?;
        let epoch_at_entry = self.pause_epoch.load(Ordering::Acquire);
        let settings = self.settings.read().await.clone();

        let user_supplied_name = filename.as_deref().is_some_and(|s| !s.trim().is_empty());
        let raw_name = filename
            .filter(|s| !s.trim().is_empty())
            .or_else(|| dlm_core::filename::filename_from_url(&parsed))
            .unwrap_or_else(|| "media".to_owned());
        let safe_name = sanitize_filename(&raw_name);

        let save_dir_str = save_dir
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| settings.default_save_dir.clone());
        let save_dir_path = PathBuf::from(&save_dir_str);
        tokio::fs::create_dir_all(&save_dir_path)
            .await
            .map_err(|e| ProtocolError::new(ErrorCode::DiskIo, e.to_string()))?;

        if let Some(avail) = self.disk_cache.remaining_bytes(&save_dir_path)
            && avail < settings.min_free_disk_bytes
        {
            return Err(ProtocolError::new(
                ErrorCode::InsufficientDiskSpace,
                format!(
                    "free disk {avail} bytes is below reserve {} bytes",
                    settings.min_free_disk_bytes
                ),
            ));
        }

        let existing_names = load_reserved_filenames(&self.db, &save_dir_str).await?;
        let (fname, final_path, part_path) =
            unique_destination(&save_dir_path, &safe_name, &existing_names);

        let id = JobId::new();
        let now = now_unix();
        // Security: always pass the sanitized, collision-free basename to `yt-dlp -o`,
        // NEVER the raw caller-supplied `filename` (prevents `../../` escape).
        let fixed_name = user_supplied_name.then(|| fname.clone());

        let row = NewJobRow {
            id,
            url: url.clone(),
            filename: fname,
            save_dir: save_dir_str,
            part_path: part_path.to_string_lossy().into_owned(),
            category_id: None,
            queue_id: None,
            state: JobState::Downloading,
            max_connections: 1,
            speed_limit_bps: None,
            referer: referer.clone(),
            user_agent: user_agent.clone(),
            headers: headers.clone(),
            tab_url: None,
            description: None,
            checksum_algo: None,
            expected_checksum: None,
            mirrors: Vec::new(),
            now_unix: now,
        };

        self.db
            .call(move |s| s.insert_job(&row))
            .await
            .map_err(|e| storage_err(&e))?;

        let stored = self
            .db
            .call(move |s| s.get_job(id))
            .await
            .map_err(|e| storage_err(&e))?
            .ok_or_else(|| ProtocolError::new(ErrorCode::Internal, "inserted job missing"))?;

        // Check if `pause_all()` or shutdown fired while creating the job row.
        if *self.shutdown_tx.borrow() || self.pause_epoch.load(Ordering::Acquire) != epoch_at_entry
        {
            let _ = self
                .db
                .call(move |s| s.update_job_state(id, JobState::Paused, None, None, false, now))
                .await;
            let mut summary = stored.summary;
            summary.state = JobState::Paused;
            self.broadcast_event(Event::JobAdded {
                job: summary.clone(),
            });
            return Ok(summary);
        }

        self.broadcast_event(Event::JobAdded {
            job: stored.summary.clone(),
        });

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let limiter = SpeedLimiter::new(None);
        let latest_tick = Arc::new(Mutex::new(None));

        let app = Arc::clone(self);
        let client = self.http_client.read().await.clone();
        let tick = Arc::clone(&latest_tick);
        let out_dir = save_dir_path;
        let part = part_path;
        let final_p = final_path;

        let aborted = {
            let Ok(mut map) = self.active.lock() else {
                return Err(ProtocolError::new(
                    ErrorCode::Internal,
                    "active job map mutex poisoned",
                ));
            };
            if *self.shutdown_tx.borrow()
                || self.pause_epoch.load(Ordering::Acquire) != epoch_at_entry
            {
                true
            } else {
                let was_empty = map.is_empty();
                let join = tokio::spawn(async move {
                    let outcome = run_media_download(
                        &app,
                        &client,
                        &url,
                        &format_selector,
                        fixed_name.as_deref(),
                        &out_dir,
                        &part,
                        &final_p,
                        referer.as_deref(),
                        user_agent.as_deref(),
                        &headers,
                        &mut cancel_rx,
                        &tick,
                    )
                    .await;
                    app.finish_media_job(id, outcome).await;
                });
                map.insert(
                    id,
                    ActiveJob {
                        cancel_tx,
                        limiter,
                        latest_tick,
                        join,
                    },
                );
                // Sleep inhibition strictly serializes with the active map.
                if was_empty {
                    self.sleep_inhibitor.acquire();
                }
                false
            }
        };
        if aborted {
            let _ = self
                .db
                .call(move |s| s.update_job_state(id, JobState::Paused, None, None, false, now))
                .await;
            let mut summary = stored.summary;
            summary.state = JobState::Paused;
            self.broadcast_event(Event::JobUpdated {
                job: summary.clone(),
            });
            return Ok(summary);
        }
        Ok(stored.summary)
    }

    #[allow(clippy::too_many_lines)]
    async fn finish_media_job(
        self: &Arc<Self>,
        job_id: JobId,
        outcome: Result<u64, dlm_protocols::ProtocolAdapterError>,
    ) {
        let last_tick_bytes = match self.active.lock() {
            Ok(mut map) => {
                let bytes = map
                    .remove(&job_id)
                    .and_then(|aj| {
                        aj.latest_tick
                            .lock()
                            .ok()
                            .and_then(|g| g.as_ref().map(|t| t.downloaded_bytes))
                    })
                    .unwrap_or(0);
                // Sleep inhibition serializes with the active map: release while
                // still holding the lock so a concurrent `acquire()` can never
                // race past a later `map.is_empty()` re-check and leak inhibition.
                if map.is_empty() {
                    self.sleep_inhibitor.release();
                }
                bytes
            }
            Err(_) => 0,
        };

        let now = now_unix();
        let keep_secrets = self.settings.read().await.keep_secrets_after_completion;
        let stored = self
            .db
            .call(move |s| s.get_job(job_id))
            .await
            .ok()
            .flatten();

        match outcome {
            Ok(bytes) => {
                // `yt-dlp` returns 0 when exact output size is unavailable; keep last reported bytes.
                let recorded_bytes = if bytes > 0 { bytes } else { last_tick_bytes };
                let final_url = stored
                    .as_ref()
                    .and_then(|row| {
                        row.summary
                            .final_url
                            .clone()
                            .or_else(|| Some(row.summary.url.clone()))
                    })
                    .unwrap_or_default();
                let _ = self
                    .db
                    .call(move |s| {
                        s.mark_job_completed(
                            job_id,
                            &final_url,
                            recorded_bytes,
                            None,
                            !keep_secrets,
                            now,
                        )
                    })
                    .await;
            }
            Err(err) => {
                let is_auth = matches!(
                    &err,
                    dlm_protocols::ProtocolAdapterError::Core(
                        dlm_core::CoreError::NeedsBrowserAuth { .. }
                    )
                );
                if matches!(err, dlm_protocols::ProtocolAdapterError::Cancelled) {
                    let _ = self
                        .db
                        .call(move |s| {
                            s.update_job_state(job_id, JobState::Paused, None, None, false, now)
                        })
                        .await;
                } else if is_auth {
                    let url = stored
                        .as_ref()
                        .map(|row| row.summary.url.clone())
                        .unwrap_or_default();
                    let (http_status, reason) = match &err {
                        dlm_protocols::ProtocolAdapterError::Core(
                            dlm_core::CoreError::NeedsBrowserAuth { status, reason },
                        ) => (*status, reason.clone()),
                        _ => (None, String::new()),
                    };
                    let reason_for_db = reason.clone();
                    let _ = self
                        .db
                        .call(move |s| {
                            s.update_job_state(
                                job_id,
                                JobState::NeedsBrowserAuth,
                                Some(ErrorCode::NeedsBrowserAuth),
                                Some(&reason_for_db),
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
                } else {
                    let pe = err.to_protocol_error();
                    let code = pe.code;
                    let detail = pe.message;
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

        if self.active.lock().is_ok_and(|m| m.is_empty()) {
            trim_idle_memory();
        }
    }

    async fn pause_job(self: &Arc<Self>, job_id: JobId) -> Result<(), ProtocolError> {
        let cancel_and_join = self.active.lock().ok().and_then(|mut map| {
            let join = map.remove(&job_id).map(|aj| {
                let _ = aj.cancel_tx.send(true);
                aj.join
            });
            // Sleep inhibition serializes with the active map.
            if map.is_empty() {
                self.sleep_inhibitor.release();
            }
            join
        });
        if let Some(join) = cancel_and_join {
            let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
        } else {
            let now = now_unix();
            self.db
                .call(move |s| s.update_job_state(job_id, JobState::Paused, None, None, false, now))
                .await
                .map_err(|e| storage_err(&e))?;
        }
        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;
        Ok(())
    }

    pub async fn pause_all(self: &Arc<Self>) -> Result<(), ProtocolError> {
        // Bump epoch FIRST so any in-flight `spawn_job_task` / `add_media_job` sees it and aborts.
        self.pause_epoch.fetch_add(1, Ordering::Release);

        let now = now_unix();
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
                let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = m
                    .drain()
                    .map(|(id, aj)| (id, aj.cancel_tx, aj.join))
                    .collect();
                // The drained map is empty by construction: release under the lock
                // so inhibition state serializes with the active map.
                self.sleep_inhibitor.release();
                handles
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

    /// Pauses every job of one queue concurrently and calls `pump_scheduler()` once afterward.
    pub async fn pause_queue_jobs(self: &Arc<Self>, queue_id: &str) {
        let now = now_unix();
        let qid_owned2 = queue_id.to_owned();
        let paused_rows = self
            .db
            .call(move |s| s.pause_queued_jobs_for_queue(&qid_owned2, now))
            .await
            .unwrap_or(0);
        if paused_rows > 0 {
            tracing::debug!(queue = %queue_id, paused_rows, "scheduled window exit paused queued jobs");
        }

        let qid_owned = queue_id.to_owned();
        let inflight: HashSet<String> = self
            .db
            .call(move |s| s.inflight_job_ids_for_queue(&qid_owned))
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();

        let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = self
            .active
            .lock()
            .map(|mut map| {
                let ids: Vec<JobId> = map
                    .keys()
                    .filter(|id| inflight.contains(&id.to_string()))
                    .copied()
                    .collect();
                let handles: Vec<(JobId, watch::Sender<bool>, JoinHandle<()>)> = ids
                    .into_iter()
                    .filter_map(|id| map.remove(&id).map(|aj| (id, aj.cancel_tx, aj.join)))
                    .collect();
                // Sleep inhibition serializes with the active map.
                if map.is_empty() {
                    self.sleep_inhibitor.release();
                }
                handles
            })
            .unwrap_or_default();

        for (_, tx, _) in &handles {
            let _ = tx.send(true);
        }
        for (id, _, join) in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), join).await;
            self.emit_job_updated(id).await;
        }

        if self.active.lock().is_ok_and(|m| m.is_empty()) {
            trim_idle_memory();
        }
        self.pump_scheduler().await;
    }

    async fn resume_job(self: &Arc<Self>, job_id: JobId) -> Result<(), ProtocolError> {
        let existing = self
            .db
            .call(move |s| s.get_job(job_id))
            .await
            .map_err(|e| storage_err(&e))?
            .ok_or_else(|| ProtocolError::new(ErrorCode::NotFound, "job not found"))?;
        if !existing.summary.state.can_resume() {
            return Ok(());
        }
        let now = now_unix();
        self.db
            .call(move |s| s.update_job_state(job_id, JobState::Queued, None, None, false, now))
            .await
            .map_err(|e| storage_err(&e))?;
        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;
        Ok(())
    }

    /// Resumes only `paused` jobs (never blindly retries `failed`, `needs_browser_auth`, or `cancelled`).
    pub async fn resume_all(self: &Arc<Self>) -> Result<(), ProtocolError> {
        let now = now_unix();
        let ids: Vec<JobId> = self
            .db
            .call(move |s| {
                let mut stmt = s
                    .conn()
                    .prepare("SELECT id FROM jobs WHERE state = 'paused'")?;
                let found = stmt
                    .query_map([], |r| r.get::<_, String>(0))?
                    .filter_map(Result::ok)
                    .filter_map(|raw| JobId::parse(&raw).ok())
                    .collect::<Vec<_>>();
                s.conn().execute(
                    "UPDATE jobs SET state = 'queued', updated_at = ?1 WHERE state = 'paused'",
                    [now],
                )?;
                Ok(found)
            })
            .await
            .map_err(|e| storage_err(&e))?;

        for id in ids {
            self.emit_job_updated(id).await;
        }
        self.pump_scheduler().await;
        Ok(())
    }

    async fn delete_job(
        self: &Arc<Self>,
        job_id: JobId,
        mode: DeleteMode,
    ) -> Result<(), ProtocolError> {
        let removed_active = self.active.lock().ok().and_then(|mut m| {
            let aj = m.remove(&job_id);
            // Sleep inhibition serializes with the active map: never linger after
            // deleting the sole running job.
            if m.is_empty() {
                self.sleep_inhibitor.release();
            }
            aj
        });
        if let Some(aj) = removed_active {
            let _ = aj.cancel_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(5), aj.join).await;
        }
        let removed = self
            .db
            .call(move |s| s.delete_job(job_id))
            .await
            .map_err(|e| storage_err(&e))?;
        if let Some(job) = removed {
            if mode == DeleteMode::WithFiles {
                remove_regular_file(&Path::new(&job.summary.save_dir).join(&job.summary.filename));
                remove_regular_file(Path::new(&job.part_path));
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
        let epoch = self.pause_epoch.load(Ordering::Acquire);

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
            self.spawn_job(stored, epoch);
        }
    }

    fn spawn_job(self: &Arc<Self>, stored: dlm_storage::StoredJob, expected_epoch: u64) {
        // Detached task prevents an opaque-future async recursion cycle:
        // pump -> spawn_job -> (job task) -> finish_job -> pump.
        let app = Arc::clone(self);
        tokio::spawn(async move {
            Self::spawn_job_task(&app, stored, expected_epoch).await;
        });
    }

    async fn spawn_job_task(self: &Arc<Self>, stored: dlm_storage::StoredJob, expected_epoch: u64) {
        let job_id = stored.summary.id;
        if *self.shutdown_tx.borrow() || self.pause_epoch.load(Ordering::Acquire) != expected_epoch
        {
            return;
        }
        if self.active.lock().map_or(true, |m| m.contains_key(&job_id)) {
            return;
        }

        let save_dir = PathBuf::from(&stored.summary.save_dir);
        let min_free = self.settings.read().await.min_free_disk_bytes;
        if let Some(avail) = self.disk_cache.remaining_bytes(&save_dir)
            && avail < min_free
        {
            let now = now_unix();
            let msg = format!("free disk {avail} bytes is below reserve {min_free} bytes");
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

        let segs = self
            .db
            .call(move |s| s.load_segments(job_id))
            .await
            .unwrap_or_default();

        // Re-check epoch and active map right before committing into `self.active`.
        let config = self.engine_config.read().await.clone();
        let client = self.http_client.read().await.clone();
        let spec = job_spec_from_stored(&stored, segs, config.force_http1_for_segments);

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let job_limiter = SpeedLimiter::new(spec.speed_limit_bps);
        let latest_tick = Arc::new(Mutex::new(None));
        let callbacks = Arc::new(DaemonCallbacks {
            job_id,
            latest_tick: Arc::clone(&latest_tick),
            bg_tx: self.bg_tx.clone(),
        });

        {
            let Ok(mut map) = self.active.lock() else {
                return;
            };
            if *self.shutdown_tx.borrow()
                || self.pause_epoch.load(Ordering::Acquire) != expected_epoch
                || map.contains_key(&job_id)
            {
                return;
            }
            let empty = map.is_empty();
            let app = Arc::clone(self);
            let policy = self.host_policy.clone();
            let g_budget = self.global_budget.clone();
            let g_limiter = Arc::clone(&self.global_limiter);
            let j_limiter = Arc::clone(&job_limiter);
            let join = tokio::spawn(async move {
                let outcome = run_job(
                    config, client, policy, g_budget, g_limiter, j_limiter, spec, cancel_rx,
                    callbacks,
                )
                .await;
                app.finish_job(job_id, outcome).await;
            });
            map.insert(
                job_id,
                ActiveJob {
                    cancel_tx,
                    limiter: job_limiter,
                    latest_tick,
                    join,
                },
            );
            // Sleep inhibition strictly serializes with the active map: acquire
            // while still holding the lock so a concurrently finishing job can
            // never call `release()` before this `acquire()`.
            if empty {
                self.sleep_inhibitor.acquire();
            }
        }
    }

    async fn finish_job(self: &Arc<Self>, job_id: JobId, outcome: JobOutcome) {
        if let Ok(mut map) = self.active.lock() {
            map.remove(&job_id);
            // Sleep inhibition serializes with the active map: releasing while
            // holding the lock prevents a concurrent `acquire()` from racing past
            // a later `map.is_empty()` re-check.
            if map.is_empty() {
                self.sleep_inhibitor.release();
            }
        }
        let now = now_unix();
        let keep_secrets = self.settings.read().await.keep_secrets_after_completion;

        self.persist_job_outcome(job_id, outcome, now, keep_secrets)
            .await;

        self.emit_job_updated(job_id).await;
        self.pump_scheduler().await;

        if self.active.lock().is_ok_and(|m| m.is_empty()) {
            trim_idle_memory();
        }
    }

    async fn persist_job_outcome(
        &self,
        job_id: JobId,
        outcome: JobOutcome,
        now: i64,
        keep_secrets: bool,
    ) {
        match outcome {
            JobOutcome::Completed {
                final_url,
                total_bytes,
                actual_checksum,
                segments,
            } => {
                let supports_ranges =
                    !segments.is_empty() && segments.iter().all(|s| s.end_byte.is_some());
                let _ = self
                    .db
                    .call(move |s| {
                        s.commit_checkpoint(
                            job_id,
                            &CheckpointMeta {
                                final_url: &final_url,
                                total_bytes: Some(total_bytes),
                                supports_ranges,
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
            if let Some(aj) = map.get(&item.id)
                && let Ok(guard) = aj.latest_tick.lock()
                && let Some(tick) = guard.as_ref()
            {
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

/// Runs one browser-media job: `yt-dlp` when installed, otherwise direct
/// HLS (`.m3u8`) / DASH (`.mpd`) segment streaming into a `.dlmpart` file.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn run_media_download(
    app: &Arc<DaemonApp>,
    client: &HttpClient,
    url: &str,
    format_selector: &str,
    fixed_filename: Option<&str>,
    output_dir: &Path,
    part_path: &Path,
    final_path: &Path,
    referer: Option<&str>,
    user_agent: Option<&str>,
    headers: &[HeaderEntry],
    cancel: &mut watch::Receiver<bool>,
    tick: &Arc<Mutex<Option<ProgressTick>>>,
) -> Result<u64, dlm_protocols::ProtocolAdapterError> {
    use dlm_protocols::ProtocolAdapterError;

    if dlm_protocols::find_tool("yt-dlp").is_some() {
        // Endpoint URL contains no embedded credentials (never leaked via argv/`ps`).
        let proxy_url = app
            .engine_config
            .read()
            .await
            .proxy
            .endpoint_url()
            .ok()
            .flatten();
        let args = dlm_protocols::ytdlp::YtdlpDownloadArgs {
            url: url.to_owned(),
            format_selector: format_selector.to_owned(),
            output_dir: output_dir.to_path_buf(),
            fixed_filename: fixed_filename.map(ToOwned::to_owned),
            referer: referer.map(ToOwned::to_owned),
            user_agent: user_agent.map(ToOwned::to_owned),
            netscape_cookies: None,
            proxy_url,
        };
        let tick_ref = Arc::clone(tick);
        dlm_protocols::ytdlp::download_media(&args, cancel, move |p| {
            let t = ProgressTick {
                state: JobState::Downloading,
                downloaded_bytes: p.downloaded_bytes.unwrap_or(0),
                total_bytes: p.total_bytes,
                speed_bps: p.speed_bps.unwrap_or(0),
                eta_seconds: p.eta_seconds,
                active_connections: 1,
                segments: Vec::new(),
            };
            if let Ok(mut guard) = tick_ref.lock() {
                *guard = Some(t);
            }
        })
        .await?;
        return Ok(0);
    }

    let url_path = url.split(['?', '#']).next().unwrap_or(url);
    let is_hls = Path::new(url_path)
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("m3u8"));
    let is_dash = Path::new(url_path)
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("mpd"));
    if !is_hls && !is_dash {
        return Err(ProtocolAdapterError::ToolNotFound("yt-dlp".to_owned()));
    }

    let read_timeout = app.engine_config.read().await.read_stall_timeout;
    let base = Url::parse(url).map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
    let base_headers = client.build_headers(referer, user_agent, headers);
    let manifest = fetch_capped_text(client, &base, &base_headers, read_timeout, cancel).await?;

    let media = if is_hls {
        match dlm_protocols::parse_hls_playlist(&manifest, &base)? {
            dlm_protocols::HlsPlaylist::Media(m) => m,
            dlm_protocols::HlsPlaylist::Master { variants, .. } => {
                let best = variants.first().ok_or_else(|| {
                    ProtocolAdapterError::MalformedManifest(
                        "master playlist has no variants".to_owned(),
                    )
                })?;
                let vurl = Url::parse(&best.url)
                    .map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
                let body =
                    fetch_capped_text(client, &vurl, &base_headers, read_timeout, cancel).await?;
                match dlm_protocols::parse_hls_playlist(&body, &vurl)? {
                    dlm_protocols::HlsPlaylist::Media(m) => m,
                    dlm_protocols::HlsPlaylist::Master { .. } => {
                        return Err(ProtocolAdapterError::MalformedManifest(
                            "nested master playlists are not supported".to_owned(),
                        ));
                    }
                }
            }
        }
    } else {
        let mpd = dlm_protocols::parse_mpd(&manifest, &base)?;
        let best = mpd
            .representations
            .iter()
            .max_by_key(|r| r.bandwidth)
            .ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("MPD has no representations".to_owned())
            })?;
        dlm_protocols::HlsMediaPlaylist {
            target_duration_secs: 0.0,
            is_vod: true,
            encryption_method: None,
            media_sequence: 0,
            init_map: best.init_url.clone(),
            segments: best.segments.clone(),
        }
    };

    if let Some(method) = &media.encryption_method
        && method != "AES-128"
    {
        return Err(ProtocolAdapterError::UnsupportedEncryption(method.clone()));
    }

    let concurrency = {
        let settings = app.settings.read().await;
        usize::from(settings.default_connections_per_job.clamp(1, 16))
    };
    let active_conns = u8::try_from(concurrency).unwrap_or(1);

    let plan = dlm_protocols::SegmentDownloadPlan {
        init_segment: media.init_map,
        segments: media.segments,
        referer: referer.map(ToOwned::to_owned),
        user_agent: user_agent.map(ToOwned::to_owned),
        headers: headers.to_vec(),
    };
    let tick_ref = Arc::clone(tick);
    let mut on_progress = move |p: dlm_protocols::StreamProgress| {
        let t = ProgressTick {
            state: JobState::Downloading,
            downloaded_bytes: p.downloaded_bytes,
            total_bytes: None,
            speed_bps: p.speed_bps,
            eta_seconds: None,
            active_connections: active_conns,
            segments: Vec::new(),
        };
        if let Ok(mut guard) = tick_ref.lock() {
            *guard = Some(t);
        }
    };
    dlm_protocols::download_segments_parallel(
        client,
        &app.global_limiter,
        &app.host_policy,
        &plan,
        part_path,
        final_path,
        concurrency,
        cancel,
        &mut on_progress,
    )
    .await
}

/// Fetches a manifest body with a hard byte cap, read-stall timeout, and cancel support.
async fn fetch_capped_text(
    client: &HttpClient,
    url: &Url,
    headers: &reqwest::header::HeaderMap,
    read_timeout: Duration,
    cancel: &mut watch::Receiver<bool>,
) -> Result<String, dlm_protocols::ProtocolAdapterError> {
    use dlm_protocols::ProtocolAdapterError;

    // E0716: the inline `&HeaderMap::new()` temporary would be freed before the
    // select-polled future is done using it; bind it so it outlives the select!.
    let empty_extra_headers = reqwest::header::HeaderMap::new();
    let redirected = tokio::select! {
        res = tokio::time::timeout(
            read_timeout,
            client.send_following_redirects(
                reqwest::Method::GET,
                url.clone(),
                headers,
                &empty_extra_headers,
            ),
        ) => res.map_err(|_| ProtocolAdapterError::Core(dlm_core::CoreError::Timeout))??,
        _ = cancel.changed() => return Err(ProtocolAdapterError::Cancelled),
    };
    let mut resp = redirected.response;
    let status = resp.status();
    if matches!(status.as_u16(), 401 | 403 | 407) {
        return Err(ProtocolAdapterError::Core(
            dlm_core::CoreError::NeedsBrowserAuth {
                status: Some(status.as_u16()),
                reason: format!("manifest returned HTTP {}", status.as_u16()),
            },
        ));
    }
    if !status.is_success() {
        return Err(ProtocolAdapterError::Core(dlm_core::CoreError::HttpStatus(
            status.as_u16(),
        )));
    }

    let mut out = Vec::new();
    loop {
        let next = tokio::select! {
            res = tokio::time::timeout(read_timeout, resp.chunk()) => {
                res.map_err(|_| ProtocolAdapterError::Core(dlm_core::CoreError::Timeout))?
                    .map_err(|e| dlm_core::http_client::map_reqwest_err(&e))?
            }
            _ = cancel.changed() => return Err(ProtocolAdapterError::Cancelled),
        };
        let Some(chunk) = next else {
            break;
        };
        if out.len().saturating_add(chunk.len()) > dlm_protocols::limits::MAX_MANIFEST_BYTES {
            return Err(ProtocolAdapterError::ManifestTooLarge(
                dlm_protocols::limits::MAX_MANIFEST_BYTES,
            ));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

async fn load_reserved_filenames(
    db: &AsyncDb,
    save_dir: &str,
) -> Result<HashSet<String>, ProtocolError> {
    let dir_owned = save_dir.to_owned();
    db.call(move |s| {
        let mut stmt = s
            .conn()
            .prepare("SELECT LOWER(filename) FROM jobs WHERE LOWER(save_dir) = LOWER(?1)")?;
        let names = stmt
            .query_map([dir_owned], |r| r.get::<_, String>(0))?
            .collect::<Result<HashSet<_>, _>>()?;
        Ok(names)
    })
    .await
    .map_err(|e| storage_err(&e))
}

fn spawn_bg_writer(app: Arc<DaemonApp>, mut rx: mpsc::Receiver<BgWork>) {
    tokio::spawn(async move {
        while let Some(work) = rx.recv().await {
            let now = now_unix();
            match work {
                BgWork::Checkpoint { job_id, payload } => {
                    // Only commit periodic checkpoints while the row is still in an active phase;
                    // `persist_job_outcome` already writes the authoritative final checkpoint.
                    let is_active = app
                        .db
                        .call(move |s| {
                            let st: Option<String> = s
                                .conn()
                                .query_row(
                                    "SELECT state FROM jobs WHERE id = ?1",
                                    [job_id.to_string()],
                                    |r| r.get(0),
                                )
                                .ok();
                            Ok(matches!(
                                st.as_deref(),
                                Some("probing" | "downloading" | "verifying")
                            ))
                        })
                        .await
                        .unwrap_or(false);
                    if is_active {
                        let _ = persist_checkpoint(&app.db, job_id, payload, now).await;
                    }
                }
                BgWork::StateChange {
                    job_id,
                    state,
                    final_url,
                    total_bytes,
                    mime_type,
                } => {
                    // Only advance active-phase rows so delayed `on_state(Downloading)`
                    // never resurrects a paused, failed, completed, or auth-blocked job.
                    let _ = app
                        .db
                        .call(move |s| {
                            s.conn().execute(
                                "UPDATE jobs
                                 SET state = ?1, final_url = ?2,
                                     total_bytes = COALESCE(?3, total_bytes),
                                     mime_type = COALESCE(?4, mime_type),
                                     updated_at = ?5
                                 WHERE id = ?6
                                   AND state IN ('queued','probing','downloading','verifying')",
                                (
                                    state.as_db_str().to_owned(),
                                    final_url,
                                    total_bytes.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
                                    mime_type,
                                    now,
                                    job_id.to_string(),
                                ),
                            )?;
                            Ok(())
                        })
                        .await;
                }
            }
        }
    });
}

fn spawn_host_cap_persister(app: Arc<DaemonApp>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = app.shutdown_tx.subscribe();
        let mut seen: HashMap<String, u8> = HashMap::new();

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let active = app.host_policy.snapshot_active_caps();
                    let active_hosts: HashSet<String> =
                        active.iter().map(|(h, _)| h.clone()).collect();
                    seen.retain(|h, _| active_hosts.contains(h));

                    let now = now_unix();
                    for (host, cap) in active {
                        if seen.get(&host) == Some(&cap) {
                            continue;
                        }
                        let host_key = host.clone();
                        let host_for_err = host.clone();
                        let res = app
                            .db
                            .call(move |s| s.upsert_host_cap(&host, cap, Some(now)))
                            .await;
                        match res {
                            Ok(()) => {
                                seen.insert(host_key, cap);
                            }
                            Err(e) => {
                                tracing::debug!("host cap persist failed for {host_for_err}: {e}");
                            }
                        }
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    });
}

fn spawn_progress_broadcaster(app: Arc<DaemonApp>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(PROGRESS_TICK_MS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = app.shutdown_tx.subscribe();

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
                            if let Ok(g) = aj.latest_tick.lock()
                                && let Some(t) = g.as_ref()
                            {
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

                    let save_dir = PathBuf::from(app.settings.read().await.default_save_dir.clone());
                    let free_disk = app.disk_cache.remaining_bytes(&save_dir);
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
    (
        limit.map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
        now,
        job_id.to_string(),
    )
}

fn job_spec_from_stored(
    stored: &dlm_storage::StoredJob,
    segs: Vec<dlm_proto::SegmentSnapshot>,
    force_http1: bool,
) -> JobSpec {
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

    JobSpec {
        url: stored
            .summary
            .final_url
            .clone()
            .unwrap_or_else(|| stored.summary.url.clone()),
        referer: stored.referer.clone(),
        user_agent: stored.user_agent.clone(),
        headers: stored.headers.clone(),
        filename_hint: Some(stored.summary.filename.clone()),
        final_path: Path::new(&stored.summary.save_dir).join(&stored.summary.filename),
        part_path: PathBuf::from(&stored.part_path),
        max_connections: stored.summary.max_connections,
        speed_limit_bps: stored.summary.speed_limit_bps,
        expected_checksum: stored
            .summary
            .checksum_algo
            .zip(stored.summary.expected_checksum.clone()),
        mirrors: stored.mirrors.clone(),
        resume,
        force_http1,
        initial_probe: None,
    }
}

fn remove_regular_file(path: &Path) {
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.file_type().is_file()
    {
        let _ = std::fs::remove_file(path);
    }
}

fn validate_mirrors(mirrors: Vec<String>) -> Result<Vec<String>, ProtocolError> {
    if mirrors.len() > MAX_MIRRORS {
        tracing::warn!(
            provided = mirrors.len(),
            max = MAX_MIRRORS,
            "ignoring excess mirror URLs beyond cap"
        );
    }
    let mut validated = Vec::with_capacity(mirrors.len().min(MAX_MIRRORS));
    for m in mirrors.into_iter().take(MAX_MIRRORS) {
        HttpClient::validate_url(&m).map_err(|e| e.to_protocol_error())?;
        validated.push(m);
    }
    Ok(validated)
}

fn storage_err(e: &StorageError) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageError, e.to_string())
}

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

pub const fn sub_queue_cap() -> usize {
    SUBSCRIBER_QUEUE_CAP
}
