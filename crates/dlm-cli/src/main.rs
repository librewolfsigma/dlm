//! Headless Seaway CLI: direct engine benchmark (`get`) + daemon IPC controller.

#![forbid(unsafe_code)]

use clap::{Parser, Subcommand};
use dlm_core::config::{EngineConfig, JobSpec};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter, probe_url};
use dlm_ipc::client::AsyncIpcClient;
use dlm_proto::request::{AddJobRequest, DeleteMode, Request, Response};
use dlm_proto::{ChecksumAlgo, ChecksumSpec, JobId, JobState};
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Parser)]
#[command(
    name = "dlm-cli",
    version,
    about = "Fast, low-RAM download manager CLI"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Subcommand)]
enum Cmd {
    /// Download directly using `dlm-core` (no daemon needed; ideal for benchmarking vs IDM).
    Get {
        url: String,
        #[arg(short, long)]
        out: Option<PathBuf>,
        #[arg(short, long, default_value_t = 8)]
        conns: u8,
        #[arg(short, long)]
        limit: Option<u64>,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        referer: Option<String>,
        #[arg(long)]
        user_agent: Option<String>,
        /// Allow HTTP/2 for segmented downloads (single multiplexed socket).
        /// Default: one HTTP/1.1 socket per connection (multi-socket).
        #[arg(long)]
        http2: bool,
        /// Alternative mirror URLs for health-scored failover (repeatable).
        #[arg(long = "mirror", value_name = "URL")]
        mirrors: Vec<String>,
        #[arg(short, long)]
        quiet: bool,
    },
    /// Probe remote URL metadata without saving anything.
    Probe {
        url: String,
    },
    /// Queue a URL into the running `dlm-daemon` (auto-starts daemon if absent).
    Add {
        url: String,
        #[arg(short, long)]
        filename: Option<String>,
        #[arg(short, long)]
        dir: Option<String>,
        #[arg(short, long)]
        conns: Option<u8>,
        #[arg(long)]
        sha256: Option<String>,
        #[arg(long)]
        paused: bool,
    },
    List {
        #[arg(long)]
        json: bool,
    },
    Pause {
        id: String,
    },
    PauseAll,
    Resume {
        id: String,
    },
    Delete {
        id: String,
        #[arg(long)]
        files: bool,
    },
    /// Set global speed limit in bytes/sec (or `off`).
    Limit {
        value: String,
    },
    Ping,
    Shutdown,
}

struct CliCallbacks {
    quiet: bool,
}

impl JobCallbacks for CliCallbacks {
    fn on_state(
        &self,
        state: JobState,
        _final_url: &str,
        total_bytes: Option<u64>,
        _mime: Option<&str>,
    ) {
        if !self.quiet {
            let mut err = io::stderr().lock();
            let _ = writeln!(err, "state: {state} (total: {total_bytes:?})");
        }
    }

    fn on_progress(&self, tick: ProgressTick) {
        if self.quiet {
            return;
        }
        let mut err = io::stderr().lock();
        let mbps = tick.speed_bps as f64 / (1024.0 * 1024.0);
        let pct = tick.total_bytes.filter(|&t| t > 0).map_or_else(
            || "?".to_owned(),
            |t| {
                let raw = (tick.downloaded_bytes as f64 / t as f64) * 100.0;
                let clamped = if tick.downloaded_bytes < t {
                    raw.min(99.9)
                } else {
                    100.0
                };
                format!("{clamped:.1}%")
            },
        );
        let _ = write!(
            err,
            "\r{pct:>6}  {:.2} MiB  {:.2} MiB/s  conns={}  eta={:?}s   ",
            tick.downloaded_bytes as f64 / (1024.0 * 1024.0),
            mbps,
            tick.active_connections,
            tick.eta_seconds
        );
        let _ = err.flush();
    }

    fn on_checkpoint(&self, _checkpoint: CheckpointPayload) {}
}

#[tokio::main]
async fn main() {
    // Opt-in observability for the per-job pool/race metrics logged by
    // `dlm-core` (e.g. RUST_LOG=dlm_core=debug). No-op when RUST_LOG is unset.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    if let Err(msg) = run(cli).await {
        let mut err = io::stderr().lock();
        let _ = writeln!(err, "error: {msg}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    match cli.cmd {
        Cmd::Get {
            url,
            out,
            conns,
            limit,
            sha256,
            referer,
            user_agent,
            http2,
            mirrors,
            quiet,
        } => {
            cmd_get(
                url, out, conns, limit, sha256, referer, user_agent, http2, mirrors, quiet,
            )
            .await
        }
        Cmd::Probe { url } => cmd_probe(url).await,
        Cmd::Add {
            url,
            filename,
            dir,
            conns,
            sha256,
            paused,
        } => cmd_add(url, filename, dir, conns, sha256, paused).await,
        Cmd::List { json } => cmd_list(json).await,
        Cmd::Pause { id } => {
            let job_id = JobId::parse(&id).map_err(|e| e.to_string())?;
            let mut c = connect_daemon().await?;
            let _ = c
                .call(Request::PauseJob { job_id })
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        }
        Cmd::PauseAll => {
            let mut c = connect_daemon().await?;
            let _ = c.call(Request::PauseAll).await.map_err(|e| e.to_string())?;
            Ok(())
        }
        Cmd::Resume { id } => {
            let job_id = JobId::parse(&id).map_err(|e| e.to_string())?;
            let mut c = connect_daemon().await?;
            let _ = c
                .call(Request::ResumeJob { job_id })
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        }
        Cmd::Delete { id, files } => {
            let job_id = JobId::parse(&id).map_err(|e| e.to_string())?;
            let mut c = connect_daemon().await?;
            let mode = if files {
                DeleteMode::WithFiles
            } else {
                DeleteMode::ListOnly
            };
            let _ = c
                .call(Request::DeleteJob { job_id, mode })
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        }
        Cmd::Limit { value } => {
            let bps = if value.eq_ignore_ascii_case("off") || value == "0" {
                None
            } else {
                Some(value.parse::<u64>().map_err(|e| e.to_string())?)
            };
            let mut c = connect_daemon().await?;
            let _ = c
                .call(Request::SetGlobalSpeedLimit { bytes_per_sec: bps })
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        }
        Cmd::Ping => {
            let mut c = connect_daemon().await?;
            let _ = c.call(Request::Ping).await.map_err(|e| e.to_string())?;
            let _ = writeln!(io::stdout().lock(), "pong");
            Ok(())
        }
        Cmd::Shutdown => {
            let mut c = connect_daemon().await?;
            let _ = c.call(Request::Shutdown).await.map_err(|e| e.to_string())?;
            Ok(())
        }
    }
}

/// Prints remote URL metadata as pretty JSON without saving anything.
async fn cmd_probe(url: String) -> Result<(), String> {
    let cfg = EngineConfig::default();
    let client = HttpClient::new(&cfg).map_err(|e| e.to_string())?;
    let probe = probe_url(&client, &url, None, None, &[], None)
        .await
        .map_err(|e| e.to_string())?;
    let json = serde_json::to_string_pretty(&probe.to_proto()).map_err(|e| e.to_string())?;
    let _ = writeln!(io::stdout().lock(), "{json}");
    Ok(())
}

/// Direct-engine download used by `dlm-cli get` (no daemon round-trips).
#[allow(clippy::too_many_arguments)]
async fn cmd_get(
    url: String,
    out: Option<PathBuf>,
    conns: u8,
    limit: Option<u64>,
    sha256: Option<String>,
    referer: Option<String>,
    user_agent: Option<String>,
    http2: bool,
    mirrors: Vec<String>,
    quiet: bool,
) -> Result<(), String> {
    let cfg = EngineConfig {
        single_job_mode: true,
        ..EngineConfig::default()
    };
    let client = HttpClient::new(&cfg).map_err(|e| e.to_string())?;
    let probe = probe_url(
        &client,
        &url,
        referer.as_deref(),
        user_agent.as_deref(),
        &[],
        None,
    )
    .await
    .map_err(|e| e.to_string())?;
    if probe.needs_browser_auth {
        return Err(format!(
            "browser auth required: {}",
            probe.auth_reason.unwrap_or_default()
        ));
    }
    let final_path = out.unwrap_or_else(|| PathBuf::from(&probe.suggested_filename));
    let part_path = PathBuf::from(format!("{}.dlmpart", final_path.display()));
    let spec = JobSpec {
        url: url.clone(),
        referer,
        user_agent,
        headers: Vec::new(),
        filename_hint: Some(probe.suggested_filename.clone()),
        final_path: final_path.clone(),
        part_path,
        max_connections: conns.clamp(1, 32),
        speed_limit_bps: limit,
        expected_checksum: sha256.map(|h| (ChecksumAlgo::Sha256, h)),
        mirrors: mirrors
            .into_iter()
            .take(16)
            .filter(|m| HttpClient::validate_url(m).is_ok())
            .collect(),
        resume: None,
        // Multi-socket HTTP/1.1 by default; `--http2` opts into multiplexing.
        force_http1: !http2,
        // The probe above already happened: hand it over so `run_job` never
        // re-issues the duplicate `0-0` pre-probe request.
        initial_probe: Some(probe),
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = cancel_tx.send(true);
        }
    });

    let started = Instant::now();
    let outcome = run_job(
        cfg.clone(),
        client,
        HostPolicyRegistry::new(),
        BufferBudget::new(cfg.global_buffer_budget_bytes),
        SpeedLimiter::new(None),
        SpeedLimiter::new(limit),
        spec,
        cancel_rx,
        Arc::new(CliCallbacks { quiet }),
    )
    .await;
    let elapsed = started.elapsed().as_secs_f64().max(0.001);

    if !quiet {
        let _ = writeln!(io::stderr().lock());
    }
    match outcome {
        JobOutcome::Completed {
            total_bytes,
            actual_checksum,
            ..
        } => {
            let avg_mbps = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
            let mut out_w = io::stdout().lock();
            let _ = writeln!(
                out_w,
                "saved {} ({} bytes) in {:.2}s ({:.2} MiB/s){}",
                final_path.display(),
                total_bytes,
                elapsed,
                avg_mbps,
                actual_checksum
                    .map(|c| format!(" sha256={c}"))
                    .unwrap_or_default()
            );
            Ok(())
        }
        JobOutcome::Paused { .. } => Err("paused / interrupted".to_owned()),
        JobOutcome::NeedsBrowserAuth { reason, .. } => Err(format!("needs browser auth: {reason}")),
        JobOutcome::Failed { error, .. } => Err(error.to_string()),
    }
}

/// Queues a new job into the running daemon (spawning it if absent).
#[allow(clippy::too_many_arguments)]
async fn cmd_add(
    url: String,
    filename: Option<String>,
    dir: Option<String>,
    conns: Option<u8>,
    sha256: Option<String>,
    paused: bool,
) -> Result<(), String> {
    let mut client = connect_or_spawn().await?;
    let resp = client
        .call(Request::AddJob(AddJobRequest {
            url,
            filename,
            save_dir: dir,
            category_id: None,
            queue_id: None,
            referer: None,
            user_agent: None,
            headers: Vec::new(),
            tab_url: None,
            description: None,
            max_connections: conns,
            speed_limit_bps: None,
            checksum: sha256.map(|h| ChecksumSpec {
                algo: ChecksumAlgo::Sha256,
                hex_digest: h,
            }),
            mirrors: Vec::new(),
            start_immediately: !paused,
        }))
        .await
        .map_err(|e| e.to_string())?;
    if let Response::JobCreated { job } = resp {
        let _ = writeln!(io::stdout().lock(), "{}  {}", job.id, job.filename);
    }
    Ok(())
}

/// Prints the daemon's job list, as a table or as JSON.
async fn cmd_list(json: bool) -> Result<(), String> {
    let mut client = connect_daemon().await?;
    let resp = client
        .call(Request::ListJobs {
            state: None,
            category_id: None,
            queue_id: None,
            search: None,
            limit: Some(500),
            offset: Some(0),
        })
        .await
        .map_err(|e| e.to_string())?;
    if let Response::Jobs { items, .. } = resp {
        let mut out_w = io::stdout().lock();
        if json {
            let s = serde_json::to_string_pretty(&items).map_err(|e| e.to_string())?;
            let _ = writeln!(out_w, "{s}");
        } else {
            for j in items {
                let _ = writeln!(
                    out_w,
                    "{}  {:18}  {:>10}/{:<10}  {}",
                    j.id,
                    j.state.as_db_str(),
                    j.downloaded_bytes,
                    j.total_bytes
                        .map_or_else(|| "?".to_owned(), |v| v.to_string()),
                    j.filename
                );
            }
        }
    }
    Ok(())
}

async fn connect_daemon() -> Result<AsyncIpcClient, String> {
    let paths = dlm_ipc::resolve_paths().map_err(|e| e.to_string())?;
    AsyncIpcClient::connect(&paths, "dlm-cli")
        .await
        .map_err(|e| e.to_string())
}

async fn connect_or_spawn() -> Result<AsyncIpcClient, String> {
    let paths = dlm_ipc::resolve_paths().map_err(|e| e.to_string())?;
    if let Ok(c) = AsyncIpcClient::connect(&paths, "dlm-cli").await {
        return Ok(c);
    }
    let self_exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let dir = self_exe
        .parent()
        .ok_or_else(|| "missing exe dir".to_owned())?;
    let daemon = dir.join(if cfg!(windows) {
        "dlm-daemon.exe"
    } else {
        "dlm-daemon"
    });
    let mut cmd = Command::new(daemon);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0000_0008 | 0x0800_0000);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let _ = cmd.spawn().map_err(|e| e.to_string())?;
    AsyncIpcClient::connect_with_wait(&paths, "dlm-cli", Duration::from_secs(3))
        .await
        .map_err(|e| e.to_string())
}
