//! 7-scenario adversarial HTTP benchmark harness for the Seaway engine (v2):
//!   1. `1g_fast`       — 1 GiB unthrottled loopback (raw MB/s ceiling)
//!   2. `100m_capped`   — 100 MiB, 2 MiB/s cap per connection
//!   3. `100m_latency`  — 100 MiB, 150 ms TTFB latency per request
//!   4. `64m_slow_tail` — 64 MiB, conn #0 crawls at 128 KiB/s (tests racing & speed-weighted splits!)
//!   5. `50m_drops`     — 50 MiB, forced TCP drop every 2 MiB
//!   6. `50m_maxconns`  — 50 MiB, max 4 concurrent conns (503 Retry-After: 1 above cap)
//!   7. `256k_tiny`     — 256 KiB tiny file (latency / startup overhead)
//!
//! Run: `cargo run --release -p dlm-bench`

use dlm_core::config::{EngineConfig, JobSpec};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter};
use dlm_proto::JobState;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const CHUNK_UNIT: usize = 64 * 1024;

#[derive(Debug, Clone, Copy)]
struct Scenario {
    name: &'static str,
    total_bytes: usize,
    conns: u8,
    per_conn_bps: Option<usize>,
    first_conn_crawl_bps: Option<usize>,
    ttfb_ms: u64,
    drop_after_bytes: Option<usize>,
    max_concurrent: Option<usize>,
}

struct NoopCb;
impl JobCallbacks for NoopCb {
    fn on_state(&self, _: JobState, _: &str, _: Option<u64>, _: Option<&str>) {}
    fn on_progress(&self, _: ProgressTick) {}
    fn on_checkpoint(&self, _: CheckpointPayload) {}
}

#[tokio::main]
#[allow(clippy::too_many_lines)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Opt-in observability for the per-job pool/race metrics logged by
    // `dlm-core` (e.g. RUST_LOG=dlm_core=debug). No-op when RUST_LOG is unset.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let scenarios = [
        Scenario {
            name: "1g_fast",
            total_bytes: 1024 * 1024 * 1024,
            conns: 8,
            per_conn_bps: None,
            first_conn_crawl_bps: None,
            ttfb_ms: 0,
            drop_after_bytes: None,
            max_concurrent: None,
        },
        Scenario {
            name: "100m_capped",
            total_bytes: 100 * 1024 * 1024,
            conns: 8,
            per_conn_bps: Some(2 * 1024 * 1024),
            first_conn_crawl_bps: None,
            ttfb_ms: 0,
            drop_after_bytes: None,
            max_concurrent: None,
        },
        Scenario {
            name: "100m_latency",
            total_bytes: 100 * 1024 * 1024,
            conns: 8,
            per_conn_bps: None,
            first_conn_crawl_bps: None,
            ttfb_ms: 150,
            drop_after_bytes: None,
            max_concurrent: None,
        },
        Scenario {
            name: "64m_slow_tail",
            total_bytes: 64 * 1024 * 1024,
            conns: 8,
            per_conn_bps: Some(4 * 1024 * 1024),
            first_conn_crawl_bps: Some(128 * 1024),
            ttfb_ms: 0,
            drop_after_bytes: None,
            max_concurrent: None,
        },
        Scenario {
            name: "50m_drops",
            total_bytes: 50 * 1024 * 1024,
            conns: 8,
            per_conn_bps: None,
            first_conn_crawl_bps: None,
            ttfb_ms: 0,
            drop_after_bytes: Some(2 * 1024 * 1024),
            max_concurrent: None,
        },
        Scenario {
            name: "50m_maxconns",
            total_bytes: 50 * 1024 * 1024,
            conns: 12,
            per_conn_bps: Some(4 * 1024 * 1024),
            first_conn_crawl_bps: None,
            ttfb_ms: 0,
            drop_after_bytes: None,
            max_concurrent: Some(4),
        },
        Scenario {
            name: "256k_tiny",
            total_bytes: 256 * 1024,
            conns: 4,
            per_conn_bps: None,
            first_conn_crawl_bps: None,
            ttfb_ms: 0,
            drop_after_bytes: None,
            max_concurrent: None,
        },
    ];

    let mut out = io::stdout().lock();
    let _ = writeln!(
        out,
        "| Scenario | Size | Conns | Time (s) | MiB/s | Result |"
    );
    let _ = writeln!(out, "| --- | --- | --- | --- | --- | --- |");

    let tmp_dir = std::env::temp_dir().join(format!("dlm-bench-{}", std::process::id()));
    std::fs::create_dir_all(&tmp_dir)?;

    for sc in scenarios {
        let (addr, srv) = spawn_server(sc).await?;
        let cfg = EngineConfig {
            max_retries_per_segment: 64,
            min_split_bytes: 256 * 1024,
            single_job_mode: true,
            ..EngineConfig::default()
        };
        let client = HttpClient::new(&cfg)?;
        let fp = tmp_dir.join(format!("{}.bin", sc.name));
        let pp = tmp_dir.join(format!("{}.bin.dlmpart", sc.name));
        let spec = JobSpec {
            url: format!("http://{addr}/{}.bin", sc.name),
            referer: None,
            user_agent: None,
            headers: Vec::new(),
            filename_hint: Some(format!("{}.bin", sc.name)),
            final_path: fp.clone(),
            part_path: pp,
            max_connections: sc.conns,
            speed_limit_bps: None,
            expected_checksum: None,
            force_http1: true,
            mirrors: Vec::new(),
            resume: None,
            initial_probe: None,
        };
        let (_tx, rx) = watch::channel(false);
        let t0 = Instant::now();
        let outcome = run_job(
            cfg.clone(),
            client,
            HostPolicyRegistry::new(),
            BufferBudget::new(cfg.global_buffer_budget_bytes),
            SpeedLimiter::new(None),
            SpeedLimiter::new(None),
            spec,
            rx,
            Arc::new(NoopCb),
        )
        .await;
        let secs = t0.elapsed().as_secs_f64().max(0.001);
        srv.abort();
        let _ = std::fs::remove_file(&fp);

        let mib = sc.total_bytes as f64 / (1024.0 * 1024.0);
        let status = match outcome {
            JobOutcome::Completed { total_bytes, .. } if total_bytes == sc.total_bytes as u64 => {
                "OK"
            }
            JobOutcome::Completed { .. } => "SIZE_MISMATCH",
            _ => "FAILED",
        };
        let _ = writeln!(
            out,
            "| {} | {:.2} MiB | {} | {:.3} | {:.1} | {} |",
            sc.name,
            mib,
            sc.conns,
            secs,
            mib / secs,
            status
        );
        let _ = out.flush();
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
    Ok(())
}

async fn spawn_server(
    sc: Scenario,
) -> Result<(std::net::SocketAddr, tokio::task::JoinHandle<()>), io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let active = Arc::new(AtomicUsize::new(0));
    let hit_seq = Arc::new(AtomicUsize::new(0));
    let block = Arc::new(vec![0xA5u8; CHUNK_UNIT]);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let active_c = Arc::clone(&active);
            let hit_c = Arc::clone(&hit_seq);
            let block_c = Arc::clone(&block);
            tokio::spawn(async move {
                serve_one(sock, sc, active_c, hit_c, block_c).await;
            });
        }
    });
    Ok((addr, handle))
}

async fn serve_one(
    mut sock: TcpStream,
    sc: Scenario,
    active: Arc<AtomicUsize>,
    hit_seq: Arc<AtomicUsize>,
    block: Arc<Vec<u8>>,
) {
    let cur_active = active.fetch_add(1, Ordering::Relaxed) + 1;
    let _guard = ActiveGuard(active);

    let mut req_buf = [0u8; 4096];
    let Ok(n) = sock.read(&mut req_buf).await else {
        return;
    };
    if n == 0 {
        return;
    }

    if let Some(cap) = sc.max_concurrent
        && cur_active > cap
    {
        let _ = sock
            .write_all(b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return;
    }

    if sc.ttfb_ms > 0 {
        tokio::time::sleep(Duration::from_millis(sc.ttfb_ms)).await;
    }

    let text = String::from_utf8_lossy(&req_buf[..n]);
    let (start, end, is_range) = parse_range(&text, sc.total_bytes);
    let hit = hit_seq.fetch_add(1, Ordering::Relaxed);
    let is_probe = is_range && start == 0 && end == 0;
    let len = end.saturating_sub(start) + 1;

    let hdr = if is_range {
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {len}\r\nETag: \"bench\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            sc.total_bytes
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"bench\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            sc.total_bytes
        )
    };
    if sock.write_all(hdr.as_bytes()).await.is_err() {
        return;
    }

    let rate = if !is_probe && hit == 1 && sc.first_conn_crawl_bps.is_some() {
        sc.first_conn_crawl_bps
    } else {
        sc.per_conn_bps
    };

    let mut sent = 0usize;
    let started = Instant::now();
    while sent < len {
        if !is_probe
            && let Some(drop_at) = sc.drop_after_bytes
            && sent >= drop_at
        {
            return; // Simulate abrupt TCP drop mid-range.
        }
        let take = (len - sent).min(CHUNK_UNIT);
        if sock.write_all(&block[..take]).await.is_err() {
            return;
        }
        sent += take;
        if let Some(bps) = rate
            && bps > 0
        {
            let target = Duration::from_secs_f64(sent as f64 / bps as f64);
            let elapsed = started.elapsed();
            if let Some(remaining) = target.checked_sub(elapsed) {
                tokio::time::sleep(remaining).await;
            }
        }
    }
}

fn parse_range(req: &str, total: usize) -> (usize, usize, bool) {
    for line in req.lines() {
        if let Some(v) = line
            .strip_prefix("Range: bytes=")
            .or_else(|| line.strip_prefix("range: bytes="))
        {
            let mut it = v.trim().split('-');
            let s = it.next().and_then(|x| x.parse::<usize>().ok()).unwrap_or(0);
            let e = it
                .next()
                .filter(|x| !x.is_empty())
                .and_then(|x| x.parse::<usize>().ok())
                .unwrap_or(total - 1)
                .min(total - 1);
            return (s.min(total - 1), e, true);
        }
    }
    (0, total - 1, false)
}

struct ActiveGuard(Arc<AtomicUsize>);
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
