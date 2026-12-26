//! Loopback throughput benchmark: `dlm-cli get` engine against a local
//! multi-socket HTTP/1.1 range server at 1/4/8/16 connections.
//! Run with:
//!   cargo test -p dlm-integration-tests --release --test `bench_local` -- --ignored --nocapture

// A benchmark runner legitimately prints results and panics on setup failure.
#![allow(clippy::panic, clippy::print_stdout)]

use dlm_core::config::{EngineConfig, JobSpec};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter};
use dlm_proto::{ChecksumAlgo, JobState};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::watch;

struct QuietCallbacks;

impl JobCallbacks for QuietCallbacks {
    fn on_state(&self, _: JobState, _: &str, _: Option<u64>, _: Option<&str>) {}
    fn on_progress(&self, _: ProgressTick) {}
    fn on_checkpoint(&self, _: CheckpointPayload) {}
}

/// Deterministic payload byte; avoids allocating pattern content twice.
#[inline]
fn det_byte(idx: u64) -> u8 {
    ((idx
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407)
        >> 33)
        & 0xFF) as u8
}

fn payload(total: u64) -> Vec<u8> {
    (0..total).map(det_byte).collect()
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::Digest as _;
    let mut h = sha2::Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

/// Single-threaded blocking range server connection (loopback only).
fn serve_conn(mut sock: std::net::TcpStream, data: &Arc<Vec<u8>>) {
    let mut buf = [0u8; 4096];
    let n = match sock.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut start = 0u64;
    let mut end = data.len() as u64 - 1;
    let mut is_range = false;
    for line in req.lines() {
        if let Some(val) = line
            .strip_prefix("Range: bytes=")
            .or_else(|| line.strip_prefix("range: bytes="))
        {
            is_range = true;
            let mut parts = val.trim().split('-');
            start = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            if let Some(e) = parts.next().filter(|s| !s.is_empty())
                && let Ok(e) = e.parse::<u64>()
            {
                end = e.min(data.len() as u64 - 1);
            }
        }
    }
    let len = end.saturating_sub(start) + 1;
    let head = if is_range {
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {len}\r\nETag: \"bench-v1\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            data.len()
        )
    } else {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"bench-v1\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            data.len()
        )
    };
    if sock.write_all(head.as_bytes()).is_err() {
        return;
    }
    // Chunked write so the client pipeline (limiter, budget, writer) is exercised.
    let mut off = start as usize;
    let end_us = (end as usize) + 1;
    while off < end_us {
        let take = (end_us - off).min(256 * 1024);
        if sock.write_all(&data[off..off + take]).is_err() {
            return;
        }
        off += take;
    }
}

fn spawn_blocking_server(data: Arc<Vec<u8>>) -> (u16, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| {
        panic!("bench bind failed: {e}");
    });
    let port = listener
        .local_addr()
        .unwrap_or_else(|e| panic!("local_addr: {e}"))
        .port();
    let join = std::thread::Builder::new()
        .name("bench-server".to_owned())
        .spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let data = Arc::clone(&data);
                std::thread::spawn(move || serve_conn(stream, &data));
            }
        })
        .unwrap_or_else(|e| panic!("server thread: {e}"));
    (port, join)
}

async fn run_once(
    port: u16,
    conns: u8,
    total: u64,
    expected_sha: &str,
    dir: &std::path::Path,
) -> f64 {
    // force_http1_for_segments = true
    let cfg = EngineConfig {
        single_job_mode: true,
        ..EngineConfig::default()
    };
    let client = HttpClient::new(&cfg).unwrap_or_else(|e| panic!("client: {e}"));
    let final_path: PathBuf = dir.join(format!("bench_{conns}.bin"));
    let spec = JobSpec {
        url: format!("http://127.0.0.1:{port}/bench.bin"),
        referer: None,
        user_agent: None,
        headers: Vec::new(),
        filename_hint: Some(format!("bench_{conns}.bin")),
        final_path: final_path.clone(),
        part_path: dir.join(format!("bench_{conns}.bin.dlmpart")),
        max_connections: conns,
        speed_limit_bps: None,
        expected_checksum: Some((ChecksumAlgo::Sha256, expected_sha.to_owned())),
        mirrors: Vec::new(),
        resume: None,
        force_http1: true,
        initial_probe: None,
    };

    let (_tx, rx) = watch::channel(false);
    let started = Instant::now();
    let outcome = run_job(
        cfg.clone(),
        client,
        HostPolicyRegistry::new(),
        BufferBudget::new(cfg.global_buffer_budget_bytes),
        SpeedLimiter::new(None),
        SpeedLimiter::new(None),
        spec,
        rx,
        Arc::new(QuietCallbacks),
    )
    .await;
    let elapsed = started.elapsed().as_secs_f64().max(0.001);

    match outcome {
        JobOutcome::Completed { total_bytes, .. } => {
            assert_eq!(total_bytes, total);
            let mib = total as f64 / (1024.0 * 1024.0);
            let throughput = mib / elapsed;
            println!(
                "  conns={conns:>2}  {total_bytes} bytes  {elapsed:.2}s  {throughput:.1} MiB/s  sha256=OK"
            );
            throughput
        }
        other => panic!("expected Completed for conns={conns}, got {other:?}"),
    }
}

/// `#[ignore]`d by default; executed explicitly by the Phase 6 gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "loopback throughput benchmark; run with --ignored --nocapture"]
async fn loopback_throughput_1_4_8_16() {
    const TOTAL: u64 = 64 * 1024 * 1024; // 64 MiB per run
    let data = Arc::new(payload(TOTAL));
    let expected = sha256_hex(&data);

    let (port, server) = spawn_blocking_server(Arc::clone(&data));
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));

    println!("loopback bench: 64 MiB deterministic file, HTTP/1.1 multi-socket");
    let mut best = 0.0f64;
    for conns in [1u8, 4, 8, 16] {
        let tput = run_once(port, conns, TOTAL, &expected, dir.path()).await;
        best = best.max(tput);
    }
    println!("BEST: {best:.1} MiB/s");
    // The blocking accept-loop thread is left running; the test harness exits
    // the process when the final test completes, which reaps it.
    drop(server);
}
