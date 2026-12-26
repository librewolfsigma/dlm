//! End-to-end engine test against a real local TCP server that supports HTTP Range,
//! strong `ETags`, mid-stream TCP resets, and bot-challenge HTML responses.

// Integration tests legitimately abort via `panic!` on setup failure.
#![allow(clippy::panic)]

use dlm_core::config::{EngineConfig, JobSpec};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter};
use dlm_proto::{ChecksumAlgo, JobState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

struct CaptureCallbacks {
    last_cp: Mutex<Option<CheckpointPayload>>,
}

impl JobCallbacks for CaptureCallbacks {
    fn on_state(&self, _: JobState, _: &str, _: Option<u64>, _: Option<&str>) {}
    fn on_progress(&self, _: ProgressTick) {}
    fn on_checkpoint(&self, checkpoint: CheckpointPayload) {
        if let Ok(mut g) = self.last_cp.lock() {
            *g = Some(checkpoint);
        }
    }
}

fn deterministic_byte(idx: usize) -> u8 {
    ((idx.wrapping_mul(31)).wrapping_add(17) & 0xFF) as u8
}

/// Serves deterministic range-request responses; the 2nd connection is
/// deliberately dropped mid-body to force the client to retry and resume.
fn spawn_range_server(
    listener: TcpListener,
    data: Arc<Vec<u8>>,
    counter: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&data);
            let cnt = Arc::clone(&counter);
            tokio::spawn(async move {
                let mut req_buf = [0u8; 4096];
                let Ok(n) = sock.read(&mut req_buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&req_buf[..n]);
                let mut start = 0usize;
                let mut end = data.len() - 1;
                let mut is_range = false;
                for line in req.lines() {
                    if let Some(val) = line
                        .strip_prefix("Range: bytes=")
                        .or_else(|| line.strip_prefix("range: bytes="))
                    {
                        is_range = true;
                        let mut parts = val.trim().split('-');
                        start = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                        if let Some(e) = parts.next().filter(|s| !s.is_empty()) {
                            end = e.parse().unwrap_or(data.len() - 1).min(data.len() - 1);
                        }
                    }
                }
                let hit = cnt.fetch_add(1, Ordering::Relaxed);
                let len = end.saturating_sub(start) + 1;
                let hdr = if is_range {
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {len}\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        data.len()
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"v1\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        data.len()
                    )
                };
                let _ = sock.write_all(hdr.as_bytes()).await;

                // Deliberately drop the 2nd connection halfway through to force retry/resume.
                let body = &data[start..=end];
                if hit == 2 && body.len() > 64 * 1024 {
                    let _ = sock.write_all(&body[..64 * 1024]).await;
                    return;
                }
                let _ = sock.write_all(body).await;
            });
        }
    })
}

#[tokio::test]
async fn resumes_after_midstream_drop_and_matches_sha256() {
    let total_len: usize = 4 * 1024 * 1024 + 333;
    let payload: Arc<Vec<u8>> = Arc::new((0..total_len).map(deterministic_byte).collect());
    let expected_sha = {
        use sha2::Digest as _;
        let mut h = sha2::Sha256::new();
        h.update(&*payload);
        hex::encode(h.finalize())
    };

    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(e) => panic!("bind failed: {e}"),
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(e) => panic!("local_addr failed: {e}"),
    };

    let req_counter = Arc::new(AtomicUsize::new(0));
    let srv = spawn_range_server(listener, Arc::clone(&payload), Arc::clone(&req_counter));

    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(e) => panic!("tempdir failed: {e}"),
    };
    let final_path = dir.path().join("test.bin");
    let part_path = dir.path().join("test.bin.dlmpart");

    let cfg = EngineConfig {
        max_retries_per_segment: 4,
        ..EngineConfig::default()
    };
    let client = match HttpClient::new(&cfg) {
        Ok(c) => c,
        Err(e) => panic!("client failed: {e}"),
    };
    let spec = JobSpec {
        url: format!("http://{addr}/test.bin"),
        referer: None,
        user_agent: None,
        headers: Vec::new(),
        filename_hint: Some("test.bin".to_owned()),
        final_path: final_path.clone(),
        part_path,
        max_connections: 4,
        speed_limit_bps: None,
        expected_checksum: Some((ChecksumAlgo::Sha256, expected_sha.clone())),
        mirrors: Vec::new(),
        resume: None,
        force_http1: true,
        initial_probe: None,
    };

    let (_tx, rx) = watch::channel(false);
    let cb = Arc::new(CaptureCallbacks {
        last_cp: Mutex::new(None),
    });
    let outcome = run_job(
        cfg.clone(),
        client,
        HostPolicyRegistry::new(),
        BufferBudget::new(cfg.global_buffer_budget_bytes),
        SpeedLimiter::new(None),
        SpeedLimiter::new(None),
        spec,
        rx,
        cb,
    )
    .await;

    srv.abort();

    match outcome {
        JobOutcome::Completed {
            total_bytes,
            actual_checksum,
            ..
        } => {
            assert_eq!(total_bytes as usize, total_len);
            assert_eq!(actual_checksum.as_deref(), Some(expected_sha.as_str()));
            assert!(final_path.exists());
        }
        other => panic!("expected Completed, got {other:?}"),
    }
}

#[tokio::test]
async fn detects_cloudflare_html_challenge_instead_of_saving_iso() {
    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(e) => panic!("bind failed: {e}"),
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(e) => panic!("local_addr failed: {e}"),
    };
    let srv = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let body = "<html><title>Just a moment...</title></html>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\ncf-mitigated: challenge\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let dir = match tempfile::tempdir() {
        Ok(d) => d,
        Err(e) => panic!("tempdir failed: {e}"),
    };
    let final_path = dir.path().join("ubuntu.iso");
    let cfg = EngineConfig::default();
    let client = match HttpClient::new(&cfg) {
        Ok(c) => c,
        Err(e) => panic!("client failed: {e}"),
    };
    let spec = JobSpec {
        url: format!("http://{addr}/ubuntu.iso"),
        referer: None,
        user_agent: None,
        headers: Vec::new(),
        filename_hint: Some("ubuntu.iso".to_owned()),
        final_path: final_path.clone(),
        part_path: dir.path().join("ubuntu.iso.dlmpart"),
        max_connections: 4,
        speed_limit_bps: None,
        expected_checksum: None,
        mirrors: Vec::new(),
        resume: None,
        force_http1: true,
        initial_probe: None,
    };
    let (_tx, rx) = watch::channel(false);
    let cb = Arc::new(CaptureCallbacks {
        last_cp: Mutex::new(None),
    });
    let outcome = run_job(
        cfg.clone(),
        client,
        HostPolicyRegistry::new(),
        BufferBudget::new(cfg.global_buffer_budget_bytes),
        SpeedLimiter::new(None),
        SpeedLimiter::new(None),
        spec,
        rx,
        cb,
    )
    .await;
    srv.abort();

    assert!(matches!(outcome, JobOutcome::NeedsBrowserAuth { .. }));
    assert!(!final_path.exists());
}
