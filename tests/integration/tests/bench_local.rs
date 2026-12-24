//! Local loopback throughput benchmark (`cargo test -p dlm-integration-tests --release -- --ignored --nocapture`).

use dlm_core::config::{EngineConfig, JobSpec};
use dlm_core::task::{CheckpointPayload, JobCallbacks, JobOutcome, ProgressTick, run_job};
use dlm_core::{BufferBudget, HostPolicyRegistry, HttpClient, SpeedLimiter};
use dlm_proto::JobState;
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

struct NoopCallbacks;
impl JobCallbacks for NoopCallbacks {
    fn on_state(&self, _: JobState, _: &str, _: Option<u64>, _: Option<&str>) {}
    fn on_progress(&self, _: ProgressTick) {}
    fn on_checkpoint(&self, _: CheckpointPayload) {}
}

#[tokio::test]
#[ignore = "run manually in --release for throughput numbers"]
#[allow(clippy::print_stderr)]
async fn bench_loopback_connections() -> Result<(), Box<dyn std::error::Error>> {
    let total = 32 * 1024 * 1024usize;
    let data = Arc::new(vec![0x5Au8; total]);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let d_srv = Arc::clone(&data);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let buf_data = Arc::clone(&d_srv);
            tokio::spawn(async move {
                let mut req = [0u8; 4096];
                let Ok(n) = sock.read(&mut req).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let text = String::from_utf8_lossy(&req[..n]);
                let mut start = 0usize;
                let mut end = buf_data.len() - 1;
                let mut is_range = false;
                for line in text.lines() {
                    if let Some(v) = line
                        .strip_prefix("Range: bytes=")
                        .or_else(|| line.strip_prefix("range: bytes="))
                    {
                        is_range = true;
                        let mut it = v.trim().split('-');
                        start = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
                        if let Some(e) = it.next().filter(|s| !s.is_empty()) {
                            end = e
                                .parse()
                                .unwrap_or(buf_data.len() - 1)
                                .min(buf_data.len() - 1);
                        }
                    }
                }
                let len = end.saturating_sub(start) + 1;
                let hdr = if is_range {
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {len}\r\nETag: \"b\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        buf_data.len()
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"b\"\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                        buf_data.len()
                    )
                };
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&buf_data[start..=end]).await;
            });
        }
    });

    let dir = tempfile::tempdir()?;
    for conns in [1u8, 4, 8, 16] {
        let cfg = EngineConfig::default();
        let client = HttpClient::new(&cfg)?;
        let fp = dir.path().join(format!("b_{conns}.bin"));
        let pp = dir.path().join(format!("b_{conns}.bin.dlmpart"));
        let spec = JobSpec {
            url: format!("http://{addr}/bench.bin"),
            referer: None,
            user_agent: None,
            headers: Vec::new(),
            filename_hint: Some("bench.bin".to_owned()),
            final_path: fp,
            part_path: pp,
            max_connections: conns,
            speed_limit_bps: None,
            expected_checksum: None,
            force_http1_for_segments: true,
            resume: None,
        };
        let (_tx, rx) = watch::channel(false);
        let t0 = Instant::now();
        let out = run_job(
            cfg.clone(),
            client,
            HostPolicyRegistry::new(),
            BufferBudget::new(cfg.global_buffer_budget_bytes),
            SpeedLimiter::new(None),
            SpeedLimiter::new(None),
            spec,
            rx,
            Arc::new(NoopCallbacks),
        )
        .await;
        let secs = t0.elapsed().as_secs_f64().max(0.001);
        assert!(matches!(out, JobOutcome::Completed { .. }));
        eprintln!(
            "bench: conns={conns} mib_s={:.2} secs={secs:.2}",
            (total as f64 / (1024.0 * 1024.0)) / secs
        );
    }
    srv.abort();
    Ok(())
}
