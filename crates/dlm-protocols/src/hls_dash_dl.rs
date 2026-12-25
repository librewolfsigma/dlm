//! Low-memory sequential HLS/DASH segment streamer (keeps RAM < ~1 MiB regardless of video size).

use crate::error::ProtocolAdapterError;
use crate::hls::{ByteRange, HlsSegment};
use crate::limits::MAX_SINGLE_SEGMENT_BYTES;
use dlm_core::error::CoreError;
use dlm_core::http_client::{HttpClient, map_reqwest_err};
use dlm_core::limiter::SpeedLimiter;
use dlm_core::retry::backoff_delay;
use dlm_core::speed::SpeedEstimator;
use dlm_proto::HeaderEntry;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderValue, RANGE};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct SegmentDownloadPlan {
    pub init_segment: Option<(String, Option<ByteRange>)>,
    pub segments: Vec<HlsSegment>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub headers: Vec<HeaderEntry>,
}

#[derive(Debug, Clone, Copy)]
pub struct StreamProgress {
    pub completed_segments: usize,
    pub total_segments: usize,
    pub downloaded_bytes: u64,
    pub speed_bps: u64,
}

pub async fn download_segments(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    plan: &SegmentDownloadPlan,
    part_path: &Path,
    final_path: &Path,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(StreamProgress),
) -> Result<u64, ProtocolAdapterError> {
    if let Some(parent) = part_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(part_path)?;

    let base_headers = client.build_headers(
        plan.referer.as_deref(),
        plan.user_agent.as_deref(),
        &plan.headers,
    );
    let total_segments = plan.segments.len();
    let mut downloaded_bytes = 0u64;
    let mut speed = SpeedEstimator::new();

    if let Some((ref init_url, init_range)) = plan.init_segment {
        let written = fetch_one_segment(
            client,
            limiter,
            init_url,
            init_range,
            &base_headers,
            &mut file,
            cancel,
        )
        .await?;
        downloaded_bytes = downloaded_bytes.saturating_add(written);
        speed.record(written);
    }

    for (idx, seg) in plan.segments.iter().enumerate() {
        if *cancel.borrow() {
            return Err(ProtocolAdapterError::Cancelled);
        }
        let written = fetch_one_segment(
            client,
            limiter,
            &seg.url,
            seg.byte_range,
            &base_headers,
            &mut file,
            cancel,
        )
        .await?;
        downloaded_bytes = downloaded_bytes.saturating_add(written);
        speed.record(written);
        on_progress(StreamProgress {
            completed_segments: idx + 1,
            total_segments,
            downloaded_bytes,
            speed_bps: speed.sample(),
        });
    }

    file.sync_data()?;
    drop(file);
    dlm_core::disk_writer::finalize_file(part_path, final_path)?;
    Ok(downloaded_bytes)
}

async fn fetch_one_segment(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    raw_url: &str,
    range: Option<ByteRange>,
    base_headers: &HeaderMap,
    out_file: &mut std::fs::File,
    cancel: &mut watch::Receiver<bool>,
) -> Result<u64, ProtocolAdapterError> {
    let url = HttpClient::validate_url(raw_url)?;
    let mut extra = HeaderMap::new();
    if let Some(br) = range {
        let val = format!("bytes={}-{}", br.start, br.end_exclusive - 1);
        let hv = HeaderValue::from_str(&val)
            .map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
        extra.insert(RANGE, hv);
    }

    let mut last_err: Option<CoreError> = None;
    for attempt in 0..=4u32 {
        if *cancel.borrow() {
            return Err(ProtocolAdapterError::Cancelled);
        }
        let res = client
            .send_following_redirects(Method::GET, url.clone(), base_headers, &extra)
            .await;

        let mut resp = match res {
            Ok(r) => r.response,
            Err(e) if e.is_retryable() && attempt < 4 => {
                last_err = Some(e);
                tokio::time::sleep(backoff_delay(attempt, None)).await;
                continue;
            }
            Err(e) => return Err(e.into()),
        };

        let status = resp.status();
        if matches!(status.as_u16(), 401 | 403 | 407) {
            return Err(ProtocolAdapterError::Core(CoreError::NeedsBrowserAuth {
                status: Some(status.as_u16()),
                reason: format!("segment returned HTTP {}", status.as_u16()),
            }));
        }
        if !status.is_success() {
            let err = CoreError::HttpStatus(status.as_u16());
            if err.is_retryable() && attempt < 4 {
                last_err = Some(err);
                tokio::time::sleep(backoff_delay(attempt, None)).await;
                continue;
            }
            return Err(err.into());
        }

        let mut seg_bytes = 0u64;
        while let Some(chunk) = resp.chunk().await.map_err(|e| map_reqwest_err(&e))? {
            if *cancel.borrow() {
                return Err(ProtocolAdapterError::Cancelled);
            }
            seg_bytes = seg_bytes.saturating_add(chunk.len() as u64);
            if seg_bytes > MAX_SINGLE_SEGMENT_BYTES {
                return Err(ProtocolAdapterError::MalformedManifest(format!(
                    "segment exceeded {MAX_SINGLE_SEGMENT_BYTES} bytes"
                )));
            }
            limiter.acquire(chunk.len(), cancel).await;
            out_file.write_all(&chunk)?;
        }
        return Ok(seg_bytes);
    }

    Err(ProtocolAdapterError::Core(last_err.unwrap_or_else(|| {
        CoreError::Network("segment fetch exhausted retries".to_owned())
    })))
}
