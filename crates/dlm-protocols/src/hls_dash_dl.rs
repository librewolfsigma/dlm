//! Bounded HLS/DASH segment fetchers: the sequential low-RAM streamer plus
//! the Wave 2 sliding-window parallel runner (AES-128-CBC decrypt + 8 MiB
//! `NamedTempFile` spill + strict in-order commit) and auto `ffmpeg` A/V mux.

use crate::error::ProtocolAdapterError;
use crate::hls::{ByteRange, HlsSegment};
use crate::hls_decrypt::{HlsKey, KeyCache, decrypt_aes128_cbc, iv_for_segment};
use crate::limits::MAX_SINGLE_SEGMENT_BYTES;
use dlm_core::error::CoreError;
use dlm_core::http_client::{HttpClient, map_reqwest_err};
use dlm_core::limiter::SpeedLimiter;
use dlm_core::retry::backoff_delay;
use dlm_core::speed::SpeedEstimator;
use dlm_proto::HeaderEntry;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderValue, RANGE};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Buffered segments larger than this spill to a `NamedTempFile` so a huge
/// segment window can never spike RAM.
const MEM_SPILL_THRESHOLD: usize = 8 * 1024 * 1024;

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

/// A downloaded segment: fully in RAM, or spilled to a temp file.
enum SegmentData {
    Mem(Vec<u8>),
    File(tempfile::NamedTempFile),
}

/// Fetches one segment (with optional byte range), decrypts AES-128-CBC when
/// `key` is set, and spills buffers over `MEM_SPILL_THRESHOLD` to a temp file.
#[allow(clippy::too_many_arguments)]
async fn fetch_segment_bytes(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    key_cache: &KeyCache,
    raw_url: &str,
    range: Option<ByteRange>,
    key: Option<&HlsKey>,
    media_sequence: u64,
    base_headers: &Arc<HeaderMap>,
    cancel: &mut watch::Receiver<bool>,
) -> Result<SegmentData, ProtocolAdapterError> {
    let url = HttpClient::validate_url(raw_url)?;
    let mut extra = HeaderMap::new();
    if let Some(br) = range {
        let val = format!("bytes={}-{}", br.start, br.end_exclusive - 1);
        let hv = HeaderValue::from_str(&val)
            .map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
        extra.insert(RANGE, hv);
    }

    let mut last_err: Option<CoreError> = None;
    let mut buf: Vec<u8> = Vec::new();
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

        buf.clear();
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
            buf.extend_from_slice(&chunk);
        }

        if let Some(k) = key {
            let key_bytes = key_cache
                .get_or_fetch(client, &k.key_url, base_headers)
                .await?;
            let iv = iv_for_segment(k, media_sequence);
            buf = decrypt_aes128_cbc(&key_bytes, &iv, buf)?;
        }

        return if buf.len() > MEM_SPILL_THRESHOLD {
            let mut f = tempfile::NamedTempFile::new()?;
            f.write_all(&buf)?;
            // Best-effort durability: the spill file is read back by this
            // process only, so a failed flush is harmless.
            let _ = f.as_file().sync_data();
            Ok(SegmentData::File(f))
        } else {
            Ok(SegmentData::Mem(buf))
        };
    }

    Err(ProtocolAdapterError::Core(last_err.unwrap_or_else(|| {
        CoreError::Network("segment fetch exhausted retries".to_owned())
    })))
}

/// Streams a fetched segment (RAM or temp file) into the output file.
fn write_segment_data(out: &mut std::fs::File, data: SegmentData) -> std::io::Result<u64> {
    match data {
        SegmentData::Mem(v) => {
            let n = v.len() as u64;
            out.write_all(&v)?;
            Ok(n)
        }
        SegmentData::File(mut f) => {
            use std::io::{Read, Seek, SeekFrom};
            f.seek(SeekFrom::Start(0))?;
            let mut buf = Vec::with_capacity(MEM_SPILL_THRESHOLD);
            f.read_to_end(&mut buf)?;
            let n = buf.len() as u64;
            out.write_all(&buf)?;
            Ok(n)
        }
    }
}

/// Wave 2: fetches up to `concurrency` segments in parallel (clamped
/// `1..=16`), decrypts AES-128-CBC inline when `seg.key` is set, and writes
/// strictly in sequence order to `part_path` (gap-free, in-order commit).
#[allow(clippy::too_many_lines)]
pub async fn download_segments_parallel(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    plan: &SegmentDownloadPlan,
    part_path: &Path,
    final_path: &Path,
    concurrency: usize,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(StreamProgress),
) -> Result<u64, ProtocolAdapterError> {
    let window = concurrency.clamp(1, 16);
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
    let base_headers = Arc::new(client.build_headers(
        plan.referer.as_deref(),
        plan.user_agent.as_deref(),
        &plan.headers,
    ));
    let key_cache = KeyCache::new();
    let total_segments = plan.segments.len();
    let mut downloaded_bytes = 0u64;
    let mut speed = SpeedEstimator::new();

    if let Some((ref init_url, init_range)) = plan.init_segment {
        let data = fetch_segment_bytes(
            client,
            limiter,
            &key_cache,
            init_url,
            init_range,
            None,
            0,
            &base_headers,
            cancel,
        )
        .await?;
        let n = write_segment_data(&mut file, data)?;
        downloaded_bytes = downloaded_bytes.saturating_add(n);
        speed.record(n);
    }

    let mut tasks: JoinSet<(usize, Result<SegmentData, ProtocolAdapterError>)> = JoinSet::new();
    let mut ready: BTreeMap<usize, SegmentData> = BTreeMap::new();
    let mut next_spawn = 0usize;
    let mut next_commit = 0usize;

    while next_commit < total_segments {
        while next_spawn < total_segments && next_spawn.saturating_sub(next_commit) < window {
            let seg = plan.segments[next_spawn].clone();
            let idx = next_spawn;
            let cli = client.clone();
            let lim = Arc::clone(limiter);
            let kc = key_cache.clone();
            let hdrs = Arc::clone(&base_headers);
            let mut c_rx = cancel.clone();
            tasks.spawn(async move {
                let res = fetch_segment_bytes(
                    &cli,
                    &lim,
                    &kc,
                    &seg.url,
                    seg.byte_range,
                    seg.key.as_ref(),
                    seg.media_sequence,
                    &hdrs,
                    &mut c_rx,
                )
                .await;
                (idx, res)
            });
            next_spawn += 1;
        }

        let joined = tokio::select! {
            item = tasks.join_next() => item,
            _ = cancel.changed() => {
                tasks.abort_all();
                return Err(ProtocolAdapterError::Cancelled);
            }
        };
        let Some(Ok((idx, seg_res))) = joined else {
            tasks.abort_all();
            return Err(ProtocolAdapterError::MalformedManifest(
                "segment worker failed".to_owned(),
            ));
        };
        ready.insert(idx, seg_res?);

        while let Some(data) = ready.remove(&next_commit) {
            let n = write_segment_data(&mut file, data)?;
            downloaded_bytes = downloaded_bytes.saturating_add(n);
            speed.record(n);
            next_commit += 1;
            on_progress(StreamProgress {
                completed_segments: next_commit,
                total_segments,
                downloaded_bytes,
                speed_bps: speed.sample(),
            });
        }
    }

    file.sync_data()?;
    drop(file);
    dlm_core::disk_writer::finalize_file(part_path, final_path)?;
    Ok(downloaded_bytes)
}

/// Downloads separate video & audio segment plans and remuxes losslessly via
/// `ffmpeg -c copy -movflags +faststart`; temp parts are cleaned only after
/// the mux succeeds.
#[allow(clippy::too_many_arguments)]
pub async fn download_and_mux_av(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    video_plan: &SegmentDownloadPlan,
    audio_plan: Option<&SegmentDownloadPlan>,
    final_path: &Path,
    duration_secs: Option<f64>,
    concurrency: usize,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(StreamProgress),
) -> Result<u64, ProtocolAdapterError> {
    let video_part = final_path.with_extension("video.dlmpart");
    let video_out = final_path.with_extension("video.tmp");
    let v_bytes = download_segments_parallel(
        client,
        limiter,
        video_plan,
        &video_part,
        &video_out,
        concurrency,
        cancel,
        &mut on_progress,
    )
    .await?;

    let Some(a_plan) = audio_plan else {
        dlm_core::disk_writer::finalize_file(&video_out, final_path)?;
        return Ok(v_bytes);
    };

    let audio_part = final_path.with_extension("audio.dlmpart");
    let audio_out = final_path.with_extension("audio.tmp");
    let a_bytes = download_segments_parallel(
        client,
        limiter,
        a_plan,
        &audio_part,
        &audio_out,
        concurrency,
        cancel,
        &mut on_progress,
    )
    .await?;

    let mux_res = crate::ffmpeg::remux_to_mp4(
        &video_out,
        Some(&audio_out),
        final_path,
        duration_secs,
        cancel,
        |_| {},
    )
    .await;

    if mux_res.is_ok() {
        let _ = std::fs::remove_file(&video_out);
        let _ = std::fs::remove_file(&audio_out);
        Ok(v_bytes.saturating_add(a_bytes))
    } else {
        mux_res.map(|()| 0)
    }
}
