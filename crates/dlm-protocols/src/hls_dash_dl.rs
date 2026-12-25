//! Bounded HLS/DASH segment fetchers: the sequential low-RAM streamer plus
//! the Wave 2 sliding-window parallel runner (AES-128-CBC decrypt + 8 MiB
//! `NamedTempFile` spill + strict in-order commit) and auto `ffmpeg` A/V mux.

use crate::error::ProtocolAdapterError;
use crate::hls::{ByteRange, HlsSegment};
use crate::hls_decrypt::{HlsKey, KeyCache, decrypt_aes128_cbc, iv_for_segment};
use crate::limits::MAX_SINGLE_SEGMENT_BYTES;
use bytes::Bytes;
use dlm_core::HostPolicyRegistry;
use dlm_core::error::CoreError;
use dlm_core::http_client::{HttpClient, map_reqwest_err};
use dlm_core::limiter::SpeedLimiter;
use dlm_core::retry::{backoff_delay, parse_retry_after};
use dlm_core::speed::SpeedEstimator;
use dlm_proto::HeaderEntry;
use reqwest::Method;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_RANGE, HeaderMap, HeaderValue, RANGE};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Buffered segments larger than this spill to a `NamedTempFile` so a huge
/// segment window can never spike RAM.
const MEM_SPILL_THRESHOLD: usize = 8 * 1024 * 1024;

/// Maximum silence tolerated on a segment socket before the read is treated
/// as stalled (wedged connection) rather than a slow one.
const READ_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Sleeps for `dur`, aborting immediately when the job is cancelled.
async fn sleep_cancellable(
    dur: Duration,
    cancel: &mut watch::Receiver<bool>,
) -> Result<(), ProtocolAdapterError> {
    tokio::select! {
        () = tokio::time::sleep(dur) => Ok(()),
        _ = cancel.changed() => Err(ProtocolAdapterError::Cancelled),
    }
}

/// Reads the next body chunk with a hard stall timeout so a wedged socket can
/// never hang a segment worker forever.
enum ChunkOutcome {
    Chunk(Bytes),
    End,
    Stalled,
    Err(CoreError),
}

async fn next_chunk(resp: &mut reqwest::Response) -> ChunkOutcome {
    match tokio::time::timeout(READ_STALL_TIMEOUT, resp.chunk()).await {
        Err(_elapsed) => ChunkOutcome::Stalled,
        Ok(Err(e)) => ChunkOutcome::Err(map_reqwest_err(&e)),
        Ok(Ok(None)) => ChunkOutcome::End,
        Ok(Ok(Some(c))) => ChunkOutcome::Chunk(c),
    }
}

/// Strict `206` + `Content-Range` verification for ranged segment requests:
/// a server that ignores `Range` (plain `200`) or answers a different window
/// must be rejected instead of silently corrupting the output stream.
fn verify_partial_response(
    status: StatusCode,
    headers: &HeaderMap,
    br: ByteRange,
) -> Result<(), CoreError> {
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(CoreError::RangeNotSupported(format!(
            "segment range request returned HTTP {}",
            status.as_u16()
        )));
    }
    let cr_raw = headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| CoreError::RangeNotSupported("missing Content-Range".to_owned()))?;
    let cr = dlm_core::probe::parse_content_range(cr_raw)
        .ok_or_else(|| CoreError::RangeNotSupported(format!("invalid Content-Range: {cr_raw}")))?;
    if cr.start != br.start || cr.end_exclusive < br.end_exclusive {
        return Err(CoreError::RangeNotSupported(
            "Content-Range mismatch for segment".to_owned(),
        ));
    }
    Ok(())
}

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
    host_policy: &HostPolicyRegistry,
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
            host_policy,
            init_url,
            init_range,
            1,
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
            host_policy,
            &seg.url,
            seg.byte_range,
            1,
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

#[allow(clippy::too_many_arguments)]
async fn fetch_one_segment(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    host_policy: &HostPolicyRegistry,
    raw_url: &str,
    range: Option<ByteRange>,
    current_cap: u8,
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
                sleep_cancellable(backoff_delay(attempt, None), cancel).await?;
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
        if status.as_u16() == 429 || status.as_u16() == 503 {
            let wait = parse_retry_after(resp.headers());
            if let Some(host) = url.host_str() {
                host_policy.record_rate_limit(host, current_cap);
            }
            let err = CoreError::HttpStatus(status.as_u16());
            if attempt < 4 {
                last_err = Some(err);
                sleep_cancellable(backoff_delay(attempt, wait), cancel).await?;
                continue;
            }
            return Err(err.into());
        }
        if !status.is_success() {
            let err = CoreError::HttpStatus(status.as_u16());
            if err.is_retryable() && attempt < 4 {
                last_err = Some(err);
                sleep_cancellable(backoff_delay(attempt, None), cancel).await?;
                continue;
            }
            return Err(err.into());
        }
        if let Some(br) = range {
            verify_partial_response(status, resp.headers(), br)?;
        }

        let mut seg_bytes = 0u64;
        loop {
            if *cancel.borrow() {
                return Err(ProtocolAdapterError::Cancelled);
            }
            match next_chunk(&mut resp).await {
                ChunkOutcome::Chunk(chunk) => {
                    seg_bytes = seg_bytes.saturating_add(chunk.len() as u64);
                    if seg_bytes > MAX_SINGLE_SEGMENT_BYTES {
                        return Err(ProtocolAdapterError::MalformedManifest(format!(
                            "segment exceeded {MAX_SINGLE_SEGMENT_BYTES} bytes"
                        )));
                    }
                    limiter.acquire(chunk.len(), cancel).await;
                    out_file.write_all(&chunk)?;
                }
                ChunkOutcome::End => break,
                ChunkOutcome::Err(e) => return Err(e.into()),
                // A wedged socket cannot be retried mid-stream here: the
                // partially written bytes already landed in the shared part
                // file, so a stall must fail the stream instead of corrupting it.
                ChunkOutcome::Stalled => {
                    return Err(ProtocolAdapterError::Core(CoreError::Network(
                        "segment read stalled".to_owned(),
                    )));
                }
            }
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
/// Unencrypted segments spill **incrementally during the chunk loop** so RAM
/// never holds more than the threshold; encrypted segments must be fully
/// buffered before decryption (HLS media segments with AES keys are small and
/// are hard-capped by `MAX_SINGLE_SEGMENT_BYTES`).
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn fetch_segment_bytes(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    key_cache: &KeyCache,
    raw_url: &str,
    range: Option<ByteRange>,
    key: Option<&HlsKey>,
    media_sequence: u64,
    base_headers: &Arc<HeaderMap>,
    host_policy: &HostPolicyRegistry,
    current_cap: u8,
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
    'attempt: for attempt in 0..=4u32 {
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
                sleep_cancellable(backoff_delay(attempt, None), cancel).await?;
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
        if status.as_u16() == 429 || status.as_u16() == 503 {
            let wait = parse_retry_after(resp.headers());
            if let Some(host) = url.host_str() {
                host_policy.record_rate_limit(host, current_cap);
            }
            let err = CoreError::HttpStatus(status.as_u16());
            if attempt < 4 {
                last_err = Some(err);
                sleep_cancellable(backoff_delay(attempt, wait), cancel).await?;
                continue;
            }
            return Err(err.into());
        }
        if !status.is_success() {
            let err = CoreError::HttpStatus(status.as_u16());
            if err.is_retryable() && attempt < 4 {
                last_err = Some(err);
                sleep_cancellable(backoff_delay(attempt, None), cancel).await?;
                continue;
            }
            return Err(err.into());
        }
        if let Some(br) = range {
            verify_partial_response(status, resp.headers(), br)?;
        }

        buf.clear();
        let mut seg_bytes = 0u64;
        let mut spill: Option<tempfile::NamedTempFile> = None;
        let mut stalled = false;
        loop {
            if *cancel.borrow() {
                return Err(ProtocolAdapterError::Cancelled);
            }
            match next_chunk(&mut resp).await {
                ChunkOutcome::Chunk(chunk) => {
                    seg_bytes = seg_bytes.saturating_add(chunk.len() as u64);
                    if seg_bytes > MAX_SINGLE_SEGMENT_BYTES {
                        return Err(ProtocolAdapterError::MalformedManifest(format!(
                            "segment exceeded {MAX_SINGLE_SEGMENT_BYTES} bytes"
                        )));
                    }
                    limiter.acquire(chunk.len(), cancel).await;
                    if let Some(f) = &mut spill {
                        f.write_all(&chunk)?;
                    } else {
                        buf.extend_from_slice(&chunk);
                        // Incremental spill: as soon as the buffer crosses
                        // the threshold (and no post-download decryption
                        // is pending), flush it to disk and stream the
                        // rest of the body straight into the temp file.
                        if buf.len() > MEM_SPILL_THRESHOLD && key.is_none() {
                            let mut f = tempfile::NamedTempFile::new()?;
                            f.write_all(&buf)?;
                            buf.clear();
                            spill = Some(f);
                        }
                    }
                }
                ChunkOutcome::End => break,
                ChunkOutcome::Err(e) => return Err(e.into()),
                // The whole segment is re-requested on retry, so a stall can
                // safely fall back to the bounded retry loop.
                ChunkOutcome::Stalled => {
                    stalled = true;
                    break;
                }
            }
        }
        if stalled {
            let stall_err = CoreError::Network("segment read stalled".to_owned());
            if attempt < 4 {
                last_err = Some(stall_err);
                sleep_cancellable(backoff_delay(attempt, None), cancel).await?;
                continue 'attempt;
            }
            return Err(ProtocolAdapterError::Core(stall_err));
        }

        if let Some(f) = spill {
            // Best-effort durability: the spill file is read back by this
            // process only, so a failed flush is harmless.
            let _ = f.as_file().sync_data();
            return Ok(SegmentData::File(f));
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
        SegmentData::Mem(bytes) => {
            out.write_all(&bytes)?;
            Ok(bytes.len() as u64)
        }
        SegmentData::File(mut tmp) => {
            use std::io::{Seek, SeekFrom};
            tmp.seek(SeekFrom::Start(0))?;
            std::io::copy(tmp.as_file_mut(), out)
        }
    }
}

/// Wave 2: fetches up to `concurrency` segments in parallel (clamped
/// `1..=16`), decrypts AES-128-CBC inline when `seg.key` is set, and writes
/// strictly in sequence order to `part_path` (gap-free, in-order commit).
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub async fn download_segments_parallel(
    client: &HttpClient,
    limiter: &Arc<SpeedLimiter>,
    host_policy: &HostPolicyRegistry,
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
            host_policy,
            window as u8,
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
            let hp = host_policy.clone();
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
                    &hp,
                    window as u8,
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
    host_policy: &HostPolicyRegistry,
    video_plan: &SegmentDownloadPlan,
    audio_plan: Option<&SegmentDownloadPlan>,
    final_path: &Path,
    duration_secs: Option<f64>,
    concurrency: usize,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(StreamProgress),
) -> Result<u64, ProtocolAdapterError> {
    // Collision-free temp names derived from the FULL final path: with_extension
    // can collide when two variants of the same base name are downloaded.
    let base = final_path.display();
    let video_part = std::path::PathBuf::from(format!("{base}.video.dlmpart"));
    let video_out = std::path::PathBuf::from(format!("{base}.video.tmp"));
    let v_bytes = download_segments_parallel(
        client,
        limiter,
        host_policy,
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

    let audio_part = std::path::PathBuf::from(format!("{base}.audio.dlmpart"));
    let audio_out = std::path::PathBuf::from(format!("{base}.audio.tmp"));
    let a_bytes = download_segments_parallel(
        client,
        limiter,
        host_policy,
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
