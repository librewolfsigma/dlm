//! Safe, shell-free `yt-dlp` media probe & download adapter.
//! - Always passes `--no-exec`, `--no-exec-before-download`, and `--` before URLs.
//! - Cookies are written ONLY to a `0600` temp file deleted automatically on drop.
//! - Strict allowlist for format selectors + `%` escaping for output filenames.

use crate::error::ProtocolAdapterError;
use crate::limits::{MAX_PROGRESS_LINE_BYTES, MAX_STDERR_TAIL_BYTES, MAX_YTDLP_JSON_BYTES};
use crate::subprocess::{TailBuffer, find_tool, safe_command};
use serde::Deserialize;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct MediaFormat {
    pub format_id: String,
    pub ext: String,
    pub height: Option<u32>,
    pub filesize: Option<u64>,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MediaInfo {
    pub title: String,
    pub duration_secs: Option<f64>,
    pub formats: Vec<MediaFormat>,
}

#[derive(Debug, Clone, Copy)]
pub struct YtdlpProgress {
    pub downloaded_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    pub speed_bps: Option<u64>,
    pub eta_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct YtdlpDownloadArgs {
    pub url: String,
    pub format_selector: String,
    pub output_dir: std::path::PathBuf,
    pub fixed_filename: Option<String>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub netscape_cookies: Option<String>,
    /// Credential-free proxy endpoint forwarded as `--proxy` (Wave 1).
    pub proxy_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawInfo {
    title: Option<String>,
    duration: Option<f64>,
    #[serde(default)]
    formats: Vec<RawFormat>,
}

#[derive(Debug, Deserialize)]
struct RawFormat {
    format_id: Option<String>,
    ext: Option<String>,
    height: Option<u32>,
    filesize: Option<u64>,
    filesize_approx: Option<u64>,
    vcodec: Option<String>,
    acodec: Option<String>,
}

/// Reads one `\n`-terminated line into `out` capped at `max_bytes`.
/// If the line is longer, the remainder is drained to the newline WITHOUT
/// allocating a single extra byte, so a malicious process emitting a 500 MB
/// line with no newline can never balloon RSS.
pub(crate) async fn read_line_capped<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<usize> {
    out.clear();
    let mut total = 0usize;
    let mut truncated = false;
    loop {
        let avail = reader.fill_buf().await?;
        if avail.is_empty() {
            return Ok(total);
        }
        let nl = avail.iter().position(|&b| b == b'\n');
        let take = nl.map_or(avail.len(), |i| i + 1);
        if !truncated {
            let room = max_bytes.saturating_sub(out.len());
            if take <= room {
                out.extend_from_slice(&avail[..take]);
            } else {
                out.extend_from_slice(&avail[..room]);
                truncated = true;
            }
        }
        reader.consume(take);
        total = total.saturating_add(take);
        if nl.is_some() {
            return Ok(total);
        }
    }
}

pub fn validate_media_url(url: &str) -> Result<(), ProtocolAdapterError> {
    let trimmed = url.trim();
    if trimmed.is_empty() || trimmed.len() > 8192 {
        return Err(ProtocolAdapterError::UnsafeUrl(
            "invalid URL length".to_owned(),
        ));
    }
    let low = trimmed.to_ascii_lowercase();
    if !low.starts_with("http://") && !low.starts_with("https://") {
        return Err(ProtocolAdapterError::UnsafeUrl(
            "only http:// and https:// URLs are allowed".to_owned(),
        ));
    }
    Ok(())
}

pub fn validate_format_selector(fmt: &str) -> Result<(), ProtocolAdapterError> {
    if fmt.is_empty() || fmt.len() > 128 || fmt.starts_with('-') {
        return Err(ProtocolAdapterError::InvalidFormatSelector(fmt.to_owned()));
    }
    if !fmt.chars().all(|c| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                '_' | '+' | '/' | '-' | '[' | ']' | '=' | '<' | '>' | ',' | '.'
            )
    }) {
        return Err(ProtocolAdapterError::InvalidFormatSelector(fmt.to_owned()));
    }
    Ok(())
}

pub async fn probe_media(
    url: &str,
    referer: Option<&str>,
    user_agent: Option<&str>,
    netscape_cookies: Option<&str>,
) -> Result<MediaInfo, ProtocolAdapterError> {
    validate_media_url(url)?;
    let exe = find_tool("yt-dlp")
        .ok_or_else(|| ProtocolAdapterError::ToolNotFound("yt-dlp".to_owned()))?;
    let cookie_file = write_temp_cookies(netscape_cookies)?;

    let mut cmd = safe_command(&exe);
    cmd.args([
        "--dump-single-json",
        "--no-playlist",
        "--no-warnings",
        "--skip-download",
        "--no-exec",
        "--no-exec-before-download",
    ]);
    // Hand yt-dlp the same ffmpeg binary the daemon found on PATH/bundled dir.
    if let Some(ff) = find_tool("ffmpeg") {
        cmd.arg("--ffmpeg-location").arg(ff);
    }
    if let Some(cf) = &cookie_file {
        cmd.arg("--cookies").arg(cf.path());
    }
    if let Some(r) = referer.filter(|s| !s.is_empty()) {
        cmd.arg("--referer").arg(r);
    }
    if let Some(ua) = user_agent.filter(|s| !s.is_empty()) {
        cmd.arg("--user-agent").arg(ua);
    }
    cmd.arg("--").arg(url);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ProtocolAdapterError::ProcessFailed {
            tool: "yt-dlp",
            code: None,
            detail: "missing stdout pipe".to_owned(),
        })?;
    let stderr = child.stderr.take();

    let read_fut = read_capped(stdout, MAX_YTDLP_JSON_BYTES);
    let err_fut = async move {
        let mut tail = TailBuffer::new(MAX_STDERR_TAIL_BYTES);
        if let Some(mut se) = stderr {
            let mut buf = [0u8; 4096];
            while let Ok(n) = se.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                tail.push(&buf[..n]);
            }
        }
        tail.into_lossy_string()
    };

    // Boxed so the combined reader/stderr/wait future stays off the stack
    // (clippy::large_futures) — the heap allocation happens once per probe.
    let (out_bytes, err_tail, status) = tokio::time::timeout(
        Duration::from_secs(45),
        Box::pin(async {
            let (o, e) = tokio::join!(read_fut, err_fut);
            let st = child.wait().await;
            (o, e, st)
        }),
    )
    .await
    .map_err(|_| ProtocolAdapterError::Timeout)?;

    let status = status?;
    if !status.success() {
        return Err(ProtocolAdapterError::ProcessFailed {
            tool: "yt-dlp",
            code: status.code(),
            detail: err_tail,
        });
    }
    let bytes = out_bytes?;
    let raw: RawInfo = serde_json::from_slice(&bytes)
        .map_err(|e| ProtocolAdapterError::MalformedManifest(format!("bad yt-dlp JSON: {e}")))?;
    let formats = raw
        .formats
        .into_iter()
        .filter_map(|f| {
            Some(MediaFormat {
                format_id: f.format_id?,
                ext: f.ext.unwrap_or_default(),
                height: f.height,
                filesize: f.filesize.or(f.filesize_approx),
                vcodec: f.vcodec,
                acodec: f.acodec,
            })
        })
        .collect();
    Ok(MediaInfo {
        title: raw.title.unwrap_or_else(|| "media".to_owned()),
        duration_secs: raw.duration,
        formats,
    })
}

#[allow(clippy::too_many_lines)]
pub async fn download_media(
    args: &YtdlpDownloadArgs,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(YtdlpProgress),
) -> Result<(), ProtocolAdapterError> {
    validate_media_url(&args.url)?;
    validate_format_selector(&args.format_selector)?;
    let exe = find_tool("yt-dlp")
        .ok_or_else(|| ProtocolAdapterError::ToolNotFound("yt-dlp".to_owned()))?;
    let cookie_file = write_temp_cookies(args.netscape_cookies.as_deref())?;
    std::fs::create_dir_all(&args.output_dir)?;

    let mut cmd = safe_command(&exe);
    cmd.args([
        "--newline",
        "--no-colors",
        "--no-playlist",
        "--no-exec",
        "--no-exec-before-download",
        "--progress-delta",
        "0.25",
        "--progress-template",
        "download:SEAWAY|%(progress._percent_str)s|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|%(progress.speed)s|%(progress.eta)s",
        "-f",
    ])
    .arg(&args.format_selector)
    .arg("-P")
    .arg(&args.output_dir);

    let out_tmpl = match &args.fixed_filename {
        // Escape `%` so fixed filenames can never trigger yt-dlp template interpolation.
        Some(name) => name.replace('%', "%%"),
        None => "%(title).180B.%(ext)s".to_owned(),
    };
    cmd.arg("-o").arg(out_tmpl);

    // Merge helpers (webm -> mkv concat) need ffmpeg; forward ours explicitly
    // when it is not resolvable from yt-dlp's own PATH.
    if let Some(ff) = find_tool("ffmpeg") {
        cmd.arg("--ffmpeg-location").arg(ff);
    }
    if let Some(cf) = &cookie_file {
        cmd.arg("--cookies").arg(cf.path());
    }
    if let Some(r) = args.referer.as_deref().filter(|s| !s.is_empty()) {
        cmd.arg("--referer").arg(r);
    }
    if let Some(ua) = args.user_agent.as_deref().filter(|s| !s.is_empty()) {
        cmd.arg("--user-agent").arg(ua);
    }
    if let Some(p) = args.proxy_url.as_deref().filter(|s| !s.is_empty()) {
        cmd.arg("--proxy").arg(p);
    }
    cmd.arg("--").arg(&args.url);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ProtocolAdapterError::ProcessFailed {
            tool: "yt-dlp",
            code: None,
            detail: "missing stdout pipe".to_owned(),
        })?;
    let mut reader = BufReader::new(stdout);
    let mut stderr = child.stderr.take();
    let err_task = tokio::spawn(async move {
        let mut tail = TailBuffer::new(MAX_STDERR_TAIL_BYTES);
        if let Some(ref mut se) = stderr {
            let mut buf = [0u8; 4096];
            while let Ok(n) = se.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                tail.push(&buf[..n]);
            }
        }
        tail.into_lossy_string()
    });

    let mut line_buf = Vec::with_capacity(256);
    loop {
        let read_res = tokio::select! {
            res = read_line_capped(&mut reader, &mut line_buf, MAX_PROGRESS_LINE_BYTES) => res,
            _ = cancel.changed() => {
                let _ = child.kill().await;
                return Err(ProtocolAdapterError::Cancelled);
            }
        };
        let n = read_res?;
        if n == 0 {
            break;
        }
        if n <= MAX_PROGRESS_LINE_BYTES
            && let Ok(line) = std::str::from_utf8(&line_buf)
            && let Some(prog) = parse_progress_line(line.trim())
        {
            on_progress(prog);
        }
    }

    let status = child.wait().await?;
    let err_tail = err_task.await.unwrap_or_default();
    if !status.success() {
        return Err(ProtocolAdapterError::ProcessFailed {
            tool: "yt-dlp",
            code: status.code(),
            detail: err_tail,
        });
    }
    Ok(())
}

pub fn parse_progress_line(line: &str) -> Option<YtdlpProgress> {
    let rest = line.strip_prefix("SEAWAY|")?;
    let mut parts = rest.split('|');
    let _pct = parts.next()?;
    let dl = parse_opt_u64(parts.next()?);
    let total = parse_opt_u64(parts.next()?);
    let speed = parse_opt_u64(parts.next()?);
    let eta = parse_opt_u64(parts.next()?);
    Some(YtdlpProgress {
        downloaded_bytes: dl,
        total_bytes: total,
        speed_bps: speed,
        eta_seconds: eta,
    })
}

fn parse_opt_u64(s: &str) -> Option<u64> {
    let t = s.trim();
    if t.is_empty() || t == "NA" || t == "None" {
        return None;
    }
    let v = t.parse::<f64>().ok()?;
    (v.is_finite() && v >= 0.0).then_some(v as u64)
}

async fn read_capped<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    cap: usize,
) -> Result<Vec<u8>, ProtocolAdapterError> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(n) > cap {
            return Err(ProtocolAdapterError::ManifestTooLarge(cap));
        }
        out.extend_from_slice(&buf[..n]);
    }
}

fn write_temp_cookies(
    content: Option<&str>,
) -> Result<Option<NamedTempFile>, ProtocolAdapterError> {
    let Some(raw) = content.filter(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };
    let mut builder = tempfile::Builder::new();
    builder.prefix("dlm-ck-").suffix(".txt");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o600));
    }
    let mut f = builder.tempfile()?;
    f.write_all(raw.as_bytes())?;
    f.flush()?;
    Ok(Some(f))
}

#[allow(dead_code)]
fn _check_path_used(_: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_format_and_parses_progress() {
        assert!(validate_format_selector("bestvideo[height<=1080]+bestaudio/best").is_ok());
        assert!(validate_format_selector("--exec=id").is_err());
        assert!(validate_format_selector("best;rm -rf /").is_err());

        let p = parse_progress_line("SEAWAY| 42.3%|1048576|2478900|524288.5|3");
        assert_eq!(
            p.map(|x| (
                x.downloaded_bytes,
                x.total_bytes,
                x.speed_bps,
                x.eta_seconds
            )),
            Some((Some(1_048_576), Some(2_478_900), Some(524_288), Some(3)))
        );
    }

    #[tokio::test]
    async fn read_line_capped_truncates_without_allocating() {
        let huge_line = vec![b'x'; 64 * 1024];
        let mut stream = Vec::new();
        stream.extend_from_slice(&huge_line);
        stream.push(b'\n');
        stream.extend_from_slice(b"SEAWAY| 1%|10|20|30|4\n");
        let mut cur = std::io::Cursor::new(stream);
        let mut out = Vec::new();
        let n = read_line_capped(&mut cur, &mut out, MAX_PROGRESS_LINE_BYTES)
            .await
            .unwrap_or_default();
        // First (huge) line is fully consumed but stored capped.
        assert_eq!(n, 64 * 1024 + 1);
        assert_eq!(out.len(), MAX_PROGRESS_LINE_BYTES);
        // Second line parses fine afterwards.
        let n2 = read_line_capped(&mut cur, &mut out, MAX_PROGRESS_LINE_BYTES)
            .await
            .unwrap_or_default();
        assert!(n2 < MAX_PROGRESS_LINE_BYTES);
        let line = std::str::from_utf8(&out).unwrap_or_default();
        assert_eq!(line.trim(), "SEAWAY| 1%|10|20|30|4");
    }
}
