//! Safe, shell-free `ffmpeg` remux & concat runner with bounded `-progress pipe:1` parsing.

use crate::error::ProtocolAdapterError;
use crate::limits::{MAX_PROGRESS_LINE_BYTES, MAX_STDERR_TAIL_BYTES};
use crate::subprocess::{TailBuffer, find_tool, safe_command};
use std::path::Path;
use std::process::Stdio;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::sync::watch;

/// Remuxes a video file (plus optional separate audio track) into faststart `.mp4` without re-encoding.
pub async fn remux_to_mp4(
    input_video: &Path,
    input_audio: Option<&Path>,
    output_path: &Path,
    total_duration_secs: Option<f64>,
    cancel: &mut watch::Receiver<bool>,
    mut on_progress: impl FnMut(f64),
) -> Result<(), ProtocolAdapterError> {
    let exe = find_tool("ffmpeg")
        .ok_or_else(|| ProtocolAdapterError::ToolNotFound("ffmpeg".to_owned()))?;
    let mut cmd = safe_command(&exe);
    cmd.args([
        "-hide_banner",
        "-nostdin",
        "-y",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-i",
    ])
    .arg(input_video);
    if let Some(audio) = input_audio {
        cmd.arg("-i").arg(audio);
    }
    cmd.args(["-c", "copy", "-movflags", "+faststart"])
        .arg(output_path);
    run_ffmpeg_progress(cmd, total_duration_secs, cancel, &mut on_progress).await
}

/// Formats a safe `ffconcat version 1.0` file list rejecting newlines/NULs.
pub fn build_ffconcat_list(paths: &[&Path]) -> Result<String, ProtocolAdapterError> {
    let mut out = String::from("ffconcat version 1.0\n");
    for p in paths {
        let s = p.to_string_lossy();
        if s.contains(['\n', '\r', '\0']) {
            return Err(ProtocolAdapterError::UnsafeUrl(
                "control char in concat path".to_owned(),
            ));
        }
        let escaped = s.replace('\'', "'\\''");
        out.push_str("file '");
        out.push_str(&escaped);
        out.push_str("'\n");
    }
    Ok(out)
}

async fn run_ffmpeg_progress(
    mut cmd: tokio::process::Command,
    total_duration_secs: Option<f64>,
    cancel: &mut watch::Receiver<bool>,
    on_progress: &mut impl FnMut(f64),
) -> Result<(), ProtocolAdapterError> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ProtocolAdapterError::ProcessFailed {
            tool: "ffmpeg",
            code: None,
            detail: "missing stdout pipe".to_owned(),
        })?;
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

    let mut reader = BufReader::new(stdout);
    let mut line_buf = Vec::with_capacity(128);
    loop {
        line_buf.clear();
        let res = tokio::select! {
            r = crate::ytdlp::read_line_capped(&mut reader, &mut line_buf, MAX_PROGRESS_LINE_BYTES) => r,
            _ = cancel.changed() => {
                let _ = child.kill().await;
                return Err(ProtocolAdapterError::Cancelled);
            }
        };
        let n = res?;
        if n == 0 {
            break;
        }
        if let Some(total) = total_duration_secs.filter(|&d| d > 0.0)
            && line_buf.len() <= MAX_PROGRESS_LINE_BYTES
            && let Ok(line) = std::str::from_utf8(&line_buf)
            && let Some(us_str) = line.trim().strip_prefix("out_time_us=")
            && let Ok(us) = us_str.parse::<u64>()
        {
            let ratio = ((us as f64 / 1_000_000.0) / total).clamp(0.0, 1.0);
            on_progress(ratio);
        }
    }

    let status = child.wait().await?;
    let err_tail = err_task.await.unwrap_or_default();
    if !status.success() {
        return Err(ProtocolAdapterError::ProcessFailed {
            tool: "ffmpeg",
            code: status.code(),
            detail: err_tail,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_single_quotes_and_rejects_newlines() {
        let p1 = Path::new("/tmp/o'reilly.ts");
        let list = build_ffconcat_list(&[p1]);
        assert!(list.is_ok_and(|s| s.contains("o'\\''reilly.ts")));
        assert!(build_ffconcat_list(&[Path::new("/tmp/a\nb.ts")]).is_err());
    }
}
