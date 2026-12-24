//! Detects login walls, expired signed URLs, and Cloudflare/bot HTML challenges
//! so DLM surfaces `NeedsBrowserAuth` instead of saving HTML garbage as `game.iso`.

use crate::filename::file_extension_lower;
use reqwest::StatusCode;
use reqwest::header::HeaderMap;

const NON_HTML_EXTS: &[&str] = &[
    "zip",
    "rar",
    "7z",
    "tar",
    "gz",
    "bz2",
    "xz",
    "zst",
    "tar.gz",
    "tar.bz2",
    "tar.xz",
    "tar.zst",
    "exe",
    "msi",
    "dmg",
    "pkg",
    "deb",
    "rpm",
    "appimage",
    "apk",
    "iso",
    "img",
    "bin",
    "mp4",
    "mkv",
    "webm",
    "avi",
    "mov",
    "flv",
    "mp3",
    "flac",
    "wav",
    "ogg",
    "m4a",
    "opus",
    "pdf",
    "epub",
    "docx",
    "xlsx",
    "pptx",
    "gguf",
    "safetensors",
    "onnx",
    "pt",
    "pth",
];

pub fn check_needs_browser_auth(
    status: StatusCode,
    headers: &HeaderMap,
    expected_filename: &str,
) -> Option<String> {
    if matches!(
        status,
        StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::PROXY_AUTHENTICATION_REQUIRED
    ) {
        return Some(format!("HTTP {} authorization required", status.as_u16()));
    }

    if headers.contains_key("cf-mitigated") {
        return Some("bot challenge detected (cf-mitigated)".to_owned());
    }

    let is_html = headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let low = ct.to_ascii_lowercase();
            low.contains("text/html") || low.contains("application/xhtml+xml")
        });

    if is_html {
        if let Some(ext) = file_extension_lower(expected_filename) {
            if NON_HTML_EXTS.contains(&ext.as_str()) {
                return Some(format!(
                    "expected '.{ext}' file but server returned HTML (login/challenge page)"
                ));
            }
        }
    }

    None
}
