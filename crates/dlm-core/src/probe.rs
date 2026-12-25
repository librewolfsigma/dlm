//! Safe URL probing, RFC 9110 `Content-Range` parsing, and strong `ETag` checks.

use crate::auth_detect::check_needs_browser_auth;
use crate::error::CoreError;
use crate::filename::{filename_from_url, parse_content_disposition, sanitize_filename};
use crate::http_client::HttpClient;
use dlm_proto::{HeaderEntry, ProbeResult};
use reqwest::Method;
use reqwest::StatusCode;
use reqwest::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG,
    HeaderMap, HeaderValue, LAST_MODIFIED, RANGE,
};

#[derive(Debug, Clone)]
pub struct ProbeOutcome {
    pub final_url: String,
    pub suggested_filename: String,
    pub total_bytes: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub etag_is_strong: bool,
    pub last_modified: Option<String>,
    pub mime_type: Option<String>,
    pub needs_browser_auth: bool,
    pub auth_reason: Option<String>,
    pub http_status: u16,
}

impl ProbeOutcome {
    pub fn to_proto(&self) -> ProbeResult {
        ProbeResult {
            final_url: self.final_url.clone(),
            suggested_filename: self.suggested_filename.clone(),
            total_bytes: self.total_bytes,
            supports_ranges: self.supports_ranges,
            etag: self.etag.clone(),
            etag_is_strong: self.etag_is_strong,
            last_modified: self.last_modified.clone(),
            mime_type: self.mime_type.clone(),
            needs_browser_auth: self.needs_browser_auth,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedContentRange {
    pub start: u64,
    /// Exclusive end byte (`inclusive_end + 1`).
    pub end_exclusive: u64,
    pub total: Option<u64>,
}

/// Parses RFC 9110 §14.4 `Content-Range: bytes START-END/TOTAL` (or `/*`).
pub fn parse_content_range(raw: &str) -> Option<ParsedContentRange> {
    let rest = raw.trim().strip_prefix("bytes ")?;
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start: u64 = start_s.trim().parse().ok()?;
    let end_inclusive: u64 = end_s.trim().parse().ok()?;
    if end_inclusive < start {
        return None;
    }
    let end_exclusive = end_inclusive.checked_add(1)?;
    let total = if total_part.trim() == "*" {
        None
    } else {
        let t: u64 = total_part.trim().parse().ok()?;
        if end_exclusive > t {
            return None;
        }
        Some(t)
    };
    Some(ParsedContentRange {
        start,
        end_exclusive,
        total,
    })
}

/// RFC 9110 §8.8.3: weak `ETags` start with `W/` and MUST NOT be used in `If-Range`.
pub fn is_strong_etag(etag: &str) -> bool {
    let t = etag.trim();
    t.starts_with('"') && !t.starts_with("W/") && t.ends_with('"') && t.len() >= 2
}

/// Probes using `GET` with `Range: bytes=0-0` first (works even on CDNs that block `HEAD`
/// or omit `Accept-Ranges` on `HEAD`), falling back cleanly if the server returns `200`/`416`.
pub async fn probe_url(
    client: &HttpClient,
    raw_url: &str,
    referer: Option<&str>,
    user_agent: Option<&str>,
    custom_headers: &[HeaderEntry],
    filename_hint: Option<&str>,
) -> Result<ProbeOutcome, CoreError> {
    let url = HttpClient::validate_url(raw_url)?;
    let base_headers = client.build_headers(referer, user_agent, custom_headers);

    let mut range_hdr = HeaderMap::new();
    range_hdr.insert(RANGE, HeaderValue::from_static("bytes=0-0"));

    let redirected = client
        .send_following_redirects(Method::GET, url, &base_headers, &range_hdr)
        .await?;
    let status = redirected.response.status();
    let headers = redirected.response.headers().clone();
    let final_url = redirected.final_url.clone();

    let (supports_ranges, total_bytes) = if status == StatusCode::PARTIAL_CONTENT {
        let parsed = headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range);
        match parsed {
            Some(cr) => (true, cr.total),
            None => (false, None),
        }
    } else if status == StatusCode::OK {
        let len = headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let accept = headers
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("bytes"));
        (accept && len.is_some(), len)
    } else if status == StatusCode::RANGE_NOT_SATISFIABLE {
        // `bytes */0` means a 0-byte file (ranges moot); `bytes */N` with
        // N > 0 means the server could not satisfy even `bytes=0-0`, so it
        // does not really support byte ranges.
        let cr_total = headers
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().strip_prefix("bytes */"))
            .and_then(|s| s.trim().parse::<u64>().ok());
        (cr_total.is_some_and(|n| n == 0), cr_total)
    } else {
        (false, None)
    };

    // Drop body immediately so server stops streaming full 200 OK payload.
    drop(redirected.response);

    let cd_name = headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_disposition);
    let url_name = filename_from_url(&final_url);
    let raw_name = filename_hint
        .filter(|s| !s.trim().is_empty())
        .map(ToOwned::to_owned)
        .or(cd_name)
        .or(url_name)
        .unwrap_or_else(|| "download".to_owned());
    let suggested_filename = sanitize_filename(&raw_name);

    let etag = headers
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned());
    let etag_is_strong = etag.as_deref().is_some_and(is_strong_etag);
    let last_modified = headers
        .get(LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned());
    let mime_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_owned());

    let auth_reason = check_needs_browser_auth(status, &headers, &suggested_filename);
    let needs_browser_auth = auth_reason.is_some();

    if !needs_browser_auth
        && !matches!(
            status,
            StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE
        )
    {
        return Err(CoreError::HttpStatus(status.as_u16()));
    }

    Ok(ProbeOutcome {
        final_url: final_url.into(),
        suggested_filename,
        total_bytes,
        supports_ranges,
        etag,
        etag_is_strong,
        last_modified,
        mime_type,
        needs_browser_auth,
        auth_reason,
        http_status: status.as_u16(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_range() {
        let r = parse_content_range("bytes 0-99/1000");
        assert_eq!(
            r,
            Some(ParsedContentRange {
                start: 0,
                end_exclusive: 100,
                total: Some(1000)
            })
        );
        assert!(parse_content_range("bytes 100-50/1000").is_none());
        assert!(parse_content_range("bytes 0-1000/1000").is_none());
        assert!(parse_content_range("items 0-1/10").is_none());
    }

    #[test]
    fn rejects_weak_etag_for_if_range() {
        assert!(is_strong_etag("\"abc123\""));
        assert!(!is_strong_etag("W/\"abc123\""));
    }
}
