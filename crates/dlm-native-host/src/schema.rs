//! Strict inbound/outbound JSON schemas for the MV3 browser extension.

use dlm_proto::{AddJobRequest, HeaderEntry};
use serde::{Deserialize, Serialize};

const MAX_HEADERS: usize = 32;
const MAX_URL_BYTES: usize = 8192;
const MAX_HEADER_VALUE_BYTES: usize = 16 * 1024;
pub const MAX_BATCH_URLS: usize = 500;

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum BrowserMsg {
    Ping,
    Probe {
        url: String,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
    AddDownload {
        url: String,
        #[serde(default)]
        filename: Option<String>,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
        #[serde(default)]
        tab_url: Option<String>,
        #[serde(default = "default_true")]
        start_immediately: bool,
    },
    RefreshAuth {
        job_id: String,
        url: String,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
    AddBatch {
        urls: Vec<String>,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
    AddMedia {
        url: String,
        #[serde(default = "default_media_fmt")]
        format_selector: String,
        #[serde(default)]
        filename: Option<String>,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
}

const fn default_true() -> bool {
    true
}

fn default_media_fmt() -> String {
    "bestvideo+bestaudio/best".to_owned()
}

pub fn valid_format_selector(fmt: &str) -> bool {
    !fmt.is_empty()
        && fmt.len() <= 128
        && !fmt.starts_with('-')
        && fmt.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(
                    c,
                    '_' | '+' | '/' | '-' | '[' | ']' | '=' | '<' | '>' | ',' | '.'
                )
        })
}

#[derive(Debug, Serialize)]
pub struct HostReply {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl HostReply {
    pub fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            job_id: None,
            daemon_version: None,
            filename: None,
            total_bytes: None,
            error: Some(msg.into()),
        }
    }
}

pub fn validate_http_url(url: &str) -> Result<(), &'static str> {
    if url.len() > MAX_URL_BYTES {
        return Err("URL exceeds maximum length");
    }
    let low = url.trim().to_ascii_lowercase();
    if !low.starts_with("http://") && !low.starts_with("https://") {
        return Err("only http:// and https:// URLs are accepted");
    }
    Ok(())
}

pub fn sanitize_headers(headers: Vec<HeaderEntry>) -> Vec<HeaderEntry> {
    headers
        .into_iter()
        .take(MAX_HEADERS)
        .filter(|h| {
            !h.name.trim().is_empty()
                && h.name.len() <= 128
                && h.value.len() <= MAX_HEADER_VALUE_BYTES
                && !h.name.contains(['\r', '\n'])
                && !h.value.contains(['\r', '\n'])
        })
        .collect()
}

pub fn to_add_job(
    url: String,
    filename: Option<String>,
    referer: Option<String>,
    user_agent: Option<String>,
    headers: Vec<HeaderEntry>,
    tab_url: Option<String>,
    start_immediately: bool,
) -> Result<AddJobRequest, &'static str> {
    validate_http_url(&url)?;
    Ok(AddJobRequest {
        url,
        filename,
        save_dir: None,
        category_id: None,
        queue_id: None,
        referer,
        user_agent,
        headers: sanitize_headers(headers),
        tab_url,
        description: None,
        max_connections: None,
        speed_limit_bps: None,
        checksum: None,
        mirrors: Vec::new(),
        start_immediately,
    })
}
