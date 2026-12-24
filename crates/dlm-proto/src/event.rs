//! Server-pushed event payloads (coalesced at 4–10 Hz for UI smoothness).

use crate::error::ErrorCode;
use crate::id::{CategoryId, JobId, QueueId};
use crate::settings::ChecksumAlgo;
use crate::state::JobState;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeResult {
    pub final_url: String,
    pub suggested_filename: String,
    pub total_bytes: Option<u64>,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub etag_is_strong: bool,
    pub last_modified: Option<String>,
    pub mime_type: Option<String>,
    pub needs_browser_auth: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentSnapshot {
    pub index: u32,
    pub start_byte: u64,
    /// `None` only for unknown-size single-stream jobs.
    pub end_byte: Option<u64>,
    pub flushed_byte: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSummary {
    pub id: JobId,
    pub url: String,
    pub final_url: Option<String>,
    pub filename: String,
    pub save_dir: String,
    pub category_id: Option<CategoryId>,
    pub queue_id: Option<QueueId>,
    pub state: JobState,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub supports_ranges: bool,
    pub max_connections: u8,
    pub speed_limit_bps: Option<u64>,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub active_connections: u8,
    pub mime_type: Option<String>,
    pub checksum_algo: Option<ChecksumAlgo>,
    pub expected_checksum: Option<String>,
    pub actual_checksum: Option<String>,
    pub error_code: Option<ErrorCode>,
    pub error_detail: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobProgress {
    pub id: JobId,
    pub state: JobState,
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub active_connections: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segments: Vec<SegmentSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    ProgressBatch {
        total_speed_bps: u64,
        global_speed_limit_bps: Option<u64>,
        active_count: u32,
        queued_count: u32,
        free_disk_bytes: Option<u64>,
        jobs: Vec<JobProgress>,
    },
    JobAdded {
        job: JobSummary,
    },
    JobUpdated {
        job: JobSummary,
    },
    JobRemoved {
        job_id: JobId,
    },
    NeedsBrowserAuth {
        job_id: JobId,
        url: String,
        http_status: Option<u16>,
        reason: String,
    },
}

/// Top-level frame sent from daemon to subscribed clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ServerMessage {
    Response(crate::request::ResponseEnvelope),
    Event(Event),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueSummary {
    pub id: QueueId,
    pub name: String,
    pub max_concurrent: u8,
    pub start_time: Option<String>,
    pub stop_time: Option<String>,
    pub post_action: crate::settings::PostAction,
    pub is_running: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CategorySummary {
    pub id: CategoryId,
    pub name_key: String,
    pub extensions: Vec<String>,
    pub default_dir: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostRuleSummary {
    pub host: String,
    pub max_connections: u8,
    pub last_429_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaFormatSummary {
    pub format_id: String,
    pub ext: String,
    pub height: Option<u32>,
    pub filesize: Option<u64>,
    pub vcodec: Option<String>,
    pub acodec: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaProbeResult {
    pub title: String,
    pub duration_secs: Option<u64>,
    pub formats: Vec<MediaFormatSummary>,
}
