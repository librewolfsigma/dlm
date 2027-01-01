//! IPC request and response envelopes.

use crate::error::ProtocolError;
use crate::event::{JobSummary, ProbeResult};
use crate::id::{CategoryId, JobId, QueueId};
use crate::settings::{AppSettings, ChecksumAlgo};
use crate::state::JobState;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderEntry {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChecksumSpec {
    pub algo: ChecksumAlgo,
    pub hex_digest: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeleteMode {
    ListOnly,
    WithFiles,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AddJobRequest {
    pub url: String,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub save_dir: Option<String>,
    #[serde(default)]
    pub category_id: Option<CategoryId>,
    #[serde(default)]
    pub queue_id: Option<QueueId>,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default)]
    pub headers: Vec<HeaderEntry>,
    #[serde(default)]
    pub tab_url: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub max_connections: Option<u8>,
    #[serde(default)]
    pub speed_limit_bps: Option<u64>,
    #[serde(default)]
    pub checksum: Option<ChecksumSpec>,
    /// Alternative mirror URLs for health-scored failover (Wave 2).
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default = "default_true")]
    pub start_immediately: bool,
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestEnvelope {
    pub id: u64,
    pub token: String,
    pub request: Request,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Handshake {
        protocol_version: u32,
        client_name: String,
        subscribe_events: bool,
    },
    Ping,
    ProbeUrl {
        url: String,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
    AddJob(AddJobRequest),
    ListJobs {
        #[serde(default)]
        state: Option<JobState>,
        #[serde(default)]
        category_id: Option<CategoryId>,
        #[serde(default)]
        queue_id: Option<QueueId>,
        #[serde(default)]
        search: Option<String>,
        #[serde(default)]
        limit: Option<u32>,
        #[serde(default)]
        offset: Option<u32>,
    },
    GetJob {
        job_id: JobId,
    },
    PauseJob {
        job_id: JobId,
    },
    PauseAll,
    ResumeJob {
        job_id: JobId,
    },
    ResumeAll,
    RefreshJobAuth {
        job_id: JobId,
        new_url: String,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
        #[serde(default = "default_true")]
        resume_now: bool,
    },
    DeleteJob {
        job_id: JobId,
        mode: DeleteMode,
    },
    DeleteCompleted {
        mode: DeleteMode,
    },
    SetGlobalSpeedLimit {
        /// `None` = unlimited.
        bytes_per_sec: Option<u64>,
    },
    SetJobSpeedLimit {
        job_id: JobId,
        bytes_per_sec: Option<u64>,
    },
    StartQueue {
        queue_id: QueueId,
    },
    StopQueue {
        queue_id: QueueId,
    },
    GetSettings,
    UpdateSettings {
        settings: AppSettings,
    },
    ListQueues,
    UpdateQueue {
        queue_id: QueueId,
        name: Option<String>,
        max_concurrent: u8,
        start_time: Option<String>,
        stop_time: Option<String>,
        post_action: crate::settings::PostAction,
    },
    ListCategories,
    ListHostRules,
    DeleteHostRule {
        host: String,
    },
    AddBatchJobs {
        url_pattern: String,
        save_dir: Option<String>,
        queue_id: Option<QueueId>,
        max_connections: Option<u8>,
        start_immediately: bool,
    },
    ProbeMedia {
        url: String,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
    },
    AddMediaJob {
        url: String,
        format_selector: String,
        #[serde(default)]
        filename: Option<String>,
        #[serde(default)]
        save_dir: Option<String>,
        #[serde(default)]
        referer: Option<String>,
        #[serde(default)]
        user_agent: Option<String>,
        #[serde(default)]
        headers: Vec<HeaderEntry>,
    },
    Shutdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseEnvelope {
    pub id: u64,
    pub result: Result<Response, ProtocolError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    HandshakeOk {
        protocol_version: u32,
        daemon_version: String,
    },
    Pong,
    Probe(ProbeResult),
    JobCreated {
        job: JobSummary,
    },
    Jobs {
        items: Vec<JobSummary>,
        total: u64,
    },
    Job {
        job: JobSummary,
    },
    Affected {
        count: u64,
    },
    Settings {
        settings: AppSettings,
    },
    Queues {
        items: Vec<crate::event::QueueSummary>,
    },
    Categories {
        items: Vec<crate::event::CategorySummary>,
    },
    HostRules {
        items: Vec<crate::event::HostRuleSummary>,
    },
    MediaProbe(crate::event::MediaProbeResult),
    JobsCreated {
        count: u64,
        ids: Vec<JobId>,
    },
    Ok,
}

/// Alias kept explicit for callers that prefer generic payload naming.
pub type ResponsePayload = Response;
