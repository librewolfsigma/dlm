//! Strongly typed global settings persisted in SQLite.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostAction {
    None,
    Exit,
    Sleep,
    Hibernate,
    Shutdown,
}

impl PostAction {
    pub const fn as_db_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Exit => "exit",
            Self::Sleep => "sleep",
            Self::Hibernate => "hibernate",
            Self::Shutdown => "shutdown",
        }
    }

    pub fn from_db_str(s: &str) -> Option<Self> {
        match s {
            "none" => Some(Self::None),
            "exit" => Some(Self::Exit),
            "sleep" => Some(Self::Sleep),
            "hibernate" => Some(Self::Hibernate),
            "shutdown" => Some(Self::Shutdown),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChecksumAlgo {
    Sha256,
    Md5,
}

impl ChecksumAlgo {
    pub const fn as_db_str(self) -> &'static str {
        match self {
            Self::Sha256 => "sha256",
            Self::Md5 => "md5",
        }
    }

    pub fn from_db_str(s: &str) -> Option<Self> {
        match s {
            "sha256" => Some(Self::Sha256),
            "md5" => Some(Self::Md5),
            _ => None,
        }
    }
}

const fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)] // flat DTO mirrored 1:1 by the wire/SQLite JSON and the Qt UI
pub struct AppSettings {
    pub default_save_dir: String,
    pub default_connections_per_job: u8,
    pub max_active_jobs: u8,
    /// `None` = unlimited.
    pub global_speed_limit_bps: Option<u64>,
    /// Global in-flight RAM cap across all active jobs (bytes).
    pub global_buffer_budget_bytes: u64,
    /// Per-job in-flight RAM cap (bytes).
    pub per_job_buffer_budget_bytes: u64,
    /// Minimum free disk space reserve before auto-pausing (bytes).
    pub min_free_disk_bytes: u64,
    pub keep_secrets_after_completion: bool,
    /// `"en"` or `"fa"`.
    pub locale: String,
    /// `"classic_light"` or `"classic_dark"`.
    pub theme: String,
    pub start_minimized: bool,
    pub close_to_tray: bool,
    pub user_agent: String,
    /// Segment workers open one TCP socket per connection on HTTP/1.1
    /// (IDM-style multi-socket throughput). HTTP/2 multiplexes every segment
    /// over a single socket, which caps aggregate throughput on many servers.
    /// Default: `true`. Opt out via `dlm-cli get --http2` or the UI checkbox.
    #[serde(default = "default_true")]
    pub force_http1_for_segments: bool,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            default_save_dir: String::new(),
            default_connections_per_job: 8,
            max_active_jobs: 3,
            global_speed_limit_bps: None,
            global_buffer_budget_bytes: 64 * 1024 * 1024,
            per_job_buffer_budget_bytes: 8 * 1024 * 1024,
            min_free_disk_bytes: 256 * 1024 * 1024,
            keep_secrets_after_completion: false,
            locale: "en".to_owned(),
            theme: "classic_light".to_owned(),
            start_minimized: false,
            close_to_tray: true,
            user_agent: "Mozilla/5.0 (compatible; DLM/0.1)".to_owned(),
            force_http1_for_segments: true,
        }
    }
}

impl AppSettings {
    /// Clamps user-editable numeric values to safe architectural bounds.
    pub fn sanitize(&mut self) {
        self.default_connections_per_job = self.default_connections_per_job.clamp(1, 32);
        self.max_active_jobs = self.max_active_jobs.clamp(1, 64);
        if self.global_speed_limit_bps == Some(0) {
            self.global_speed_limit_bps = None;
        }
        self.global_buffer_budget_bytes = self
            .global_buffer_budget_bytes
            .clamp(4 * 1024 * 1024, 512 * 1024 * 1024);
        self.per_job_buffer_budget_bytes = self
            .per_job_buffer_budget_bytes
            .clamp(1024 * 1024, self.global_buffer_budget_bytes);
        if self.locale != "en" && self.locale != "fa" {
            self.locale.replace_range(.., "en");
        }
        if self.theme != "classic_light" && self.theme != "classic_dark" {
            self.theme.replace_range(.., "classic_light");
        }
    }
}
