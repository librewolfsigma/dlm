//! Engine and per-job runtime configuration.

use crate::error::CoreError;
use crate::probe::ProbeOutcome;
use dlm_proto::{ChecksumAlgo, HeaderEntry, SegmentSnapshot};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub connect_timeout: Duration,
    pub read_stall_timeout: Duration,
    pub max_redirects: usize,
    pub max_retries_per_segment: u32,
    pub min_split_bytes: u64,
    pub segment_align_bytes: u64,
    pub worker_chunk_cap_bytes: usize,
    pub writer_channel_capacity: usize,
    pub checkpoint_interval: Duration,
    pub progress_interval: Duration,
    pub global_buffer_budget_bytes: usize,
    pub per_job_buffer_budget_bytes: usize,
    pub default_user_agent: String,
    /// Range workers use a dedicated HTTP/1.1-only client (one TCP socket per
    /// connection). HTTP/2 multiplexes all segments over one socket, which
    /// throttles aggregate throughput on many servers.
    pub force_http1_for_segments: bool,
    /// Configurable HTTP/HTTPS/SOCKS5(h) proxy applied to both clients (Wave 1).
    pub proxy: dlm_proto::settings::ProxySettings,
    /// When `true` (standalone CLI/bench), one job may scale up to the full global budget.
    /// When `false` (daemon), per-job scaling is capped at half the global budget for fairness.
    pub single_job_mode: bool,
    /// Job-level no-progress watchdog: if total dispatched bytes have not
    /// moved for this long, the job is cancelled with `CoreError::Timeout`
    /// instead of waiting on per-segment stall retries forever (A12/E19/E20).
    pub max_no_progress_timeout: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(20),
            read_stall_timeout: Duration::from_secs(30),
            max_redirects: 10,
            max_retries_per_segment: 8,
            min_split_bytes: 512 * 1024,
            segment_align_bytes: 4096,
            worker_chunk_cap_bytes: 512 * 1024, // was 256 * 1024 (B2)
            writer_channel_capacity: 64,
            checkpoint_interval: Duration::from_secs(2),
            progress_interval: Duration::from_millis(200),
            global_buffer_budget_bytes: 64 * 1024 * 1024,
            per_job_buffer_budget_bytes: 8 * 1024 * 1024,
            default_user_agent: "Mozilla/5.0 (compatible; Seaway/0.1)".to_owned(),
            force_http1_for_segments: true,
            proxy: dlm_proto::settings::ProxySettings::default(),
            single_job_mode: false,
            max_no_progress_timeout: Duration::from_secs(90),
        }
    }
}

impl EngineConfig {
    /// B4 safety invariant: the per-job buffer cap may never exceed the global
    /// buffer cap. `task.rs` feeds both into `usize::clamp(min, max)`, which
    /// panics when `min > max` (single-job mode caps a job at the global
    /// budget), so invalid ordering surfaces here as a clear configuration
    /// error instead of a runtime panic.
    pub fn validate_budget_ordering(&self) -> Result<(), CoreError> {
        let per_job = self.per_job_buffer_budget_bytes;
        let global = self.global_buffer_budget_bytes;
        if per_job > global {
            Err(CoreError::InvalidConfig(format!(
                "per-job buffer budget ({per_job}) exceeds global buffer budget ({global})"
            )))
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResumeState {
    pub final_url: String,
    pub total_bytes: u64,
    pub supports_ranges: bool,
    pub etag: Option<String>,
    pub etag_is_strong: bool,
    pub last_modified: Option<String>,
    pub segments: Vec<SegmentSnapshot>,
}

#[derive(Debug, Clone)]
pub struct JobSpec {
    pub url: String,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub headers: Vec<HeaderEntry>,
    pub filename_hint: Option<String>,
    pub final_path: PathBuf,
    pub part_path: PathBuf,
    pub max_connections: u8,
    pub speed_limit_bps: Option<u64>,
    pub expected_checksum: Option<(ChecksumAlgo, String)>,
    pub resume: Option<ResumeState>,
    /// Per-job resolution of `EngineConfig::force_http1_for_segments`
    /// (daemon settings / `dlm-cli get --http2`).
    pub force_http1: bool,
    /// Alternative mirror URLs for health-scored failover (Wave 2).
    pub mirrors: Vec<String>,
    /// Optional probe already performed by caller (eliminates duplicate `0-0` RTT).
    pub initial_probe: Option<ProbeOutcome>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression (PR #2 review): B4's `usize::clamp(per_job, max_job_cap)`
    /// panics when the min bound exceeds the max bound. A per-job budget
    /// above the global budget must surface as a clear configuration error,
    /// not a runtime panic.
    #[test]
    fn rejects_per_job_budget_above_global_budget() {
        let mut config = EngineConfig::default();
        config.per_job_buffer_budget_bytes = config.global_buffer_budget_bytes + 1;
        assert!(config.validate_budget_ordering().is_err());
        if let Err(error) = config.validate_budget_ordering() {
            assert!(matches!(error, CoreError::InvalidConfig(_)));
            let message = error.to_string();
            assert!(message.contains("per-job buffer budget"));
            assert!(message.contains("exceeds global buffer budget"));
            assert!(message.contains("invalid configuration"));
        }

        // Boundary: equal budgets keep the clamp bounds ordered in both modes.
        config.per_job_buffer_budget_bytes = config.global_buffer_budget_bytes;
        for single_job_mode in [false, true] {
            config.single_job_mode = single_job_mode;
            assert!(config.validate_budget_ordering().is_ok());
        }
    }
}
