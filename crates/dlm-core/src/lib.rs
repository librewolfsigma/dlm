#![cfg_attr(not(windows), forbid(unsafe_code))]
#![cfg_attr(windows, deny(unsafe_code))]

//! Pure, UI- and database-independent download engine.

pub mod alloc_budget;
pub mod auth_detect;
pub mod checksum;
pub mod config;
pub mod disk_writer;
pub mod error;
pub mod filename;
pub mod host_policy;
pub mod http_client;
pub mod limiter;
pub mod metrics;
pub mod probe;
pub mod retry;
pub mod segmenter;
pub mod speed;
pub mod task;
pub mod worker;

pub use alloc_budget::BufferBudget;
pub use config::{EngineConfig, JobSpec};
pub use error::CoreError;
pub use host_policy::HostPolicyRegistry;
pub use http_client::HttpClient;
pub use limiter::SpeedLimiter;
pub use probe::{ProbeOutcome, probe_url};
pub use segmenter::{Segment, SegmentPlanner};
pub use task::{CheckpointPayload, JobCallbacks, JobOutcome, run_job};
