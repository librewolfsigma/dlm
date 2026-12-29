//! Pure, UI- and database-independent download engine.
//!
// Windows FFI (`FSCTL_SET_SPARSE` in `disk_writer`) is the ONLY unsafe code in
// this crate: forbid it outright on every other target, and keep it `deny`-level
// on Windows so each block must carry an explicit `#[allow(unsafe_code)]` +
// SAFETY comment.
#![cfg_attr(not(windows), forbid(unsafe_code))]
#![cfg_attr(windows, deny(unsafe_code))]

pub mod alloc_budget;
pub mod auth_detect;
pub mod buffer_pool;
pub mod checksum;
pub mod config;
pub mod disk_writer;
pub mod error;
pub mod filename;
pub mod host_policy;
pub mod http_client;
pub mod limiter;
pub mod metrics;
pub mod mirrors;
pub mod probe;
pub mod retry;
pub mod segmenter;
pub mod speed;
pub mod task;
pub mod worker;

pub use alloc_budget::BufferBudget;
pub use buffer_pool::{BufferPool, PooledBuf};
pub use config::{EngineConfig, JobSpec};
pub use error::CoreError;
pub use host_policy::HostPolicyRegistry;
pub use http_client::HttpClient;
pub use limiter::SpeedLimiter;
pub use mirrors::MirrorPool;
pub use probe::{ProbeOutcome, probe_url};
pub use segmenter::{Segment, SegmentPlanner};
pub use task::{CheckpointPayload, JobCallbacks, JobOutcome, run_job};
