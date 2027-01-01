//! Shared, zero-I/O protocol types and length-prefixed framing for Seaway.

#![forbid(unsafe_code)]

pub mod error;
pub mod event;
pub mod framing;
pub mod id;
pub mod request;
pub mod settings;
pub mod state;
pub mod version;

pub use error::{ErrorCode, ProtocolError};
pub use event::{Event, JobProgress, JobSummary, ProbeResult, SegmentSnapshot};
pub use id::{CategoryId, JobId, QueueId};
pub use request::{
    AddJobRequest, ChecksumSpec, DeleteMode, HeaderEntry, Request, Response, ResponsePayload,
};
pub use settings::{AppSettings, ChecksumAlgo, PostAction};
pub use state::JobState;
pub use version::PROTOCOL_VERSION;
