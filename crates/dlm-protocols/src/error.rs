//! Typed errors for HLS/DASH parsers and external media tool runners.

use dlm_core::CoreError;
use dlm_proto::{ErrorCode, ProtocolError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtocolAdapterError {
    #[error("manifest exceeds limit of {0} bytes")]
    ManifestTooLarge(usize),
    #[error("too many segments (limit {0})")]
    TooManySegments(usize),
    #[error("too many variants (limit {0})")]
    TooManyVariants(usize),
    #[error("XML nesting or node limit exceeded: {0}")]
    XmlLimit(String),
    #[error("forbidden XML construct (DOCTYPE/ENTITY rejected)")]
    ForbiddenXml,
    #[error("malformed manifest: {0}")]
    MalformedManifest(String),
    #[error("unsupported encryption method: {0}")]
    UnsupportedEncryption(String),
    #[error("live or unbounded streams are not supported yet")]
    LiveStreamUnsupported,
    #[error("unsafe or unsupported URL: {0}")]
    UnsafeUrl(String),
    #[error("invalid format selector: {0}")]
    InvalidFormatSelector(String),
    #[error("required tool `{0}` was not found")]
    ToolNotFound(String),
    #[error("external process `{tool}` failed (exit {code:?}): {detail}")]
    ProcessFailed {
        tool: &'static str,
        code: Option<i32>,
        detail: String,
    },
    #[error("process timed out")]
    Timeout,
    #[error("cancelled")]
    Cancelled,
    #[error("core transfer error: {0}")]
    Core(#[from] CoreError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl ProtocolAdapterError {
    pub fn to_protocol_error(&self) -> ProtocolError {
        let code = match self {
            Self::Core(c) => return c.to_protocol_error(),
            Self::UnsafeUrl(_) => ErrorCode::UnsupportedScheme,
            Self::Timeout => ErrorCode::Timeout,
            Self::Io(_) => ErrorCode::DiskIo,
            Self::Cancelled => ErrorCode::Internal,
            _ => ErrorCode::InvalidRequest,
        };
        ProtocolError::new(code, self.to_string())
    }
}
