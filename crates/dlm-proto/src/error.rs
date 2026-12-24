//! Translatable error codes shared between daemon, CLI, native host, and UI.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    ProtocolMismatch,
    Unauthorized,
    InvalidRequest,
    InvalidUrl,
    UnsupportedScheme,
    TooManyRedirects,
    NetworkError,
    Timeout,
    HttpStatus,
    NeedsBrowserAuth,
    RangeNotSupported,
    RemoteFileChanged,
    InsufficientDiskSpace,
    DiskIo,
    ChecksumMismatch,
    NotFound,
    InvalidStateTransition,
    StorageError,
    FrameTooLarge,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{code:?}: {message}")]
pub struct ProtocolError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
}

impl ProtocolError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            http_status: None,
        }
    }

    pub fn with_status(code: ErrorCode, status: u16, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            http_status: Some(status),
        }
    }
}
