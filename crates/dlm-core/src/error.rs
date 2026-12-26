//! Internal engine errors mapped cleanly to translatable `dlm_proto::ErrorCode`.

use dlm_proto::{ErrorCode, ProtocolError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("unsupported URL scheme: {0}")]
    UnsupportedScheme(String),
    #[error("too many redirects (limit {0})")]
    TooManyRedirects(usize),
    #[error("network error: {0}")]
    Network(String),
    #[error("request timed out")]
    Timeout,
    #[error("unexpected HTTP status {0}")]
    HttpStatus(u16),
    #[error("server requires browser authentication or challenge ({status:?}): {reason}")]
    NeedsBrowserAuth { status: Option<u16>, reason: String },
    #[error("server ignored Range header or returned invalid Content-Range: {0}")]
    RangeNotSupported(String),
    #[error("remote file changed while resuming: {0}")]
    RemoteFileChanged(String),
    #[error("insufficient disk space: need {needed} bytes, have {available} bytes")]
    InsufficientDiskSpace { needed: u64, available: u64 },
    #[error("disk I/O error: {0}")]
    DiskIo(#[from] std::io::Error),
    #[error("checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("cancelled by user")]
    Cancelled,
    #[error("internal engine error: {0}")]
    Internal(String),
}

impl CoreError {
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::InvalidUrl(_) => ErrorCode::InvalidUrl,
            Self::UnsupportedScheme(_) => ErrorCode::UnsupportedScheme,
            Self::TooManyRedirects(_) => ErrorCode::TooManyRedirects,
            Self::Network(_) => ErrorCode::NetworkError,
            Self::Timeout => ErrorCode::Timeout,
            Self::HttpStatus(_) => ErrorCode::HttpStatus,
            Self::NeedsBrowserAuth { .. } => ErrorCode::NeedsBrowserAuth,
            Self::RangeNotSupported(_) => ErrorCode::RangeNotSupported,
            Self::RemoteFileChanged(_) => ErrorCode::RemoteFileChanged,
            Self::InsufficientDiskSpace { .. } => ErrorCode::InsufficientDiskSpace,
            Self::DiskIo(_) => ErrorCode::DiskIo,
            Self::ChecksumMismatch { .. } => ErrorCode::ChecksumMismatch,
            Self::InvalidConfig(_) => ErrorCode::InvalidRequest,
            Self::Cancelled | Self::Internal(_) => ErrorCode::Internal,
        }
    }

    pub const fn http_status(&self) -> Option<u16> {
        match self {
            Self::HttpStatus(s) => Some(*s),
            Self::NeedsBrowserAuth { status, .. } => *status,
            _ => None,
        }
    }

    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Network(_) | Self::Timeout)
            || matches!(
                self,
                Self::HttpStatus(408 | 425 | 429 | 500 | 502 | 503 | 504)
            )
    }

    pub fn to_protocol_error(&self) -> ProtocolError {
        ProtocolError {
            code: self.code(),
            message: self.to_string(),
            http_status: self.http_status(),
        }
    }
}
