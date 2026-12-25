//! Typed IPC transport errors.

use dlm_proto::ProtocolError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("daemon is already running on {0}")]
    AlreadyRunning(String),
    #[error("daemon is not running or socket unavailable: {0}")]
    NotRunning(String),
    #[error("IPC endpoint path too long for Unix socket ({0} bytes)")]
    PathTooLong(usize),
    #[error("missing or invalid IPC session token")]
    AuthTokenMissing,
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
