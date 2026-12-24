//! Cross-platform authenticated local IPC (Windows Named Pipe / Unix Domain Socket).
//! Disable default features (`default-features = false`) for sync-only callers like `dlm-native-host`.

#![forbid(unsafe_code)]

pub mod auth;
pub mod endpoint;
pub mod error;
pub mod sync_client;

#[cfg(feature = "async")]
pub mod client;
#[cfg(feature = "async")]
pub mod codec;
#[cfg(feature = "async")]
pub mod server;
#[cfg(feature = "async")]
pub mod stream;

pub use endpoint::{IpcPaths, resolve_paths};
pub use error::IpcError;
