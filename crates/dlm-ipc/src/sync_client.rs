//! Blocking zero-Tokio IPC client for `dlm-native-host`.

use crate::auth::read_token;
use crate::endpoint::IpcPaths;
use crate::error::IpcError;
use dlm_proto::event::ServerMessage;
use dlm_proto::framing::{MAX_IPC_FRAME_BYTES, read_frame_sync, write_frame_sync};
use dlm_proto::request::{Request, RequestEnvelope, Response};
use dlm_proto::{PROTOCOL_VERSION, ProtocolError};
use std::io::{Read, Write};
use std::time::{Duration, Instant};

pub trait SyncRw: Read + Write {}
impl<T: Read + Write> SyncRw for T {}

pub struct SyncIpcClient {
    stream: Box<dyn SyncRw>,
    token: String,
    next_id: u64,
}

impl std::fmt::Debug for SyncIpcClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The session token is a secret; never render it in Debug output.
        f.debug_struct("SyncIpcClient")
            .field("next_id", &self.next_id)
            .finish_non_exhaustive()
    }
}

impl SyncIpcClient {
    pub fn connect(paths: &IpcPaths, client_name: &str) -> Result<Self, IpcError> {
        let token = read_token(&paths.token_path)?;
        let stream = open_sync_stream(paths)?;
        let mut client = Self {
            stream,
            token,
            next_id: 1,
        };
        let resp = client.call(Request::Handshake {
            protocol_version: PROTOCOL_VERSION,
            client_name: client_name.to_owned(),
            subscribe_events: false,
        })?;
        match resp {
            Response::HandshakeOk { .. } => Ok(client),
            other => Err(IpcError::Protocol(ProtocolError::new(
                dlm_proto::ErrorCode::ProtocolMismatch,
                format!("unexpected handshake response: {other:?}"),
            ))),
        }
    }

    /// Connects with retries while a freshly spawned daemon finishes starting up.
    pub fn connect_with_wait(
        paths: &IpcPaths,
        client_name: &str,
        timeout: Duration,
    ) -> Result<Self, IpcError> {
        let deadline = Instant::now() + timeout;
        loop {
            match Self::connect(paths, client_name) {
                Ok(c) => return Ok(c),
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(err);
                    }
                    std::thread::sleep(Duration::from_millis(80));
                }
            }
        }
    }

    pub fn call(&mut self, request: Request) -> Result<Response, IpcError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let env = RequestEnvelope {
            id,
            token: self.token.clone(),
            request,
        };
        write_frame_sync(&mut self.stream, &env, MAX_IPC_FRAME_BYTES)?;

        loop {
            let Some(msg): Option<ServerMessage> =
                read_frame_sync(&mut self.stream, MAX_IPC_FRAME_BYTES)?
            else {
                return Err(IpcError::NotRunning("daemon closed connection".to_owned()));
            };
            match msg {
                ServerMessage::Response(resp_env) if resp_env.id == id => {
                    return resp_env.result.map_err(IpcError::Protocol);
                }
                ServerMessage::Response(_) | ServerMessage::Event(_) => {}
            }
        }
    }
}

#[cfg(unix)]
fn open_sync_stream(paths: &IpcPaths) -> Result<Box<dyn SyncRw>, IpcError> {
    let stream = std::os::unix::net::UnixStream::connect(&paths.socket_path)
        .map_err(|e| IpcError::NotRunning(e.to_string()))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    Ok(Box::new(stream))
}

#[cfg(windows)]
fn open_sync_stream(paths: &IpcPaths) -> Result<Box<dyn SyncRw>, IpcError> {
    const ERROR_PIPE_BUSY: i32 = 231;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&paths.endpoint)
        {
            Ok(file) => return Ok(Box::new(file)),
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => return Err(IpcError::NotRunning(e.to_string())),
        }
    }
}
