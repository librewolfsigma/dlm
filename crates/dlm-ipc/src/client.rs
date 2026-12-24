//! Async IPC client used by `dlm-cli` and integration tests.

use crate::auth::read_token;
use crate::codec::{read_frame_async, write_frame_async};
use crate::endpoint::IpcPaths;
use crate::error::IpcError;
use crate::stream::IpcStream;
use dlm_proto::event::ServerMessage;
use dlm_proto::framing::MAX_IPC_FRAME_BYTES;
use dlm_proto::request::{Request, RequestEnvelope, Response};
use dlm_proto::{ErrorCode, PROTOCOL_VERSION, ProtocolError};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct AsyncIpcClient {
    stream: IpcStream,
    token: String,
    next_id: u64,
}

impl AsyncIpcClient {
    pub async fn connect(paths: &IpcPaths, client_name: &str) -> Result<Self, IpcError> {
        let token = read_token(&paths.token_path)?;
        let stream = open_async_stream(paths).await?;
        let mut client = Self {
            stream,
            token,
            next_id: 1,
        };
        let resp = client
            .call(Request::Handshake {
                protocol_version: PROTOCOL_VERSION,
                client_name: client_name.to_owned(),
                subscribe_events: false,
            })
            .await?;
        match resp {
            Response::HandshakeOk { .. } => Ok(client),
            other => Err(IpcError::Protocol(ProtocolError::new(
                ErrorCode::ProtocolMismatch,
                format!("unexpected handshake response: {other:?}"),
            ))),
        }
    }

    pub async fn connect_with_wait(
        paths: &IpcPaths,
        client_name: &str,
        timeout: Duration,
    ) -> Result<Self, IpcError> {
        let deadline = Instant::now() + timeout;
        loop {
            match Self::connect(paths, client_name).await {
                Ok(c) => return Ok(c),
                Err(e) => {
                    if Instant::now() >= deadline {
                        return Err(e);
                    }
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
            }
        }
    }

    pub async fn call(&mut self, request: Request) -> Result<Response, IpcError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let env = RequestEnvelope {
            id,
            token: self.token.clone(),
            request,
        };
        write_frame_async(&mut self.stream, &env, MAX_IPC_FRAME_BYTES).await?;

        loop {
            let Some(msg): Option<ServerMessage> =
                read_frame_async(&mut self.stream, MAX_IPC_FRAME_BYTES).await?
            else {
                return Err(IpcError::NotRunning("daemon closed connection".to_owned()));
            };
            match msg {
                ServerMessage::Response(resp) if resp.id == id => {
                    return resp.result.map_err(IpcError::Protocol);
                }
                ServerMessage::Response(_) | ServerMessage::Event(_) => continue,
            }
        }
    }
}

#[cfg(unix)]
async fn open_async_stream(paths: &IpcPaths) -> Result<IpcStream, IpcError> {
    let s = tokio::net::UnixStream::connect(&paths.socket_path)
        .await
        .map_err(|e| IpcError::NotRunning(e.to_string()))?;
    Ok(IpcStream::Unix(s))
}

#[cfg(windows)]
async fn open_async_stream(paths: &IpcPaths) -> Result<IpcStream, IpcError> {
    use tokio::net::windows::named_pipe::ClientOptions;
    const ERROR_PIPE_BUSY: i32 = 231;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match ClientOptions::new().open(&paths.endpoint) {
            Ok(client) => return Ok(IpcStream::PipeClient(client)),
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => return Err(IpcError::NotRunning(e.to_string())),
        }
    }
}
