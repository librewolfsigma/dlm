//! `dlm-daemon` entrypoint: mimalloc allocator, single-instance IPC listener,
//! graceful signal handling, and crash-safe shutdown.

mod app;
mod batch;
mod db;
mod disk_space;
mod logging;
mod memory_trim;
mod naming;
mod post_action;
mod power;
mod scheduler;

use app::{DaemonApp, sub_queue_cap};
use dlm_ipc::auth::rotate_token;
use dlm_ipc::codec::{read_frame_async, write_frame_async};
use dlm_ipc::endpoint::ensure_private_dir;
use dlm_ipc::server::IpcListener;
use dlm_ipc::{IpcError, resolve_paths};
use dlm_proto::event::ServerMessage;
use dlm_proto::framing::MAX_IPC_FRAME_BYTES;
use dlm_proto::request::RequestEnvelope;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let paths = resolve_paths()?;
    ensure_private_dir(&paths.data_dir)?;
    logging::init_logging(&paths.log_path);

    let mut listener = match IpcListener::bind(&paths) {
        Ok(l) => l,
        Err(IpcError::AlreadyRunning(ep)) => {
            tracing::info!("dlm-daemon already running at {ep}; exiting");
            return Ok(());
        }
        Err(e) => return Err(e.into()),
    };

    let token = rotate_token(&paths.token_path)?;
    let app = DaemonApp::init(paths, token).await?;
    app.pump_scheduler().await;

    tracing::info!("dlm-daemon listening at {}", app.paths.endpoint);
    let mut shutdown_rx = app.shutdown_tx.subscribe();

    // Bound concurrent IPC clients: a flood of local connections must never
    // exhaust task/memory budgets (409 pending would otherwise be possible).
    let client_permits = Arc::new(tokio::sync::Semaphore::new(32));
    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok(stream) => {
                        let app_clone = Arc::clone(&app);
                        let permit = client_permits.clone();
                        tokio::spawn(async move {
                            let _permit = permit.acquire_owned().await;
                            handle_client(app_clone, stream).await;
                        });
                    }
                    Err(e) => {
                        tracing::warn!("IPC accept error: {e}");
                    }
                }
            }
            _ = shutdown_rx.changed() => {
                tracing::info!("shutdown requested via IPC");
                break;
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutdown requested via Ctrl+C");
                break;
            }
        }
    }

    let _ = app.pause_all().await;
    tracing::info!("dlm-daemon exited cleanly");
    Ok(())
}

async fn handle_client(app: Arc<DaemonApp>, stream: dlm_ipc::stream::IpcStream) {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::channel::<ServerMessage>(sub_queue_cap());

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_frame_async(&mut writer, &msg, MAX_IPC_FRAME_BYTES)
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let mut subscribed_id: Option<u64> = None;
    // First-frame auth deadline: an idle pre-auth connection must not hold a
    // semaphore permit (or a socket) forever.
    let mut pending_first: Option<Result<Option<RequestEnvelope>, _>> = Some(
        tokio::time::timeout(
            Duration::from_secs(5),
            read_frame_async(&mut reader, MAX_IPC_FRAME_BYTES),
        )
        .await
        .unwrap_or_else(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "no first frame within 5s",
            ))
        }),
    );
    loop {
        let frame: Result<Option<RequestEnvelope>, _> = match pending_first.take() {
            Some(f) => f,
            None => read_frame_async(&mut reader, MAX_IPC_FRAME_BYTES).await,
        };
        match frame {
            Ok(Some(env)) => {
                let resp = app.handle_request(env, &tx, &mut subscribed_id).await;
                if tx.send(ServerMessage::Response(resp)).await.is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                tracing::debug!("IPC client read error: {e}");
                break;
            }
        }
    }

    if let Some(id) = subscribed_id {
        app.unregister_subscriber(id);
    }
    drop(tx);
    let _ = writer_task.await;
}
