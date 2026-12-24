//! Native Messaging stdin/stdout bridge for Chrome, Edge, Brave, and Firefox MV3 extensions.

#![forbid(unsafe_code)]

mod schema;
mod spawn_daemon;

use dlm_ipc::IpcPaths;
use dlm_ipc::sync_client::SyncIpcClient;
use dlm_proto::framing::{
    MAX_NATIVE_IN_BYTES, MAX_NATIVE_OUT_BYTES, read_frame_sync, write_frame_sync,
};
use dlm_proto::request::{Request, Response};
use schema::{BrowserMsg, HostReply, sanitize_headers, to_add_job, validate_http_url};
use std::io;
use std::time::Duration;

fn main() {
    let Ok(paths) = dlm_ipc::resolve_paths() else {
        return;
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = stdin.lock();
    let mut writer = stdout.lock();

    while let Ok(Some(msg)) = read_frame_sync::<_, BrowserMsg>(&mut reader, MAX_NATIVE_IN_BYTES) {
        let reply = handle_msg(&paths, msg);
        if write_frame_sync(&mut writer, &reply, MAX_NATIVE_OUT_BYTES).is_err() {
            break;
        }
    }
}

fn ensure_client(paths: &IpcPaths) -> Result<SyncIpcClient, String> {
    if let Ok(c) = SyncIpcClient::connect(paths, "dlm-native-host") {
        return Ok(c);
    }
    spawn_daemon::spawn_daemon_detached().map_err(|e| format!("failed to start daemon: {e}"))?;
    SyncIpcClient::connect_with_wait(paths, "dlm-native-host", Duration::from_secs(3))
        .map_err(|e| format!("daemon unavailable after launch: {e}"))
}

fn handle_msg(paths: &IpcPaths, msg: BrowserMsg) -> HostReply {
    let mut client = match ensure_client(paths) {
        Ok(c) => c,
        Err(e) => return HostReply::err(e),
    };

    match msg {
        BrowserMsg::Ping => match client.call(Request::Handshake {
            protocol_version: dlm_proto::PROTOCOL_VERSION,
            client_name: "dlm-native-host".to_owned(),
            subscribe_events: false,
        }) {
            Ok(Response::HandshakeOk { daemon_version, .. }) => HostReply {
                ok: true,
                job_id: None,
                daemon_version: Some(daemon_version),
                filename: None,
                total_bytes: None,
                error: None,
            },
            Ok(_) => HostReply::err("unexpected ping reply"),
            Err(e) => HostReply::err(e.to_string()),
        },
        BrowserMsg::Probe {
            url,
            referer,
            user_agent,
            headers,
        } => {
            if let Err(e) = validate_http_url(&url) {
                return HostReply::err(e);
            }
            match client.call(Request::ProbeUrl {
                url,
                referer,
                user_agent,
                headers: sanitize_headers(headers),
            }) {
                Ok(Response::Probe(p)) => HostReply {
                    ok: true,
                    job_id: None,
                    daemon_version: None,
                    filename: Some(p.suggested_filename),
                    total_bytes: p.total_bytes,
                    error: None,
                },
                Ok(_) => HostReply::err("unexpected probe reply"),
                Err(e) => HostReply::err(e.to_string()),
            }
        }
        BrowserMsg::AddDownload {
            url,
            filename,
            referer,
            user_agent,
            headers,
            tab_url,
            start_immediately,
        } => {
            let add = match to_add_job(
                url,
                filename,
                referer,
                user_agent,
                headers,
                tab_url,
                start_immediately,
            ) {
                Ok(r) => r,
                Err(e) => return HostReply::err(e),
            };
            match client.call(Request::AddJob(add)) {
                Ok(Response::JobCreated { job }) => HostReply {
                    ok: true,
                    job_id: Some(job.id.to_string()),
                    daemon_version: None,
                    filename: Some(job.filename),
                    total_bytes: job.total_bytes,
                    error: None,
                },
                Ok(_) => HostReply::err("unexpected add_job reply"),
                Err(e) => HostReply::err(e.to_string()),
            }
        }
        BrowserMsg::RefreshAuth {
            job_id,
            url,
            referer,
            user_agent,
            headers,
        } => {
            let Ok(parsed) = dlm_proto::JobId::parse(&job_id) else {
                return HostReply::err("invalid job id");
            };
            if let Err(e) = validate_http_url(&url) {
                return HostReply::err(e);
            }
            match client.call(Request::RefreshJobAuth {
                job_id: parsed,
                new_url: url,
                referer,
                user_agent,
                headers: sanitize_headers(headers),
                resume_now: true,
            }) {
                Ok(Response::Ok) => HostReply {
                    ok: true,
                    job_id: None,
                    daemon_version: None,
                    filename: None,
                    total_bytes: None,
                    error: None,
                },
                Ok(_) => HostReply::err("unexpected refresh_auth reply"),
                Err(e) => HostReply::err(e.to_string()),
            }
        }
        BrowserMsg::AddBatch {
            urls,
            referer,
            user_agent,
            headers,
        } => {
            let mut added = 0usize;
            let mut last_error: Option<String> = None;
            for url in urls.into_iter().take(500) {
                let add = match to_add_job(
                    url,
                    None,
                    referer.clone(),
                    user_agent.clone(),
                    headers.clone(),
                    None,
                    true,
                ) {
                    Ok(r) => r,
                    Err(e) => {
                        last_error = Some(e.to_owned());
                        continue;
                    }
                };
                match client.call(Request::AddJob(add)) {
                    Ok(Response::JobCreated { .. }) => added += 1,
                    Ok(_) => last_error = Some("unexpected add_job reply".to_owned()),
                    Err(e) => last_error = Some(e.to_string()),
                }
            }
            if added == 0 {
                HostReply::err(last_error.unwrap_or_else(|| "no valid URLs in batch".to_owned()))
            } else {
                HostReply {
                    ok: true,
                    job_id: Some(added.to_string()),
                    daemon_version: None,
                    filename: None,
                    total_bytes: None,
                    error: None,
                }
            }
        }
    }
}
