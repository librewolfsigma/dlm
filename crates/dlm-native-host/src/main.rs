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
use schema::{
    BrowserMsg, HostReply, MAX_BATCH_URLS, sanitize_headers, to_add_job, validate_http_url,
};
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

#[allow(clippy::too_many_lines)]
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
            if let Err(e) = validate_http_url(&url) {
                return HostReply::err(e);
            }
            let Ok(id) = dlm_proto::JobId::parse(&job_id) else {
                return HostReply::err("invalid job id");
            };
            match client.call(Request::RefreshJobAuth {
                job_id: id,
                new_url: url,
                referer,
                user_agent,
                headers: sanitize_headers(headers),
                resume_now: true,
            }) {
                Ok(Response::Ok) => HostReply {
                    ok: true,
                    job_id: Some(job_id),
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
            let clean_headers = sanitize_headers(headers);
            let mut added: u64 = 0;
            for u in urls.into_iter().take(MAX_BATCH_URLS) {
                if validate_http_url(&u).is_err() {
                    continue;
                }
                let Ok(add) = to_add_job(
                    u.clone(),
                    None,
                    referer.clone(),
                    user_agent.clone(),
                    clean_headers.clone(),
                    None,
                    true,
                ) else {
                    continue;
                };
                if matches!(
                    client.call(Request::AddJob(add)),
                    Ok(Response::JobCreated { .. })
                ) {
                    added += 1;
                }
            }
            if added == 0 {
                return HostReply::err("no valid http/https URLs in batch");
            }
            HostReply {
                ok: true,
                job_id: Some(added.to_string()),
                daemon_version: None,
                filename: None,
                total_bytes: None,
                error: None,
            }
        }
        BrowserMsg::AddMedia {
            url,
            format_selector,
            filename,
            referer,
            user_agent,
            headers,
        } => {
            if let Err(e) = validate_http_url(&url) {
                return HostReply::err(e);
            }
            if !schema::valid_format_selector(&format_selector) {
                return HostReply::err("invalid format selector");
            }
            match client.call(Request::AddMediaJob {
                url,
                format_selector,
                filename,
                save_dir: None,
                referer,
                user_agent,
                headers: sanitize_headers(headers),
            }) {
                Ok(Response::JobCreated { job }) => HostReply {
                    ok: true,
                    job_id: Some(job.id.to_string()),
                    daemon_version: None,
                    filename: Some(job.filename),
                    total_bytes: job.total_bytes,
                    error: None,
                },
                Ok(Response::Ok) => HostReply {
                    ok: true,
                    job_id: None,
                    daemon_version: None,
                    filename: None,
                    total_bytes: None,
                    error: None,
                },
                Ok(_) => HostReply::err("unexpected add_media reply"),
                Err(e) => HostReply::err(e.to_string()),
            }
        }
    }
}
