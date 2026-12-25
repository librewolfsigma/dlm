//! Tool dispatch & strict input validation bridging MCP calls to `dlm-daemon`
//! over `dlm-ipc`.

use crate::protocol::{tool_err, tool_ok_json};
use dlm_ipc::IpcPaths;
use dlm_ipc::sync_client::SyncIpcClient;
use dlm_proto::request::{AddJobRequest, DeleteMode, Request, Response};
use dlm_proto::{ChecksumAlgo, ChecksumSpec, JobId, JobState};
use serde_json::{Value, json};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

pub fn call_tool(paths: &IpcPaths, name: &str, args: &Value) -> Value {
    let mut client = match ensure_client(paths) {
        Ok(c) => c,
        Err(e) => return tool_err(&e),
    };

    match name {
        "dlm_ping" => match client.call(Request::Ping) {
            Ok(Response::Pong) => tool_ok_json(&json!({ "ok": true, "status": "pong" })),
            Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
            Err(e) => tool_err(&e.to_string()),
        },
        "dlm_probe_url" => exec_probe(&mut client, args),
        "dlm_add_download" => exec_add(&mut client, args),
        "dlm_list_downloads" => exec_list(&mut client, args),
        "dlm_get_download" => exec_get(&mut client, args),
        "dlm_pause_download" => {
            exec_job_cmd(&mut client, args, |id| Request::PauseJob { job_id: id })
        }
        "dlm_pause_all" => match client.call(Request::PauseAll) {
            Ok(_) => tool_ok_json(&json!({ "ok": true })),
            Err(e) => tool_err(&e.to_string()),
        },
        "dlm_resume_download" => {
            exec_job_cmd(&mut client, args, |id| Request::ResumeJob { job_id: id })
        }
        "dlm_set_speed_limit" => {
            let bps = args
                .get("bytes_per_sec")
                .and_then(Value::as_u64)
                .filter(|&v| v > 0);
            match client.call(Request::SetGlobalSpeedLimit { bytes_per_sec: bps }) {
                Ok(_) => tool_ok_json(&json!({ "ok": true, "bytes_per_sec": bps })),
                Err(e) => tool_err(&e.to_string()),
            }
        }
        "dlm_list_queues" => match client.call(Request::ListQueues) {
            Ok(Response::Queues { items }) => {
                tool_ok_json(&serde_json::to_value(items).unwrap_or_else(|_| json!([])))
            }
            Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
            Err(e) => tool_err(&e.to_string()),
        },
        "dlm_list_host_rules" => match client.call(Request::ListHostRules) {
            Ok(Response::HostRules { items }) => {
                tool_ok_json(&serde_json::to_value(items).unwrap_or_else(|_| json!([])))
            }
            Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
            Err(e) => tool_err(&e.to_string()),
        },
        "dlm_delete_download" => exec_delete(&mut client, args),
        other => tool_err(&format!("unknown tool: {other}")),
    }
}

fn exec_probe(client: &mut SyncIpcClient, args: &Value) -> Value {
    let Some(url) = valid_http_url(args, "url") else {
        return tool_err("`url` must be a valid http:// or https:// URL");
    };
    let referer = args
        .get("referer")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    match client.call(Request::ProbeUrl {
        url,
        referer,
        user_agent: None,
        headers: Vec::new(),
    }) {
        Ok(Response::Probe(p)) => {
            tool_ok_json(&serde_json::to_value(p).unwrap_or_else(|_| json!({})))
        }
        Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn exec_add(client: &mut SyncIpcClient, args: &Value) -> Value {
    let Some(url) = valid_http_url(args, "url") else {
        return tool_err("`url` must be a valid http:// or https:// URL");
    };
    let save_dir = match args.get("save_dir").and_then(Value::as_str) {
        None => None,
        Some(dir) if is_safe_dir(dir) => Some(dir.to_owned()),
        Some(_) => return tool_err("`save_dir` rejected (contains NUL or parent traversal `..`)"),
    };
    let filename = args
        .get("filename")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let max_connections = args
        .get("max_connections")
        .and_then(Value::as_u64)
        .map(|v| v.clamp(1, 32) as u8);
    let start_immediately = args
        .get("start_immediately")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let checksum = args
        .get("sha256")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(|h| ChecksumSpec {
            algo: ChecksumAlgo::Sha256,
            hex_digest: h.trim().to_owned(),
        });

    let mut mirrors = Vec::new();
    if let Some(arr) = args.get("mirrors").and_then(Value::as_array) {
        for item in arr.iter().take(16) {
            if let Some(u) = item.as_str()
                && is_http_url(u)
            {
                mirrors.push(u.trim().to_owned());
            } else {
                return tool_err("each mirror URL must be http:// or https://");
            }
        }
    }

    match client.call(Request::AddJob(AddJobRequest {
        url,
        filename,
        save_dir,
        category_id: None,
        queue_id: None,
        referer: None,
        user_agent: None,
        headers: Vec::new(),
        mirrors,
        tab_url: None,
        description: None,
        max_connections,
        speed_limit_bps: None,
        checksum,
        start_immediately,
    })) {
        Ok(Response::JobCreated { job }) => {
            tool_ok_json(&serde_json::to_value(job).unwrap_or_else(|_| json!({})))
        }
        Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn exec_list(client: &mut SyncIpcClient, args: &Value) -> Value {
    let state = args
        .get("state")
        .and_then(Value::as_str)
        .and_then(JobState::from_db_str);
    let search = args
        .get("search")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .map(|v| v.clamp(1, 500) as u32);
    match client.call(Request::ListJobs {
        state,
        category_id: None,
        queue_id: None,
        search,
        limit,
        offset: Some(0),
    }) {
        Ok(Response::Jobs { items, total }) => {
            tool_ok_json(&json!({ "total": total, "items": items }))
        }
        Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn exec_get(client: &mut SyncIpcClient, args: &Value) -> Value {
    let Some(id) = parse_job_id(args) else {
        return tool_err("valid UUID `job_id` is required");
    };
    match client.call(Request::GetJob { job_id: id }) {
        Ok(Response::Job { job }) => {
            tool_ok_json(&serde_json::to_value(job).unwrap_or_else(|_| json!({})))
        }
        Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn exec_job_cmd(
    client: &mut SyncIpcClient,
    args: &Value,
    build: impl FnOnce(JobId) -> Request,
) -> Value {
    let Some(id) = parse_job_id(args) else {
        return tool_err("valid UUID `job_id` is required");
    };
    match client.call(build(id)) {
        Ok(_) => tool_ok_json(&json!({ "ok": true, "job_id": id.to_string() })),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn exec_delete(client: &mut SyncIpcClient, args: &Value) -> Value {
    let Some(id) = parse_job_id(args) else {
        return tool_err("valid UUID `job_id` is required");
    };
    let delete_files = args
        .get("delete_files")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mode = if delete_files {
        DeleteMode::WithFiles
    } else {
        DeleteMode::ListOnly
    };
    match client.call(Request::DeleteJob { job_id: id, mode }) {
        Ok(Response::Affected { count }) => {
            tool_ok_json(&json!({ "ok": true, "deleted": count, "files_removed": delete_files }))
        }
        Ok(other) => tool_err(&format!("unexpected reply: {other:?}")),
        Err(e) => tool_err(&e.to_string()),
    }
}

fn parse_job_id(args: &Value) -> Option<JobId> {
    JobId::parse(args.get("job_id")?.as_str()?).ok()
}

fn valid_http_url(args: &Value, key: &str) -> Option<String> {
    let s = args.get(key)?.as_str()?.trim();
    is_http_url(s).then(|| s.to_owned())
}

fn is_http_url(raw: &str) -> bool {
    let low = raw.trim().to_ascii_lowercase();
    raw.len() <= 8192
        && !raw.chars().any(char::is_control)
        && (low.starts_with("http://") || low.starts_with("https://"))
}

fn is_safe_dir(raw: &str) -> bool {
    !raw.trim().is_empty()
        && !raw.chars().any(char::is_control)
        && !Path::new(raw)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
}

fn ensure_client(paths: &IpcPaths) -> Result<SyncIpcClient, String> {
    if let Ok(c) = SyncIpcClient::connect(paths, "dlm-mcp") {
        return Ok(c);
    }
    spawn_daemon().map_err(|e| format!("failed to launch dlm-daemon: {e}"))?;
    SyncIpcClient::connect_with_wait(paths, "dlm-mcp", Duration::from_secs(3))
        .map_err(|e| format!("daemon unavailable after launch: {e}"))
}

fn spawn_daemon() -> std::io::Result<()> {
    let self_exe = std::env::current_exe()?;
    let dir = self_exe
        .parent()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "missing exe dir"))?;
    let exe = dir.join(if cfg!(windows) {
        "dlm-daemon.exe"
    } else {
        "dlm-daemon"
    });
    let mut cmd = Command::new(exe);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0000_0008 | 0x0800_0000);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    cmd.spawn().map(|_| ())
}
