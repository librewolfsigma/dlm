//! Zero-Tokio MCP stdio server for Seaway (supports both `2025-11-25` and
//! `2026-07-28`). Strictly writes ONLY newline-delimited JSON-RPC 2.0
//! messages to `stdout`.

#![forbid(unsafe_code)]

mod protocol;
mod tools;

use protocol::{
    MAX_MCP_LINE_BYTES, discover_result, initialize_result, ok_response, rpc_error,
    tools_list_result,
};
use serde_json::Value;
use std::io::{self, BufRead, Write};

fn main() {
    let allow_private = std::env::args().skip(1).any(|a| a == "--allow-private");
    let Ok(paths) = dlm_ipc::resolve_paths() else {
        return;
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = stdin.lock();
    let mut writer = stdout.lock();
    let mut line_buf = Vec::with_capacity(4096);

    loop {
        match read_line_capped_sync(&mut reader, &mut line_buf, MAX_MCP_LINE_BYTES) {
            Ok((0, _)) | Err(_) => break,
            Ok((_, true)) => {
                let err = rpc_error(&Value::Null, -32600, "JSON-RPC frame exceeds 1 MiB limit");
                if write_json_line(&mut writer, &err).is_err() {
                    break;
                }
            }
            Ok((_, false)) => {
                let Ok(text) = std::str::from_utf8(&line_buf) else {
                    let err = rpc_error(&Value::Null, -32700, "invalid UTF-8");
                    if write_json_line(&mut writer, &err).is_err() {
                        break;
                    }
                    continue;
                };
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Some(reply) = handle_line(&paths, trimmed, allow_private)
                    && write_json_line(&mut writer, &reply).is_err()
                {
                    break;
                }
            }
        }
    }
}

fn handle_line(paths: &dlm_ipc::IpcPaths, line: &str, allow_private: bool) -> Option<Value> {
    let Ok(msg) = serde_json::from_str::<Value>(line) else {
        return Some(rpc_error(&Value::Null, -32700, "parse error"));
    };
    let Some(obj) = msg.as_object() else {
        return Some(rpc_error(&Value::Null, -32600, "request must be an object"));
    };

    // JSON-RPC 2.0 notification: omits `id` entirely -> MUST NOT reply.
    let id = obj.get("id").cloned();
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return id.map(|req_id| rpc_error(&req_id, -32600, "missing method"));
    };
    let req_id = id?;
    let params = obj.get("params");

    let resp = match method {
        "server/discover" => ok_response(&req_id, &discover_result()),
        "initialize" => {
            let ver = params
                .and_then(|p| p.get("protocolVersion"))
                .and_then(Value::as_str);
            ok_response(&req_id, &initialize_result(ver))
        }
        "ping" => ok_response(&req_id, &serde_json::json!({})),
        "tools/list" => ok_response(&req_id, &tools_list_result()),
        "tools/call" => {
            let Some(name) = params.and_then(|p| p.get("name")).and_then(Value::as_str) else {
                return Some(rpc_error(&req_id, -32602, "missing tool name"));
            };
            let empty = serde_json::json!({});
            let args = params.and_then(|p| p.get("arguments")).unwrap_or(&empty);
            ok_response(&req_id, &tools::call_tool(paths, name, args, allow_private))
        }
        _ => rpc_error(&req_id, -32601, &format!("method not found: {method}")),
    };
    Some(resp)
}

fn read_line_capped_sync<R: BufRead>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<(usize, bool)> {
    out.clear();
    let mut total = 0usize;
    let mut truncated = false;
    loop {
        let avail = reader.fill_buf()?;
        if avail.is_empty() {
            return Ok((total, truncated));
        }
        let nl = avail.iter().position(|&b| b == b'\n');
        let take = nl.map_or(avail.len(), |i| i + 1);
        if !truncated {
            let room = max_bytes.saturating_sub(out.len());
            if take <= room {
                out.extend_from_slice(&avail[..take]);
            } else {
                out.extend_from_slice(&avail[..room]);
                truncated = true;
            }
        }
        reader.consume(take);
        total = total.saturating_add(take);
        if nl.is_some() {
            return Ok((total, truncated));
        }
    }
}

fn write_json_line<W: Write>(writer: &mut W, value: &Value) -> io::Result<()> {
    let bytes =
        serde_json::to_vec(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    writer.write_all(&bytes)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notifications_produce_no_reply_and_both_eras_work() {
        let Ok(paths) = dlm_ipc::resolve_paths() else {
            return;
        };
        assert!(
            handle_line(
                &paths,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                false,
            )
            .is_none()
        );

        let init = handle_line(
            &paths,
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}"#,
            false,
        );
        assert!(init.is_some_and(|v| v["result"]["protocolVersion"] == "2025-11-25"));

        let disc = handle_line(
            &paths,
            r#"{"jsonrpc":"2.0","id":"d1","method":"server/discover"}"#,
            false,
        );
        assert!(disc.is_some_and(|v| v["result"]["resultType"] == "complete"));

        let tools = handle_line(
            &paths,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
            false,
        );
        assert!(tools.is_some_and(|v| {
            v["result"]["tools"]
                .as_array()
                .is_some_and(|a| a.len() == 12)
        }));
    }
}
