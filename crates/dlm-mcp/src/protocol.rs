//! JSON-RPC 2.0 wire helpers + MCP tool catalog with safety annotations.
//! Supports both stable `2025-11-25` (`initialize`) and stateless
//! `2026-07-28` (`server/discover`) protocol eras.

use serde_json::{Value, json};

pub const PROTOCOL_2025: &str = "2025-11-25";
pub const PROTOCOL_2026: &str = "2026-07-28";
pub const SUPPORTED_VERSIONS: &[&str] = &[
    PROTOCOL_2026,
    PROTOCOL_2025,
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

pub const MAX_MCP_LINE_BYTES: usize = 1024 * 1024; // 1 MiB cap per JSON-RPC line

pub const SERVER_INSTRUCTIONS: &str = "Control the local Seaway download manager (add, probe, list, pause, resume, delete, limit). \
     Never pass local file paths outside the user's downloads directory. \
     Ask confirmation before calling dlm_delete_download with delete_files=true.";

pub fn ok_response(id: &Value, result: &Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

pub fn rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

pub fn tool_ok_json(payload: &Value) -> Value {
    let text = serde_json::to_string_pretty(payload).unwrap_or_else(|_| "{}".to_owned());
    json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": payload,
        "isError": false
    })
}

pub fn tool_err(message: &str) -> Value {
    json!({
        "content": [{ "type": "text", "text": message }],
        "isError": true
    })
}

pub fn negotiate_legacy_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &v in SUPPORTED_VERSIONS {
            if v == req && v != PROTOCOL_2026 {
                return v;
            }
        }
    }
    PROTOCOL_2025
}

pub fn discover_result() -> Value {
    json!({
        "resultType": "complete",
        "supportedVersions": [PROTOCOL_2026, PROTOCOL_2025],
        "capabilities": { "tools": { "listChanged": false } },
        "_meta": {
            "io.modelcontextprotocol/serverInfo": {
                "name": "dlm-mcp",
                "version": env!("CARGO_PKG_VERSION")
            }
        },
        "instructions": SERVER_INSTRUCTIONS
    })
}

pub fn initialize_result(requested_version: Option<&str>) -> Value {
    json!({
        "protocolVersion": negotiate_legacy_version(requested_version),
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": {
            "name": "dlm-mcp",
            "version": env!("CARGO_PKG_VERSION")
        },
        "instructions": SERVER_INSTRUCTIONS
    })
}

#[allow(clippy::too_many_lines)]
pub fn tools_list_result() -> Value {
    json!({
        "tools": [
            tool_def(
                "dlm_ping",
                "Verify connectivity to the local Seaway daemon.",
                &json!({ "type": "object", "properties": {}, "additionalProperties": false }),
                true, false, true
            ),
            tool_def(
                "dlm_probe_url",
                "Inspect an HTTP/HTTPS URL (filename, byte size, Range support, ETag, bot-challenge check) without downloading.",
                &json!({
                    "type": "object",
                    "required": ["url"],
                    "properties": {
                        "url": { "type": "string", "description": "HTTP or HTTPS URL." },
                        "referer": { "type": "string" }
                    },
                    "additionalProperties": false
                }),
                true, false, true
            ),
            tool_def(
                "dlm_add_download",
                "Queue a new HTTP/HTTPS download in Seaway.",
                &json!({
                    "type": "object",
                    "required": ["url"],
                    "properties": {
                        "url": { "type": "string" },
                        "filename": { "type": "string" },
                        "save_dir": { "type": "string" },
                        "max_connections": { "type": "integer", "minimum": 1, "maximum": 32 },
                        "mirrors": { "type": "array", "items": { "type": "string" }, "maxItems": 16 },
                        "sha256": { "type": "string" },
                        "start_immediately": { "type": "boolean", "default": true }
                    },
                    "additionalProperties": false
                }),
                false, false, false
            ),
            tool_def(
                "dlm_list_downloads",
                "List downloads with optional state or search filter.",
                &json!({
                    "type": "object",
                    "properties": {
                        "state": {
                            "type": "string",
                            "enum": ["queued","probing","downloading","paused","verifying","completed","failed","needs_browser_auth","cancelled"]
                        },
                        "search": { "type": "string" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                    },
                    "additionalProperties": false
                }),
                true, false, true
            ),
            tool_def(
                "dlm_get_download",
                "Fetch detailed status for a single download job UUID.",
                &json!({
                    "type": "object",
                    "required": ["job_id"],
                    "properties": { "job_id": { "type": "string" } },
                    "additionalProperties": false
                }),
                true, false, true
            ),
            tool_def(
                "dlm_pause_download",
                "Pause an active or queued download (preserves crash-safe resume progress).",
                &json!({
                    "type": "object",
                    "required": ["job_id"],
                    "properties": { "job_id": { "type": "string" } },
                    "additionalProperties": false
                }),
                false, false, true
            ),
            tool_def(
                "dlm_pause_all",
                "Pause all active and queued downloads.",
                &json!({ "type": "object", "properties": {}, "additionalProperties": false }),
                false, false, true
            ),
            tool_def(
                "dlm_resume_download",
                "Resume a paused, failed, or queued download.",
                &json!({
                    "type": "object",
                    "required": ["job_id"],
                    "properties": { "job_id": { "type": "string" } },
                    "additionalProperties": false
                }),
                false, false, true
            ),
            tool_def(
                "dlm_set_speed_limit",
                "Set global download speed limit in bytes/sec (0 or null for unlimited).",
                &json!({
                    "type": "object",
                    "properties": {
                        "bytes_per_sec": { "type": ["integer", "null"], "minimum": 0 }
                    },
                    "additionalProperties": false
                }),
                false, false, true
            ),
            tool_def(
                "dlm_list_queues",
                "List configured download queues and schedules.",
                &json!({ "type": "object", "properties": {}, "additionalProperties": false }),
                true, false, true
            ),
            tool_def(
                "dlm_list_host_rules",
                "List persisted per-host concurrency caps learned from HTTP 429/503 responses.",
                &json!({ "type": "object", "properties": {}, "additionalProperties": false }),
                true, false, true
            ),
            tool_def(
                "dlm_delete_download",
                "Remove a download from the list (defaults to delete_files=false).",
                &json!({
                    "type": "object",
                    "required": ["job_id"],
                    "properties": {
                        "job_id": { "type": "string" },
                        "delete_files": { "type": "boolean", "default": false }
                    },
                    "additionalProperties": false
                }),
                false, true, true
            ),
        ]
    })
}

fn tool_def(
    name: &str,
    description: &str,
    input_schema: &Value,
    read_only: bool,
    destructive: bool,
    idempotent: bool,
) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": input_schema,
        "annotations": {
            "readOnlyHint": read_only,
            "destructiveHint": destructive,
            "idempotentHint": idempotent,
            "openWorldHint": false
        }
    })
}
