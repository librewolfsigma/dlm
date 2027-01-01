# Seaway Architecture & Non-Negotiable Invariants

## Runtime Topology
Three independent processes:
1. `dlm-daemon` (Rust, ~15–25 MB idle): owns engine, SQLite WAL DB, queues, scheduler, speed limiters, and local IPC server.
2. `dlm-native-host` (Rust, tiny): stdin/stdout bridge for Chromium/Firefox MV3 extensions. Auto-starts `dlm-daemon` if absent.
3. `apps/ui-qt` (C++20 + Qt 6 Widgets, ~20–40 MB open): thin IPC client. Closing the UI never interrupts active downloads.

## Hard Invariants (Never Violate)
1. **Engine independence:** `dlm-core` MUST NOT depend on SQLite, UI, tray, or IPC.
2. **Exact byte-range partitioning:** Every active job's segments partition `[0, total_bytes)` with half-open intervals `[start, end)`—zero gaps, zero overlaps.
3. **Race-free work-stealing:** Workers may only write bytes authorized by `SegmentPlanner::claim_write(seg_index, len)` under the planner mutex. Splitting reads the same `dispatched_byte` under the same mutex.
4. **Crash-safe persistence ordering:** `write_all_at(file, offset, bytes)` -> `file.sync_data()` -> **only then** commit the complete segment partition snapshot in one SQLite `BEGIN IMMEDIATE ... COMMIT` transaction.
5. **Identity transfer encoding:** Download/probe HTTP clients MUST NOT enable automatic decompression (`gzip`/`deflate`/`brotli`/`zstd`) and MUST send `Accept-Encoding: identity` so byte offsets match disk offsets 1:1.
6. **Strong `If-Range` only:** RFC 9110 §13.1.5 forbids weak ETags (`W/"..."`) in `If-Range`. Only send strong ETags or `Last-Modified`.
7. **Cross-origin credential stripping:** Automatic HTTP redirects are disabled. Manual redirect following strips `Cookie`, `Authorization`, and `Proxy-Authorization` whenever `(scheme, host, port)` changes, and refuses non-`http`/`https` schemes.
8. **Bounded memory:** Every network->disk channel is bounded and guarded by RAII `BufferBudget` permits (global + per-job). IPC frames are capped before allocation (`16 MiB` daemon, `4 MiB` native-host inbound, `1 MiB` native-host outbound).
9. **Privacy & secrets:** `Cookie`, `Authorization`, and `Proxy-Authorization` headers are NEVER logged and are wiped from SQLite once a job reaches `completed` or `cancelled`.
10. **Platform note (NTFS sparse writes):** `disk_writer.rs` currently uses `std::fs::File::set_len` + positional `seek_write` with zero `unsafe`. Benchmark on spinning HDDs during Phase 1; if high-offset writes trigger zero-fill stalls on NTFS, add a dedicated, reviewed `FSCTL_SET_SPARSE` call gated behind `#[cfg(windows)]`.
