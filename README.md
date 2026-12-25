# Seaway

Fast, low-memory download manager built in Rust with a classic Qt 6 Widgets desktop interface and Chromium/Firefox MV3 extensions. Native English (LTR) and Persian (RTL) support from the start.

## Features

- **Engine v2 segmented transfers:** Dynamic work-stealing with per-segment EWMA speed tracking, ETA-weighted splitting, slow-tail racing/hedging, and race-free atomic ownership takeover.
- **Crash-safe resume:** Writes bytes directly to disk using positional I/O, flushes with `sync_data()`, and commits exact segment partitions in one SQLite WAL transaction.
- **Protocol integrity:** Strong-ETag `If-Range` validation, `Accept-Encoding: identity`, `206`/`Content-Range` enforcement, cross-origin credential stripping, and `strict-origin-when-cross-origin` referrers.
- **Multi-mirror failover:** Health-scored mirror pool (30 s cooldown, EWMA speeds) with automatic credential stripping across origins and size verification.
- **HTTP/1.1 multi-socket & HTTP/2:** Separate TCP sockets per segment by default (toggleable to HTTP/2 in Options or with `dlm-cli get --http2`).
- **Configurable proxy:** System, None, HTTP/HTTPS, and SOCKS5/SOCKS5h (remote DNS by default), auth, bypass list, live daemon hot-reload, and `--proxy` forwarding to `yt-dlp`.
- **Media streams:** Bounded zero-dependency XML/DASH parser (XXE-immune), RFC 8216 HLS parser with AES-128-CBC decryption and key caching, sliding-window parallel segment fetching, automatic `ffmpeg` lossless muxing, and shell-free `yt-dlp` integration.
- **Classic desktop UI:** Dense 4-zone IDM/qBittorrent layout in Qt 6 Widgets, Classic Light and Neutral Dark themes, live segmented chunk map, batch URL grabber, queue scheduler with overnight windows and post-actions, live search, tabbed options, and system tray.
- **Browser extensions (MV3):** Chromium and Firefox support with download interception, cookie/referer forwarding, `storage.session` media sniffer, page link grabber, floating `<video>` button, and auth-retry handoff.
- **Automation:** Zero-Tokio CLI (`dlm-cli`) and dual-era MCP stdio server (`dlm-mcp`, supporting `2025-11-25` and `2026-07-28` `server/discover`) with 12 annotated tools.
- **Safety & footprint:** Global and per-job RAII memory budgets, `mimalloc`, NTFS `FSCTL_SET_SPARSE`, atomic Windows `MoveFileExW`, Windows Mark-of-the-Web (`Zone.Identifier`), sleep inhibitor, and authenticated local IPC (Named Pipe / Unix socket).

## Measured Footprint (Linux x86_64 Release)

| Component | Measured |
| --- | --- |
| `dlm-daemon` idle RSS | 7.2 MB (16.2 MB on fresh rebuild runner) |
| `dlm-daemon` active (128 MiB / 16 conns) | 14.1 to 24.9 MB |
| `dlm-ui-qt` open window | 40.2 to 45.2 MB |
| `dlm-native-host` binary | 764 KB |
| `dlm-mcp` binary | 795 KB |
| `dlm-ui-qt` binary | 542 KB |

Loopback benchmark results (`cargo run --release -p dlm-bench`) are reproduced on demand across 7 scenarios including 1 GiB unthrottled, 100 MiB capped, 150 ms latency, 128 KiB/s slow-tail crawling, 2 MiB drops, 503 max-conns, and 256 KiB tiny files.

## Build

```bash
# Rust workspace
cargo build --release --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo deny check

# MV3 browser extensions (Chromium + Firefox)
cd extension && npm ci && npm run build:all

# Qt 6 Widgets UI
cmake -S apps/ui-qt -B apps/ui-qt/build-qt -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build apps/ui-qt/build-qt --parallel
```

## License

GNU GPL v3.0 or later (`LICENSE`). Qt 6 (`Core`, `Widgets`, `Network`, `Svg`) is dynamically linked under LGPL-3.0 (`THIRD_PARTY_NOTICES.md`).
