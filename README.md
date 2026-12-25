<p align="center">
  <img src="apps/ui-qt/resources/icons/seaway.svg" width="84" height="84" alt="Seaway icon" />
</p>

<h1 align="center">Seaway</h1>

<p align="center">
  A calm, fast, low-memory channel for your downloads.<br/>
  Rust engine. Native Qt 6 Widgets interface. Built for English (LTR) and Persian (RTL) from day one.
</p>

---

Seaway moves heavy files steadily through rough networks without taking over your PC or burying you in clutter. No browser webview running behind the window. No blurred purple panels. Just a classic four-zone desktop utility backed by a disciplined Rust daemon that stays out of the way.

<!-- Replace with actual screenshots once captured -->
<!--
| Admiralty Light (English, LTR) | Night Watch (Persian, RTL) |
| :---: | :---: |
| ![Admiralty Light](docs/screenshots/seaway-light-en.png) | ![Night Watch](docs/screenshots/seaway-dark-fa.png) |
-->

## Cross-OS Engine Benchmark (1 GiB, 8 Connections, SHA-256 Verified)

Measured on the same GitHub Actions runners using each project's engine CLI (Seaway at `caea30c8`, Prism `prism-get` at `849ec12`, MDM `misterdownloadmanager-cli` at `d6f0ffb2`). Every output file was verified by SHA-256.

| Metric | Seaway | Prism | MDM |
| --- | ---: | ---: | ---: |
| Windows speed | **238.6 MiB/s** | 230.4 MiB/s | 226.2 MiB/s |
| Windows peak RAM | **47.8 MiB** | 90.2 MiB | 68.1 MiB |
| Linux speed | 365.8 MiB/s | **369.7 MiB/s** | 326.3 MiB/s |
| Linux peak RAM | **81.7 MiB** | 119.7 MiB | 137.0 MiB (84 to 137) |
| Linux `-c32` peak RAM | **109.8 MiB** | 169.9 MiB | 157.4 MiB |
| Throttled `8 x 12 MiB/s` (Linux / Win) | **96.0 / 94.0 MiB/s** | 79.0 / 92.4 MiB/s | 92.0 / 92.8 MiB/s |
| 4 MiB startup (Linux / Win) | 21.0 / 26.1 ms | **20.9 / 24.0 ms** | 637.1 / 532.2 ms |

*Engine CLI runners only (no open GUI windows). On Linux, the full Seaway Qt 6 Widgets window sits at roughly 40 to 45 MiB when open, and closing to the tray leaves downloads running in the background daemon.*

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

## Built for Steady Passage

- **Engine v2 segmentation:** Per-segment EWMA speed tracking, ETA-weighted splitting, slow-tail racing/hedging, and atomic owner takeover when a crawling connection holds up the finish.
- **Crash-safe checkpoints:** Positional writes directly into `.dlmpart`, non-blocking `sync_data()` flusher thread, and atomic SQLite WAL partition commits. Survives `kill -9` and power cuts byte-for-byte.
- **Multi-mirror failover:** Health-scored mirror pool with 30 s cooldowns, strict size matching, and automatic credential stripping on cross-origin switches.
- **Protocol honesty:** Strong-ETag `If-Range` checks, `Accept-Encoding: identity`, `206`/`Content-Range` enforcement, `strict-origin-when-cross-origin` referrers, and separate HTTP/1.1 sockets per segment by default (toggleable to HTTP/2).
- **Proxy control:** System, None, HTTP/HTTPS, and SOCKS5/SOCKS5h (remote DNS by default), auth, bypass list, live daemon reload, and `--proxy` forwarding to `yt-dlp`.
- **Media streams:** Bounded zero-dependency XML/DASH parser (XXE-immune), RFC 8216 HLS with AES-128-CBC decryption and key caching, sliding-window parallel segment fetching, lossless `ffmpeg` muxing, and shell-free `yt-dlp` support.
- **Classic desktop craft:** Dense four-zone layout with Admiralty Light and Night Watch themes, live segmented chunk bar, batch URL grabber, timed queue scheduler with overnight windows, live search, tabbed options, and system tray.
- **Browser extensions (MV3):** Chromium and Firefox integration with download handoff, scoped cookie/referer forwarding, `storage.session` media sniffer, page link collector, floating `<video>` button, and auth-retry handoff.
- **Automation:** Fast CLI and a zero-Tokio MCP stdio server (`2025-11-25` and `2026-07-28` `server/discover`) with 12 annotated tools and SSRF protection.
- **Windows care:** Embedded taskbar icon and AppUserModelID, owner-only Named Pipe DACL, NTFS sparse preallocation, atomic `MoveFileExW` with retry, Mark-of-the-Web (`Zone.Identifier`), and dedicated-thread sleep inhibition.

## Layout

```text
browser extension -> native-host -> daemon (SQLite WAL + Engine v2) <- cli / mcp
                                          ^
                                          | 4-byte LE framed JSON (Named Pipe / Unix socket)
                                     Qt 6 Widgets UI
```

## Build from Source

```bash
# Rust workspace (daemon, cli, native-host, mcp, bench)
cargo build --release --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo deny check

# MV3 Browser Extensions (Chromium + Firefox)
cd extension && npm ci && npm run build:all

# Qt 6 Widgets UI
cmake -S apps/ui-qt -B apps/ui-qt/build-qt -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build apps/ui-qt/build-qt --parallel
```

## License

GNU GPL v3.0 or later (`LICENSE`). Qt 6 (`Core`, `Widgets`, `Network`, `Svg`) is dynamically linked under LGPL-3.0 (`THIRD_PARTY_NOTICES.md`).
