# DLM — Fast, Low-RAM Download Manager

DLM is an open-source download manager for Windows, macOS, and Linux built
around a **Rust segmented download engine** with a **Qt 6 Widgets** desktop UI,
a **Chromium/Firefox MV3 browser extension**, and a small authenticated local
IPC surface shared by all clients.

```
┌────────────┐   IPC (length-prefixed JSON, token auth)   ┌──────────────┐
│ dlm-ui-qt  │◄──────────────────────────────────────────►│  dlm-daemon  │
│ (Qt 6)     │                                            │  (Rust)      │
└────────────┘                                            └──────┬───────┘
┌────────────┐                                                   │ SQLite
│ dlm-cli    │◄──────────────────────────────────────────────────┤ (jobs,
└────────────┘                                                  │  segments,
┌────────────┐     native messaging                             │  host caps)
│ extension  │◄─────────────────────────────► dlm-native-host ──┘
└────────────┘
```

## Feature highlights

- **Segmented multi-connection downloads** with per-segment checkpointing,
  crash recovery (`.dlmpart` + SQLite segments), strong `ETag` / `If-Range`
  validation, and strict `206` + `Content-Range` response contracts.
- **Phase 6 multi-socket HTTP/1.1**: every range worker owns one TCP socket
  (IDM-style). HTTP/2 multiplexing is opt-out (`dlm-cli get --http2` or the
  UI checkbox), because a single H2 connection caps aggregate throughput on
  many servers.
- **Bounded RAM**: global + per-job in-flight buffer budgets, positional
  writes through a dedicated disk-writer thread, and periodic `sync_data`
  barriers before offsets are ever reported as flushed.
- **Adaptive host policy**: per-host connection caps halve on HTTP 429/503 and
  persist across daemon restarts.
- **Qt UI** with `classic_light` / `classic_dark` themes, full English/Persian
  localization (RTL-ready), tabbed options, debounced job search, and system
  tray integration.
- **Browser extension**: download interception, media sniffing, per-site
  pause toggle, and a challenge/auth retry path.
- **Queue scheduler** with daytime/overnight windows and post-queue actions
  (exit, sleep, hibernate, shutdown), plus sleep inhibition while downloads
  are active.

## Components

| Crate / path | Purpose |
| --- | --- |
| `crates/dlm-core` | HTTP/Range engine: probe, segmenter, workers, disk writer |
| `crates/dlm-daemon` | Background service: queue pump, scheduler, IPC server |
| `crates/dlm-cli` | Headless client + direct-engine benchmark (`get`) |
| `crates/dlm-proto` | IPC framing, requests/events, settings types |
| `crates/dlm-ipc` | Unix socket / Windows named pipe transport + auth |
| `crates/dlm-storage` | SQLite persistence (jobs, segments, settings, host rules) |
| `crates/dlm-protocols` | HLS/DASH parsing, `yt-dlp` / `ffmpeg` adapters |
| `crates/dlm-native-host` | Browser native-messaging bridge |
| `apps/ui-qt` | Qt 6 Widgets desktop application |
| `extension/` | MV3 extension sources (Chromium + Firefox) |

## Building from source

Requirements: Rust 1.89+ (see `rust-toolchain.toml`), Qt 6 (Core, Widgets,
Network, Svg) for the GUI, Node.js 22 for the extension, CMake 3.22+.

```bash
# Rust workspace (daemon, CLI, core, native host)
cargo build --release --workspace

# Qt UI
cmake -S apps/ui-qt -B apps/ui-qt/build-qt -DCMAKE_BUILD_TYPE=Release
cmake --build apps/ui-qt/build-qt

# Browser extension
cd extension && npm install && npm run build:all

# Locale key parity check
python3 locales/check_keys.py
```

## Quick start

```bash
# Direct multi-socket download (no daemon needed)
./target/release/dlm-cli get https://example.com/big.iso -c 8 -o big.iso

# Daemon mode (UI / extension / CLI all talk to it)
./target/release/dlm-daemon &
./target/release/dlm-cli add https://example.com/big.iso
./target/release/dlm-cli list
```

## Benchmarking

A deterministic loopback benchmark measures engine throughput at 1/4/8/16
connections over forced HTTP/1.1:

```bash
cargo test -p dlm-integration-tests --release --test bench_local -- --ignored --nocapture
```

## Security model

- The daemon binds a **private socket** (Unix domain socket in
  `XDG_RUNTIME_DIR`, or a named pipe on Windows) and authenticates every
  request with a 244-bit CSPRNG session token compared in constant time.
- IPC frames are length-prefixed JSON with hard caps (`16 MiB` local IPC,
  `4 MiB` browser input) enforced **before** allocation.
- Download URLs are restricted to `http`/`https`; sensitive headers are
  stripped when redirects cross origins.
- The Windows FFI surface is target-gated and `unsafe` is denied everywhere
  else; `cargo deny check` runs in CI.

## Packaging

Per-platform scripts live in `packaging/`:

- `packaging/windows/installer.iss` + `sign.ps1` — Inno Setup installer and
  Authenticode signing.
- `packaging/linux/build_appimage` + `install_native_host.sh` — portable
  AppImage and native-messaging registration.
- `packaging/macos/build_dmg.sh` + `Info.plist.in` — `.app` bundle + DMG.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). License:
[GPL-3.0-or-later](LICENSE); third-party notices:
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
