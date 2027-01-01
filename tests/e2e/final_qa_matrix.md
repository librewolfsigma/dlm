# Seaway Final QA Matrix

Consolidated acceptance matrix for the **v0.1.0** release line. Phase 5b
items were verified live (local range server, Xvfb UI runs, SIGKILL crash
recovery). Phase 6 items are verified by the automated gates; live checks
that require real hardware / real internet are explicitly listed as open.

Legend: `[x]` verified · `[~]` verified on this platform only · `[ ]` open

## 1. Engine & crash recovery

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 1.1 | 8-connection ranged download completes with exact SHA-256 | [x] | `tests/integration/tests/segmented_resume.rs` |
| 1.2 | Mid-stream TCP reset -> retry -> resume without corruption | [x] | same test (2nd connection dropped at 64 KiB) |
| 1.3 | SIGKILL daemon at 25-60% -> restart -> job `paused`, segments > 0 | [x] | Phase 5b live sweep |
| 1.4 | Resume -> `completed`, SHA-256 match, `.dlmpart` removed | [x] | Phase 5b live sweep |
| 1.5 | Non-range server (`Accept-Ranges: none`): no retry corruption, no false `completed` | [x] | engine P0 guard (`worker.rs`) |
| 1.6 | `200 OK` in reply to a `Range` request is rejected (never streamed at offset) | [x] | engine P0 guard (`worker.rs`) |
| 1.7 | Cloudflare challenge HTML is not saved as binary | [x] | `detects_cloudflare_html_challenge_instead_of_saving_iso` |

## 2. Phase 6 multi-socket HTTP/1.1

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 2.1 | `force_http1_for_segments` default `true` end-to-end (AppSettings -> EngineConfig -> JobSpec -> worker) | [x] | `cargo test --workspace` |
| 2.2 | Ranged segments use the HTTP/1.1-only client (`force_http1 && use_range`) | [x] | `worker.rs` + loopback bench |
| 2.3 | `dlm-cli get --http2` opts back into multiplexed H2 | [x] | clap flag wiring |
| 2.4 | Daemon applies live `UpdateSettings` toggle | [x] | `UpdateSettings` handler writes engine config |
| 2.5 | Loopback throughput measured at 1/4/8/16 conns | [x] | `bench_local` gate (release profile) |

## 3. Speed & memory (Phase 5b baseline, re-check on tag)

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 3.1 | Daemon RSS: idle vs 16-conn transfer vs 5 s after completion | [x] | Phase 5b live sweep (no leak) |
| 3.2 | CLI throughput + peak RSS at 1/4/8/16 connections | [x] | Phase 5b live sweep + `bench_local` |
| 3.3 | Qt UI RSS with window open vs hidden-to-tray | [x] | Phase 5b live sweep (~40 MB open) |
| 3.4 | Bounded RAM under throttled disk / `--limit` | [x] | buffer budget tests |

## 4. Qt UI (Phase 5b live matrix + Phase 6 additions)

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 4.1 | classic_light / classic_dark render clean | [x] | Phase 5b Xvfb screenshots |
| 4.2 | en (LTR) + fa (RTL): no clipping, no BiDi scrambling, no header/border glitch | [x] | Phase 5b Xvfb screenshots |
| 4.3 | Hidden-to-tray and re-show cycle | [x] | Phase 5b live sweep |
| 4.4 | RTL `QSplitter` re-layout fix | [x] | Phase 5b live sweep |
| 4.5 | Debounced search bar filters job table (scope AND search) | [x] | `JobFilterProxy::setSearch` + build gate |
| 4.6 | Tabbed Options: General / Connection (HTTP-1.1 checkbox) / Host Rules / Categories | [x] | build gate; live click-through pending tag |
| 4.7 | 153 locale keys, en/fa placeholder parity | [x] | `locales/check_keys.py` |

## 5. Extension

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 5.1 | Typecheck + build for chromium & firefox | [x] | `npm run build:all` |
| 5.2 | Popup ON/OFF badge reflects intercept toggle | [x] | `popup.ts` renderBadge |
| 5.3 | "Pause on this site" adds/removes host in excludedHosts | [x] | `popup.ts` handler |
| 5.4 | Live install in Chrome/Firefox + real capture | [ ] | needs real browser profile |
| 5.5 | Native messaging to daemon through `dlm-native-host` | [~] | protocol shared with CLI; browser install open |

## 6. Security & fuzz smoke

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 6.1 | `cargo deny check` (advisories, bans, licenses, sources) | [x] | gate |
| 6.2 | Framing DoS: 0-len, `u32::MAX`, truncated, invalid JSON, over-cap | [x] | `tests/integration/tests/ipc_security.rs` |
| 6.3 | Token: constant-time compare, 0600 file, 244-bit length | [x] | same test |
| 6.4 | Parser fuzz (500k+ inputs, 0 panics): content-disposition, sanitize, content-range, frame headers | [x] | Phase 5b fuzz session |
| 6.5 | Host policy: 429/503 back-off, manual override, restart re-seed | [x] | `tests/integration/tests/host_limits.rs` |

## 7. Packaging, workflows, docs

| # | Check | Status | Evidence |
| --- | --- | --- | --- |
| 7.1 | `scripts/release_check.py` runs all gates | [x] | gate |
| 7.2 | `scripts/generate_icons.py` idempotent (10/10 icons) | [x] | gate |
| 7.3 | Windows: installer.iss + sign.ps1 | [x] files | install run open (needs Windows) |
| 7.4 | Linux: build_appimage + install_native_host.sh | [x] files | AppImage run open |
| 7.5 | macOS: Info.plist.in + build_dmg.sh | [x] files | DMG run open (needs macOS) |
| 7.6 | CI + security + release workflows valid YAML | [x] | repo |
| 7.7 | README / CONTRIBUTING / THIRD_PARTY_NOTICES / FUNDING / LICENSE (GPL-3.0) | [x] | repo |
| 7.8 | Windows `#[cfg(windows)]` paths compile | [ ] | needs Windows runner (CI on push) |
| 7.9 | macOS build compiles | [ ] | needs macOS runner (CI on push) |

## 8. Explicitly open before tagging v0.1.0

1. **Windows Named Pipe transport** — `dlm-ipc` compiles the pipe path but
   only the Unix socket path has been exercised end-to-end.
2. **Real browser install** — load the built extension into Chrome/Firefox
   with the native host registered via
   `packaging/linux/install_native_host.sh`.
3. **Real-internet HTTPS A/B** — `dlm-cli get <large public file>` with
   `--http1` vs `--http2` and an IDM-style comparison at 8/16 connections.
4. **Windows/macOS CI compilation** — push the tree so GitHub's
   `windows-latest` / `macos-latest` runners compile the target-gated FFI
   (power.rs, FSCTL_SET_SPARSE, GetLocalTime, GetDiskFreeSpaceExW).
