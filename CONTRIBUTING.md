# Contributing to Seaway

Thank you for considering a contribution. Seaway is a small, focused codebase
with a strict quality bar; this document explains how to work inside it.

## Ground rules

1. **Licensing.** By contributing you agree your work is released under the
   project license (GPL-3.0-or-later). Do not add dependencies with
   incompatible licenses — `cargo deny check` enforces this.
2. **No new unsafe.** The workspace denies `unsafe_code`. The only unsafe
   surface is target-gated Windows FFI (and the legacy `statvfs` call in
   `dlm-daemon`), each block carrying a `// SAFETY:` comment.
3. **No refactors without a reason.** PRs that mix feature work with
   drive-by reformatting will be rejected. Keep the diff reviewable.
4. **Security-sensitive paths** (IPC framing, filename sanitization, header
   handling, redirect following, subprocess adapters) require tests for both
   the happy path and the adversarial path.

## Development gates

Every PR must keep these green (they run in CI):

```bash
python3 locales/check_keys.py                        # 153 keys, en/fa parity
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
cargo build --release --workspace
cd extension && npm run build:all
cmake --build apps/ui-qt/build-qt                    # needs Qt 6
```

Before tagging a release, run the combined gate:

```bash
python3 scripts/release_check.py
```

## Workspace layout quick tour

- `crates/dlm-core/src/worker.rs` — range worker loop (206/Content-Range
  contract, RAM permits, retries).
- `crates/dlm-daemon/src/app.rs` — IPC dispatch, queue pump, job lifecycle.
- `crates/dlm-proto/src/` — shared types; **changing a request/response shape
  means bumping `PROTOCOL_VERSION` and updating `apps/ui-qt/src/ipc/`**.
- `apps/ui-qt/src/` — Qt UI; user-visible strings MUST go through
  `LocaleManager` keys in `locales/en.json` **and** `locales/fa.json`.
- `extension/src/` — MV3 extension; `npm run build:all` regenerates
  `extension/dist/`.

## Locale workflow

1. Add the key to `locales/en.json`.
2. Add a Persian translation with **identical `{placeholder}` names** to
   `locales/fa.json`.
3. Run `python3 locales/check_keys.py` — it fails on missing keys, extra
   keys, or placeholder drift.

## Commit style

- Imperative subject line, ≤ 72 chars: `daemon: persist learned host caps`.
- Body explains *why* when it is not obvious from the diff.
- Reference issues as `#12` when applicable.

## Reporting bugs

Include: Seaway version (`dlm-cli --version`), OS, the daemon log
(`~/.local/state/dlm/daemon.log` or equivalent), steps to reproduce, and for
download bugs the SHA-256 of the produced file if relevant. Redact tokens —
the token file path is printed in logs only as a path, never contents.
