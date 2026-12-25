# Third-Party Notices

DLM's own code is licensed under **GPL-3.0-or-later** (see `LICENSE`). This
file credits the third-party components shipped or linked with it, as
required by their licenses. The authoritative per-crate inventory is
regenerable at any time with `cargo deny list` from the lockfile.

## Rust dependencies (crates.io)

All are used unmodified from crates.io, vendored by Cargo from their
published sources. Licenses by family (versions from `Cargo.lock`):

| License | Notable crates |
| --- | --- |
| MIT | `tokio`, `tokio-util`, `tokio-macros`, `reqwest`, `hyper`, `h2`, `http`, `bytes`, `serde`, `serde_json`, `serde_derive`, `thiserror`, `uuid`, `tempfile`, `rusqlite`, `libsqlite3-sys`, `mimalloc`, `libmimalloc-sys`, `clap`, `md-5`, `libc`, `url`, `idna`, `socket2`, `mio`, `regex-automata`, `regex-syntax`, `tracing` stack, `sha2`, `hex`, `getrandom`, `windows-sys` (also MIT OR Apache-2.0), and the full MIT set listed by `cargo deny list` |
| Apache-2.0 (with `MIT`/`ISC` duals) | `rustls`, `rustls-webpki`, `rustls-native-certs`, `rustls-pki-types`, `rustls-platform-verifier`, `tokio-rustls`, `hyper-rustls`, `aws-lc-rs`, `aws-lc-sys`, `untrusted`, `ring`-lineage crypto crates, `bitflags`, `zeroize`, `subtle` (BSD-3-Clause), `percent-encoding`, `form_urlencoded` |
| Unicode-3.0 | `unicode-ident` and the ICU4X stack (`icu_*`, `zerovec`, `yoke`, `zerofrom`, `writeable`, `litemap`, `tinystr`, `potential_utf`, `zerotrie`) pulled in by `url`/`idna` |
| ISC | `rustls` family crates listed above carry `Apache-2.0 OR ISC OR MIT` |
| Zlib | `foldhash` (hashbrown dependency) |
| Unlicense | `memchr` |
| CC0-1.0 | `dunce` (also MIT-0) |
| MIT-0 | `aws-lc-sys`, `dunce` |
| BSD-3-Clause | `subtle`, `aws-lc-sys` (build glue) |
| Apache-2.0 WITH LLVM-exception | `rustix`, `linux-raw-sys`, `wasi` |
| CDLA-Permissive-2.0 | `webpki-root-certs` (embedded root certificate data; used at build/runtime as data only) |
| LGPL-2.1-or-later | `r-efi` (UEFI target glue; not linked into any shipped binary target) |

### SQLite

`rusqlite` with the `bundled` feature compiles **SQLite** (public domain,
`libsqlite3-sys`) into `dlm-daemon` and `dlm-storage`. SQLite is in the
public domain and additionally offered under the
[blessing](https://sqlite.org/copyright.html); no attribution is required,
but it is gratefully acknowledged here.

### mimalloc

`mimalloc` / `libmimalloc-sys` (MIT, © Microsoft) is the global allocator of
`dlm-daemon` and `dlm-cli`.

## Qt 6 (desktop UI runtime)

`dlm-ui-qt` dynamically links **Qt 6** (Core, Widgets, Network, Svg),
copyright The Qt Company Ltd. and contributors, licensed under
**LGPL-3.0-or-later**. DLM complies by dynamic linking; users may relink the
unmodified `dlm-ui-qt` binary against a different Qt build. Qt sources:
https://qt.io/download/open-source-source. Qt does not get redistributed
inside this repository.

## Browser extension build tooling (dev-only)

| Package | License |
| --- | --- |
| `typescript` | Apache-2.0 |
| `esbuild` | MIT |
| `@types/chrome` | Apache-2.0 |

These are used only to build `extension/dist/` and are not shipped.

## Platform libraries

- **Linux**: glibc or musl; `systemd-inhibit` is invoked opportunistically
  (GPL-2.0+ system binary, used via subprocess, not linked).
- **Windows**: `windows-sys` FFI declarations (MIT OR Apache-2.0) against the
  OS-provided Win32 API.
- **macOS**: system frameworks (Security, SystemConfiguration,
  CoreFoundation) via their headers.

## Build scripts in this repo

`scripts/generate_icons.py`, `scripts/release_check.py`,
`packaging/*` — original DLM code, same license as the project.

---

How to regenerate the crate inventory:

```bash
cargo deny list > third_party_inventory.txt   # crate@version = license
```
