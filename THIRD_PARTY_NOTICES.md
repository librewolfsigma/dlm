# Third-Party Notices

Seaway itself is licensed under **GNU GPL v3.0 or later** (`LICENSE`).

## Dynamically Linked Libraries
- **Qt 6** (`Core`, `Widgets`, `Network`, `Svg`) — dynamically linked under **LGPL-3.0**.
  Source and license texts are available from https://www.qt.io/licensing/.

## Bundled Rust Dependencies
All direct and transitive Rust crates are audited in CI via `cargo deny check` (`deny.toml`)
and use permissive licenses (`MIT`, `Apache-2.0`, `BSD-3-Clause`, `ISC`, `CDLA-Permissive-2.0`,
`Zlib`, `Unicode-3.0`, `CC0-1.0`). Run `cargo deny list` for the full generated dependency graph.

## Optional External Tools (Not Bundled)
- `yt-dlp` (Unlicense) and `ffmpeg` (LGPL/GPL depending on user build) are invoked strictly
  as separate external executables when installed by the user and are NOT linked or redistributed.
