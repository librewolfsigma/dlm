//! Hard security & memory ceilings preventing manifest OOM bombs (CVE-class defense).

/// Maximum manifest (`.m3u8` or `.mpd`) size loaded into RAM (2 MiB).
pub const MAX_MANIFEST_BYTES: usize = 2 * 1024 * 1024;
/// Maximum media segments permitted in a single parsed playlist/MPD.
pub const MAX_PLAYLIST_SEGMENTS: usize = 50_000;
/// Maximum variant streams permitted in a master playlist.
pub const MAX_VARIANTS: usize = 64;
/// Maximum nested playlist redirect/indirection depth.
pub const MAX_NESTING_DEPTH: usize = 3;
/// Maximum XML element nesting depth for DASH `.mpd`.
pub const MAX_XML_DEPTH: usize = 32;
/// Maximum XML element node count for DASH `.mpd`.
pub const MAX_XML_NODES: usize = 100_000;
/// Maximum length of any resolved segment or variant URL.
pub const MAX_URL_LENGTH: usize = 8192;
/// Maximum bytes accepted for a single media segment (128 MiB).
pub const MAX_SINGLE_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;
/// Maximum JSON bytes read from `yt-dlp --dump-single-json` (16 MiB).
pub const MAX_YTDLP_JSON_BYTES: usize = 16 * 1024 * 1024;
/// Maximum length of a single stdout/stderr progress line.
pub const MAX_PROGRESS_LINE_BYTES: usize = 16 * 1024;
/// Maximum stderr tail kept in RAM for error diagnostics.
pub const MAX_STDERR_TAIL_BYTES: usize = 16 * 1024;
