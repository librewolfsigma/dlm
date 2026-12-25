//! Bounded, memory-safe protocol adapters: HLS (`.m3u8`), DASH (`.mpd`),
//! streaming segment fetcher, and shell-free `yt-dlp` / `ffmpeg` runners.

#![forbid(unsafe_code)]

pub mod dash;
pub mod error;
pub mod ffmpeg;
pub mod hls;
pub mod hls_dash_dl;
pub mod hls_decrypt;
pub mod limits;
pub mod subprocess;
pub mod xml_mini;
pub mod ytdlp;

pub use dash::{DashManifest, DashRepresentation, parse_iso_duration, parse_mpd};
pub use error::ProtocolAdapterError;
pub use hls::{
    ByteRange, HlsMediaPlaylist, HlsPlaylist, HlsSegment, HlsVariant, parse_hls_playlist,
};
pub use hls_dash_dl::{
    SegmentDownloadPlan, StreamProgress, download_and_mux_av, download_segments,
    download_segments_parallel,
};
pub use hls_decrypt::{HlsKey, KeyCache, decrypt_aes128_cbc, iv_for_segment, parse_hls_iv};
pub use subprocess::find_tool;
pub use ytdlp::{MediaFormat, MediaInfo, YtdlpDownloadArgs, YtdlpProgress};
