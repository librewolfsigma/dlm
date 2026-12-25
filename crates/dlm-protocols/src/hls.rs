//! Bounded RFC 8216 HLS (`.m3u8`) master & media playlist parser.

use crate::error::ProtocolAdapterError;
use crate::hls_decrypt::{HlsKey, parse_hls_iv};
use crate::limits::{MAX_MANIFEST_BYTES, MAX_PLAYLIST_SEGMENTS, MAX_URL_LENGTH, MAX_VARIANTS};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    /// Exclusive end byte (`start + length`).
    pub end_exclusive: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsVariant {
    pub url: String,
    pub bandwidth: u64,
    pub resolution: Option<(u32, u32)>,
    pub codecs: Option<String>,
    pub audio_group: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HlsSegment {
    pub url: String,
    pub duration_secs: f64,
    pub byte_range: Option<ByteRange>,
    /// RFC 8216 media sequence number (default big-endian IV source).
    pub media_sequence: u64,
    /// AES-128 key reference (`None` = unencrypted, or DRM refused below).
    pub key: Option<HlsKey>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HlsMediaPlaylist {
    pub target_duration_secs: f64,
    pub is_vod: bool,
    pub encryption_method: Option<String>,
    /// `#EXT-X-MEDIA-SEQUENCE` of the first segment (RFC 8216 §4.3.3.2).
    pub media_sequence: u64,
    pub init_map: Option<(String, Option<ByteRange>)>,
    pub segments: Vec<HlsSegment>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HlsPlaylist {
    Master {
        variants: Vec<HlsVariant>,
        audio_renditions: Vec<(String, String)>, // (group_id, url)
    },
    Media(HlsMediaPlaylist),
}

pub fn parse_hls_playlist(body: &str, base_url: &Url) -> Result<HlsPlaylist, ProtocolAdapterError> {
    if body.len() > MAX_MANIFEST_BYTES {
        return Err(ProtocolAdapterError::ManifestTooLarge(MAX_MANIFEST_BYTES));
    }
    if body.bytes().any(|b| b == 0) {
        return Err(ProtocolAdapterError::MalformedManifest(
            "embedded NUL byte in playlist".to_owned(),
        ));
    }
    let clean = body.strip_prefix('\u{FEFF}').unwrap_or(body);
    let mut lines = clean.lines().map(str::trim);
    let first = lines.find(|l| !l.is_empty()).unwrap_or("");
    if first != "#EXTM3U" {
        return Err(ProtocolAdapterError::MalformedManifest(
            "playlist missing #EXTM3U header".to_owned(),
        ));
    }

    if clean.contains("#EXT-X-STREAM-INF:") {
        parse_master(clean, base_url)
    } else {
        parse_media(clean, base_url)
    }
}

fn parse_master(body: &str, base_url: &Url) -> Result<HlsPlaylist, ProtocolAdapterError> {
    let mut variants = Vec::new();
    let mut audio_renditions = Vec::new();
    let mut pending: Option<HlsVariant> = None;

    for raw in body.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            if variants.len() >= MAX_VARIANTS {
                return Err(ProtocolAdapterError::TooManyVariants(MAX_VARIANTS));
            }
            let attrs = parse_attr_list(rest);
            let bandwidth = attr_val(&attrs, "BANDWIDTH")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let resolution = attr_val(&attrs, "RESOLUTION").and_then(parse_resolution);
            let codecs = attr_val(&attrs, "CODECS").map(ToOwned::to_owned);
            let audio_group = attr_val(&attrs, "AUDIO").map(ToOwned::to_owned);
            pending = Some(HlsVariant {
                url: String::new(),
                bandwidth,
                resolution,
                codecs,
                audio_group,
            });
        } else if let Some(rest) = line.strip_prefix("#EXT-X-MEDIA:") {
            let attrs = parse_attr_list(rest);
            if attr_val(&attrs, "TYPE") == Some("AUDIO")
                && let Some(uri) = attr_val(&attrs, "URI")
                && let Some(grp) = attr_val(&attrs, "GROUP-ID")
            {
                let resolved = resolve_http_url(base_url, uri)?;
                audio_renditions.push((grp.to_owned(), resolved));
            }
        } else if !line.starts_with('#')
            && let Some(mut v) = pending.take()
        {
            v.url = resolve_http_url(base_url, line)?;
            variants.push(v);
        }
    }

    variants.sort_by_key(|v| std::cmp::Reverse(v.bandwidth));
    Ok(HlsPlaylist::Master {
        variants,
        audio_renditions,
    })
}

#[allow(clippy::too_many_lines)]
fn parse_media(body: &str, base_url: &Url) -> Result<HlsPlaylist, ProtocolAdapterError> {
    let mut target_duration_secs = 0.0;
    let mut is_vod = false;
    let mut encryption_method: Option<String> = None;
    let mut media_sequence: u64 = 0;
    let mut current_key: Option<HlsKey> = None;
    let mut init_map: Option<(String, Option<ByteRange>)> = None;
    let mut segments = Vec::new();

    let mut pending_dur: Option<f64> = None;
    // RFC 8216 §4.3.2.2: an implicit BYTERANGE offset (no `@off`) continues
    // from the end of the PREVIOUS segment only when it shares the same URI.
    // Defer resolution until the segment URI line is seen.
    let mut pending_range_spec: Option<String> = None;
    let mut last_range_end: Option<(String, u64)> = None;

    for raw in body.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(val) = line.strip_prefix("#EXT-X-TARGETDURATION:") {
            target_duration_secs = val.trim().parse::<f64>().unwrap_or(0.0).max(0.0);
        } else if line == "#EXT-X-ENDLIST" {
            is_vod = true;
        } else if let Some(val) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            media_sequence = val.trim().parse::<u64>().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("#EXT-X-KEY:") {
            let attrs = parse_attr_list(rest);
            if let Some(m) = attr_val(&attrs, "METHOD") {
                if m.eq_ignore_ascii_case("NONE") {
                    encryption_method = None;
                    current_key = None;
                } else if m.eq_ignore_ascii_case("AES-128") {
                    let Some(uri) = attr_val(&attrs, "URI") else {
                        return Err(ProtocolAdapterError::MalformedManifest(
                            "AES-128 EXT-X-KEY missing URI".to_owned(),
                        ));
                    };
                    let key_url = resolve_http_url(base_url, uri)?;
                    let explicit_iv = match attr_val(&attrs, "IV") {
                        Some(raw) => Some(parse_hls_iv(raw)?),
                        None => None,
                    };
                    current_key = Some(HlsKey {
                        key_url,
                        explicit_iv,
                    });
                    encryption_method = Some("AES-128".to_owned());
                } else {
                    // SAMPLE-AES and proprietary DRM: refused cleanly before
                    // any segment download is attempted.
                    encryption_method = Some(m.to_owned());
                    current_key = None;
                }
            }
        } else if let Some(rest) = line.strip_prefix("#EXT-X-MAP:") {
            let attrs = parse_attr_list(rest);
            if let Some(uri) = attr_val(&attrs, "URI") {
                let resolved = resolve_http_url(base_url, uri)?;
                let br = match attr_val(&attrs, "BYTERANGE") {
                    Some(spec) => Some(parse_byterange(spec, None)?),
                    None => None,
                };
                init_map = Some((resolved, br));
            }
        } else if let Some(val) = line.strip_prefix("#EXTINF:") {
            let dur_s = val.split(',').next().unwrap_or("0").trim();
            let dur = dur_s.parse::<f64>().unwrap_or(0.0);
            pending_dur = Some(if dur.is_finite() && dur >= 0.0 {
                dur
            } else {
                0.0
            });
        } else if let Some(spec) = line.strip_prefix("#EXT-X-BYTERANGE:") {
            // Defer implicit offset lookup until we see the segment URI.
            pending_range_spec = Some(spec.to_owned());
        } else if !line.starts_with('#') {
            if segments.len() >= MAX_PLAYLIST_SEGMENTS {
                return Err(ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS));
            }
            let url = resolve_http_url(base_url, line)?;
            let byte_range = match pending_range_spec.take() {
                Some(spec) => {
                    let prev = last_range_end
                        .as_ref()
                        .filter(|(prev_url, _)| prev_url == &url)
                        .map(|(_, end)| *end);
                    let br = parse_byterange(&spec, prev)?;
                    last_range_end = Some((url.clone(), br.end_exclusive));
                    Some(br)
                }
                None => None,
            };
            segments.push(HlsSegment {
                url,
                duration_secs: pending_dur.take().unwrap_or(0.0),
                byte_range,
                media_sequence: media_sequence.saturating_add(segments.len() as u64),
                key: current_key.clone(),
            });
        }
    }

    Ok(HlsPlaylist::Media(HlsMediaPlaylist {
        target_duration_secs,
        is_vod,
        encryption_method,
        media_sequence,
        init_map,
        segments,
    }))
}

pub fn parse_byterange(
    spec: &str,
    prev_end: Option<u64>,
) -> Result<ByteRange, ProtocolAdapterError> {
    let (length, start) = if let Some((len_s, off_s)) = spec.split_once('@') {
        let len: u64 = len_s.trim().parse().map_err(|_| {
            ProtocolAdapterError::MalformedManifest(format!("bad BYTERANGE length `{spec}`"))
        })?;
        let off: u64 = off_s.trim().parse().map_err(|_| {
            ProtocolAdapterError::MalformedManifest(format!("bad BYTERANGE offset `{spec}`"))
        })?;
        (len, off)
    } else {
        let len: u64 = spec.trim().parse().map_err(|_| {
            ProtocolAdapterError::MalformedManifest(format!("bad BYTERANGE `{spec}`"))
        })?;
        let off = prev_end.ok_or_else(|| {
            ProtocolAdapterError::MalformedManifest(
                "implicit BYTERANGE without prior segment offset".to_owned(),
            )
        })?;
        (len, off)
    };
    if length == 0 {
        return Err(ProtocolAdapterError::MalformedManifest(
            "zero-length BYTERANGE".to_owned(),
        ));
    }
    let end_exclusive = start.checked_add(length).ok_or_else(|| {
        ProtocolAdapterError::MalformedManifest("BYTERANGE overflows u64".to_owned())
    })?;
    Ok(ByteRange {
        start,
        end_exclusive,
    })
}

pub fn resolve_http_url(base: &Url, reference: &str) -> Result<String, ProtocolAdapterError> {
    let joined = base
        .join(reference.trim())
        .map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))?;
    match joined.scheme() {
        "http" | "https" => {}
        other => {
            return Err(ProtocolAdapterError::UnsafeUrl(format!(
                "disallowed scheme `{other}`"
            )));
        }
    }
    let s: String = joined.into();
    if s.len() > MAX_URL_LENGTH {
        return Err(ProtocolAdapterError::UnsafeUrl(format!(
            "URL exceeds {MAX_URL_LENGTH} bytes"
        )));
    }
    Ok(s)
}

fn parse_resolution(raw: &str) -> Option<(u32, u32)> {
    let (w, h) = raw.split_once('x').or_else(|| raw.split_once('X'))?;
    Some((w.trim().parse().ok()?, h.trim().parse().ok()?))
}

fn parse_attr_list(input: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    for (idx, ch) in input.char_indices() {
        if ch == '"' {
            in_quotes = !in_quotes;
        } else if ch == ',' && !in_quotes {
            push_attr(&mut out, &input[start..idx]);
            start = idx + 1;
        }
    }
    if start <= input.len() {
        push_attr(&mut out, &input[start..]);
    }
    out
}

fn push_attr(out: &mut Vec<(String, String)>, pair: &str) {
    let Some((k, v)) = pair.split_once('=') else {
        return;
    };
    let key = k.trim().to_ascii_uppercase();
    let val = v.trim();
    let unquoted = val
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(val);
    out.push((key, unquoted.to_owned()));
}

fn attr_val<'a>(attrs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    attrs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_byterange_stateful_and_blocks_overflow() {
        let Ok(base) = Url::parse("https://cdn.example.com/v/prog.m3u8") else {
            return;
        };
        let body = "\
#EXTM3U
#EXT-X-TARGETDURATION:6
#EXT-X-MAP:URI=\"init.mp4\",BYTERANGE=\"500@0\"
#EXTINF:6.0,
#EXT-X-BYTERANGE:1000@500
main.mp4
#EXTINF:6.0,
#EXT-X-BYTERANGE:700
main.mp4
#EXT-X-ENDLIST
";
        let Ok(HlsPlaylist::Media(m)) = parse_hls_playlist(body, &base) else {
            return;
        };
        assert!(m.is_vod);
        assert_eq!(m.segments.len(), 2);
        assert_eq!(
            m.segments[1].byte_range,
            Some(ByteRange {
                start: 1500,
                end_exclusive: 2200
            })
        );
        assert!(parse_byterange(&format!("10@{}", u64::MAX), None).is_err());
    }

    #[test]
    fn implicit_byterange_requires_same_uri() {
        // RFC 8216 §4.3.2.2: implicit offsets only continue from the same URI.
        let Ok(base) = Url::parse("https://cdn.example.com/mix.m3u8") else {
            return;
        };
        let body = "\
#EXTM3U
#EXT-X-BYTERANGE:1000@0
a.ts
#EXT-X-BYTERANGE:700
b.ts
";
        assert!(parse_hls_playlist(body, &base).is_err());
    }

    #[test]
    fn rejects_file_scheme_in_master() {
        let Ok(base) = Url::parse("https://cdn.example.com/master.m3u8") else {
            return;
        };
        let body = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000\nfile:///etc/passwd\n";
        assert!(matches!(
            parse_hls_playlist(body, &base),
            Err(ProtocolAdapterError::UnsafeUrl(_))
        ));
    }

    #[test]
    fn surfaces_aes128_encryption() {
        let Ok(base) = Url::parse("https://cdn.example.com/enc.m3u8") else {
            return;
        };
        let body = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"k\"\n#EXTINF:4,\nseg0.ts\n";
        let Ok(HlsPlaylist::Media(m)) = parse_hls_playlist(body, &base) else {
            return;
        };
        assert_eq!(m.encryption_method.as_deref(), Some("AES-128"));
        assert_eq!(m.segments[0].media_sequence, 0);
        assert!(m.segments[0].key.is_some());
    }

    #[test]
    fn media_sequence_and_explicit_iv_are_parsed() {
        let Ok(base) = Url::parse("https://cdn.example.com/enc.m3u8") else {
            return;
        };
        let body = "\
#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:2680\n\
#EXT-X-KEY:METHOD=AES-128,URI=\"https://cdn.example.com/key.bin\",IV=0x10ef8f75b3a9ef281d11d81c8a1f5e60\n\
#EXTINF:4,\nseg0.ts\n\
#EXTINF:4,\nseg1.ts\n";
        let Ok(HlsPlaylist::Media(m)) = parse_hls_playlist(body, &base) else {
            return;
        };
        assert_eq!(m.media_sequence, 2680);
        assert_eq!(m.segments[0].media_sequence, 2680);
        assert_eq!(m.segments[1].media_sequence, 2681);
        let Some(key) = m.segments[0].key.clone() else {
            return;
        };
        assert_eq!(
            key.explicit_iv,
            Some([
                0x10, 0xef, 0x8f, 0x75, 0xb3, 0xa9, 0xef, 0x28, 0x1d, 0x11, 0xd8, 0x1c, 0x8a, 0x1f,
                0x5e, 0x60
            ])
        );
    }

    #[test]
    fn sample_aes_is_refused_without_key() {
        let Ok(base) = Url::parse("https://cdn.example.com/drm.m3u8") else {
            return;
        };
        let body = "#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"k\"\n#EXTINF:4,\nseg0.ts\n";
        let Ok(HlsPlaylist::Media(m)) = parse_hls_playlist(body, &base) else {
            return;
        };
        assert_eq!(m.encryption_method.as_deref(), Some("SAMPLE-AES"));
        assert!(m.segments[0].key.is_none());
    }
}
