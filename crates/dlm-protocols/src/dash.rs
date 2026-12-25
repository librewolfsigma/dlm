//! Bounded ISO/IEC 23009-1 DASH (`.mpd`) parser built on `xml_mini`.
//! Guards `<SegmentTimeline>` repeat counts (`r`) BEFORE allocating any segment.

use crate::error::ProtocolAdapterError;
use crate::hls::{ByteRange, HlsSegment, resolve_http_url};
use crate::limits::{MAX_PLAYLIST_SEGMENTS, MAX_VARIANTS};
use crate::xml_mini::{XmlNode, parse_xml};
use url::Url;

#[derive(Debug, Clone, PartialEq)]
pub struct DashRepresentation {
    pub id: String,
    pub content_type: String,
    pub mime_type: Option<String>,
    pub codecs: Option<String>,
    pub bandwidth: u64,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub init_url: Option<(String, Option<ByteRange>)>,
    pub segments: Vec<HlsSegment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DashManifest {
    pub is_static: bool,
    pub duration_secs: Option<f64>,
    pub representations: Vec<DashRepresentation>,
}

#[allow(clippy::too_many_lines)]
pub fn parse_mpd(xml_body: &str, base_url: &Url) -> Result<DashManifest, ProtocolAdapterError> {
    let root = parse_xml(xml_body)?;
    if root.local_name() != "MPD" {
        return Err(ProtocolAdapterError::MalformedManifest(
            "root XML element is not <MPD>".to_owned(),
        ));
    }

    let mpd_type = root.attr("type").unwrap_or("static");
    let is_static = mpd_type.eq_ignore_ascii_case("static");
    if !is_static {
        return Err(ProtocolAdapterError::LiveStreamUnsupported);
    }

    let duration_secs = root
        .attr("mediaPresentationDuration")
        .and_then(parse_iso_duration);
    let mpd_base = resolve_base(&root, base_url)?;

    let mut representations = Vec::new();
    for period in root.children_named("Period") {
        let period_base = resolve_base(period, &mpd_base)?;
        for aset in period.children_named("AdaptationSet") {
            let aset_base = resolve_base(aset, &period_base)?;
            let content_type = aset
                .attr("contentType")
                .or_else(|| aset.attr("mimeType").and_then(|m| m.split('/').next()))
                .unwrap_or("unknown")
                .to_ascii_lowercase();
            let aset_mime = aset.attr("mimeType").map(ToOwned::to_owned);
            let aset_tmpl = aset.child("SegmentTemplate");
            let aset_list = aset.child("SegmentList");

            for rep in aset.children_named("Representation") {
                if representations.len() >= MAX_VARIANTS {
                    return Err(ProtocolAdapterError::TooManyVariants(MAX_VARIANTS));
                }
                let rep_base = resolve_base(rep, &aset_base)?;
                let id = rep.attr("id").unwrap_or("").to_owned();
                let bandwidth = rep
                    .attr("bandwidth")
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                let width = rep.attr("width").and_then(|s| s.parse::<u32>().ok());
                let height = rep.attr("height").and_then(|s| s.parse::<u32>().ok());
                let mime_type = rep
                    .attr("mimeType")
                    .map(ToOwned::to_owned)
                    .or_else(|| aset_mime.clone());
                let codecs = rep
                    .attr("codecs")
                    .or_else(|| aset.attr("codecs"))
                    .map(ToOwned::to_owned);

                let (init_url, segments) =
                    if let Some(tmpl) = rep.child("SegmentTemplate").or(aset_tmpl) {
                        expand_segment_template(tmpl, &rep_base, &id, bandwidth, duration_secs)?
                    } else if let Some(list) = rep.child("SegmentList").or(aset_list) {
                        expand_segment_list(list, &rep_base)?
                    } else if let Some(sb) = rep.child("SegmentBase") {
                        let init = sb
                            .child("Initialization")
                            .and_then(|i| i.attr("range"))
                            .map(parse_dash_range)
                            .transpose()?;
                        let init_pair = init.map(|br| (String::from(rep_base.clone()), Some(br)));
                        (
                            init_pair,
                            vec![HlsSegment {
                                url: rep_base.into(),
                                duration_secs: duration_secs.unwrap_or(0.0),
                                byte_range: None,
                                media_sequence: 0,
                                key: None,
                            }],
                        )
                    } else {
                        (
                            None,
                            vec![HlsSegment {
                                url: rep_base.into(),
                                duration_secs: duration_secs.unwrap_or(0.0),
                                byte_range: None,
                                media_sequence: 0,
                                key: None,
                            }],
                        )
                    };

                representations.push(DashRepresentation {
                    id,
                    content_type: content_type.clone(),
                    mime_type,
                    codecs,
                    bandwidth,
                    width,
                    height,
                    init_url,
                    segments,
                });
            }
        }
    }

    Ok(DashManifest {
        is_static,
        duration_secs,
        representations,
    })
}

fn resolve_base(node: &XmlNode, parent: &Url) -> Result<Url, ProtocolAdapterError> {
    let Some(base_el) = node.child("BaseURL") else {
        return Ok(parent.clone());
    };
    let text = base_el.text.trim();
    if text.is_empty() {
        return Ok(parent.clone());
    }
    let resolved = resolve_http_url(parent, text)?;
    Url::parse(&resolved).map_err(|e| ProtocolAdapterError::UnsafeUrl(e.to_string()))
}

#[allow(clippy::type_complexity)]
fn expand_segment_template(
    tmpl: &XmlNode,
    base: &Url,
    rep_id: &str,
    bandwidth: u64,
    mpd_duration: Option<f64>,
) -> Result<(Option<(String, Option<ByteRange>)>, Vec<HlsSegment>), ProtocolAdapterError> {
    let timescale = tmpl
        .attr("timescale")
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(1);
    let start_num = tmpl
        .attr("startNumber")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);

    let init_url = match tmpl.attr("initialization") {
        Some(raw) => {
            let sub = substitute_template(raw, rep_id, bandwidth, start_num, 0);
            Some((resolve_http_url(base, &sub)?, None))
        }
        None => None,
    };

    let Some(media_tmpl) = tmpl.attr("media") else {
        return Ok((init_url, Vec::new()));
    };

    let mut segments = Vec::new();
    if let Some(timeline) = tmpl.child("SegmentTimeline") {
        let mut cur_t = 0u64;
        let mut num = start_num;
        for s_node in timeline.children_named("S") {
            let d: u64 = s_node
                .attr("d")
                .and_then(|v| v.parse().ok())
                .filter(|&v| v > 0)
                .ok_or_else(|| {
                    ProtocolAdapterError::MalformedManifest("invalid `<S d=...>`".to_owned())
                })?;
            let r_raw: i64 = s_node.attr("r").and_then(|v| v.parse().ok()).unwrap_or(0);
            if r_raw < 0 {
                return Err(ProtocolAdapterError::LiveStreamUnsupported);
            }
            if let Some(t_str) = s_node.attr("t") {
                cur_t = t_str.parse::<u64>().map_err(|_| {
                    ProtocolAdapterError::MalformedManifest("invalid `<S t=...>`".to_owned())
                })?;
            }
            let repeat = usize::try_from(r_raw)
                .map_err(|_| ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS))?;
            let count = repeat
                .checked_add(1)
                .ok_or(ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS))?;
            // Hard bound check BEFORE allocating/pushing!
            if segments.len().saturating_add(count) > MAX_PLAYLIST_SEGMENTS {
                return Err(ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS));
            }
            for _ in 0..count {
                let rel = substitute_template(media_tmpl, rep_id, bandwidth, num, cur_t);
                segments.push(HlsSegment {
                    url: resolve_http_url(base, &rel)?,
                    duration_secs: d as f64 / timescale as f64,
                    byte_range: None,
                    media_sequence: 0,
                    key: None,
                });
                cur_t = cur_t.saturating_add(d);
                num = num.saturating_add(1);
            }
        }
    } else if let (Some(dur_s), Some(total_secs)) = (
        tmpl.attr("duration").and_then(|v| v.parse::<u64>().ok()),
        mpd_duration,
    ) {
        if dur_s == 0 {
            return Err(ProtocolAdapterError::MalformedManifest(
                "SegmentTemplate duration must be > 0".to_owned(),
            ));
        }
        let est = ((total_secs * timescale as f64) / dur_s as f64).ceil();
        if !est.is_finite() || est < 0.0 || est > MAX_PLAYLIST_SEGMENTS as f64 {
            return Err(ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS));
        }
        let count = est as usize;
        for i in 0..count {
            let num = start_num.saturating_add(i as u64);
            let t = (i as u64).saturating_mul(dur_s);
            let rel = substitute_template(media_tmpl, rep_id, bandwidth, num, t);
            segments.push(HlsSegment {
                url: resolve_http_url(base, &rel)?,
                duration_secs: dur_s as f64 / timescale as f64,
                byte_range: None,
                media_sequence: 0,
                key: None,
            });
        }
    }

    Ok((init_url, segments))
}

#[allow(clippy::type_complexity)]
fn expand_segment_list(
    list: &XmlNode,
    base: &Url,
) -> Result<(Option<(String, Option<ByteRange>)>, Vec<HlsSegment>), ProtocolAdapterError> {
    let init = match list.child("Initialization") {
        Some(el) => {
            let src = el.attr("sourceURL").unwrap_or("");
            let url = resolve_http_url(base, src)?;
            let br = el.attr("range").map(parse_dash_range).transpose()?;
            Some((url, br))
        }
        None => None,
    };

    let mut segments = Vec::new();
    for seg_el in list.children_named("SegmentURL") {
        if segments.len() >= MAX_PLAYLIST_SEGMENTS {
            return Err(ProtocolAdapterError::TooManySegments(MAX_PLAYLIST_SEGMENTS));
        }
        let media = seg_el.attr("media").unwrap_or("");
        let url = resolve_http_url(base, media)?;
        let br = seg_el
            .attr("mediaRange")
            .map(parse_dash_range)
            .transpose()?;
        segments.push(HlsSegment {
            url,
            duration_secs: 0.0,
            byte_range: br,
            media_sequence: 0,
            key: None,
        });
    }
    Ok((init, segments))
}

fn parse_dash_range(raw: &str) -> Result<ByteRange, ProtocolAdapterError> {
    let (a, b) = raw.split_once('-').ok_or_else(|| {
        ProtocolAdapterError::MalformedManifest(format!("bad DASH byte range `{raw}`"))
    })?;
    let start: u64 = a.trim().parse().map_err(|_| {
        ProtocolAdapterError::MalformedManifest(format!("bad DASH range start `{raw}`"))
    })?;
    let end_incl: u64 = b.trim().parse().map_err(|_| {
        ProtocolAdapterError::MalformedManifest(format!("bad DASH range end `{raw}`"))
    })?;
    if end_incl < start {
        return Err(ProtocolAdapterError::MalformedManifest(format!(
            "inverted DASH range `{raw}`"
        )));
    }
    let end_exclusive = end_incl.checked_add(1).ok_or_else(|| {
        ProtocolAdapterError::MalformedManifest("DASH range overflows u64".to_owned())
    })?;
    Ok(ByteRange {
        start,
        end_exclusive,
    })
}

fn substitute_template(tmpl: &str, rep_id: &str, bandwidth: u64, number: u64, time: u64) -> String {
    let mut out = String::with_capacity(tmpl.len() + 16);
    let mut rest = tmpl;
    while let Some(dollar) = rest.find('$') {
        out.push_str(&rest[..dollar]);
        let after = &rest[dollar + 1..];
        let Some(end) = after.find('$') else {
            out.push_str(&rest[dollar..]);
            return out;
        };
        let token = &after[..end];
        if token.is_empty() {
            out.push('$');
        } else if token == "RepresentationID" {
            out.push_str(rep_id);
        } else if token == "Bandwidth" {
            out.push_str(&bandwidth.to_string());
        } else if let Some(spec) = token.strip_prefix("Number") {
            out.push_str(&format_dash_num(number, spec));
        } else if let Some(spec) = token.strip_prefix("Time") {
            out.push_str(&format_dash_num(time, spec));
        } else {
            out.push('$');
            out.push_str(token);
            out.push('$');
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

fn format_dash_num(val: u64, spec: &str) -> String {
    if let Some(width_s) = spec.strip_prefix("%0").and_then(|s| s.strip_suffix('d'))
        && let Ok(width) = width_s.parse::<usize>()
    {
        return format!("{val:0width$}", width = width.min(32));
    }
    val.to_string()
}

/// Parses ISO 8601 duration strings like `PT1H2M3.5S` or `P1DT30S`.
pub fn parse_iso_duration(raw: &str) -> Option<f64> {
    let s = raw.trim().strip_prefix('P')?;
    let (date_part, time_part) = s.split_once('T').unwrap_or((s, ""));
    let mut total = 0.0f64;

    total += parse_duration_section(date_part, false)?;
    total += parse_duration_section(time_part, true)?;
    (total.is_finite() && total >= 0.0).then_some(total)
}

fn parse_duration_section(part: &str, is_time: bool) -> Option<f64> {
    let mut total = 0.0f64;
    let mut num = String::new();
    for ch in part.chars() {
        if ch.is_ascii_digit() || ch == '.' {
            num.push(ch);
            continue;
        }
        if num.is_empty() {
            return None;
        }
        let val: f64 = num.parse().ok()?;
        num.clear();
        let mult = match (is_time, ch) {
            (false, 'D') => 86_400.0,
            (false, 'M') => 30.0 * 86_400.0,
            (false, 'Y') => 365.0 * 86_400.0,
            (true, 'H') => 3_600.0,
            (true, 'M') => 60.0,
            (true, 'S') => 1.0,
            _ => return None,
        };
        total += val * mult;
    }
    num.is_empty().then_some(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_repeat_bomb_without_allocating() {
        let Ok(base) = Url::parse("https://cdn.example.com/m.mpd") else {
            return;
        };
        let bomb = r#"<MPD type="static"><Period><AdaptationSet contentType="video"><Representation id="v1" bandwidth="1000"><SegmentTemplate media="seg_$Number$.m4s"><SegmentTimeline><S d="1" r="999999999999"/></SegmentTimeline></SegmentTemplate></Representation></AdaptationSet></Period></MPD>"#;
        assert!(matches!(
            parse_mpd(bomb, &base),
            Err(ProtocolAdapterError::TooManySegments(_))
        ));
    }

    #[test]
    fn parses_iso_duration_and_template() {
        assert_eq!(parse_iso_duration("PT1H2M3.5S"), Some(3723.5));
        assert_eq!(parse_iso_duration("PT-5S"), None);
        let Ok(base) = Url::parse("https://cdn.example.com/dash/stream.mpd") else {
            return;
        };
        let mpd = r#"<MPD type="static" mediaPresentationDuration="PT6S"><Period><AdaptationSet mimeType="video/mp4"><Representation id="1080" bandwidth="2000000" width="1920" height="1080"><SegmentTemplate timescale="1000" initialization="init_$RepresentationID$.mp4" media="seg_$Number%04d$.m4s" startNumber="1"><SegmentTimeline><S t="0" d="2000" r="2"/></SegmentTimeline></SegmentTemplate></Representation></AdaptationSet></Period></MPD>"#;
        let Ok(parsed) = parse_mpd(mpd, &base) else {
            return;
        };
        assert_eq!(parsed.representations.len(), 1);
        let r = &parsed.representations[0];
        assert_eq!(r.segments.len(), 3);
        assert_eq!(
            r.segments[2].url,
            "https://cdn.example.com/dash/seg_0003.m4s"
        );
    }
}
