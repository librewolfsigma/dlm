//! RFC 5987 / RFC 6266 Content-Disposition parser and OS-safe filename sanitizer.
//! Defends against path traversal, Windows reserved names, `BiDi` RLO spoofing,
//! null bytes, and UTF-8 boundary corruption (including compound `.tar.*` extensions).

const COMPOUND_EXTS: &[&str] = &[".tar.gz", ".tar.bz2", ".tar.xz", ".tar.zst"];
const MAX_FILENAME_BYTES: usize = 200; // leaves headroom for `.dlmpart` inside 255-byte FS limits

/// Percent-decodes RFC 3986 / RFC 5987 byte sequences safely.
pub fn percent_decode_utf8(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses `Content-Disposition`, prioritizing `filename*` per RFC 6266 §4.3.
pub fn parse_content_disposition(header_value: &str) -> Option<String> {
    let mut filename_star: Option<String> = None;
    let mut filename_plain: Option<String> = None;

    for param in split_disposition_params(header_value) {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim();
        if key == "filename*" {
            filename_star = parse_ext_value(val);
        } else if key == "filename" {
            filename_plain = Some(unquote_header_value(val));
        }
    }

    filename_star
        .or(filename_plain)
        .map(|s| s.chars().filter(|c| !c.is_control()).collect::<String>())
        .filter(|s| !s.trim().is_empty())
}

fn split_disposition_params(input: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && in_quotes {
            escaped = true;
        } else if ch == '"' {
            in_quotes = !in_quotes;
        } else if ch == ';' && !in_quotes {
            out.push(&input[start..idx]);
            start = idx + 1;
        }
    }
    if start <= input.len() {
        out.push(&input[start..]);
    }
    out
}

fn unquote_header_value(val: &str) -> String {
    let Some(inner) = val.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
        return val.to_owned();
    };
    let mut out = String::with_capacity(inner.len());
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else {
            out.push(ch);
        }
    }
    out
}

fn parse_ext_value(val: &str) -> Option<String> {
    let mut parts = val.splitn(3, '\'');
    let charset = parts.next()?.trim().to_ascii_lowercase();
    let _lang = parts.next()?;
    let encoded = parts.next()?;
    if charset == "utf-8" || charset == "utf8" {
        Some(percent_decode_utf8(encoded))
    } else if charset == "iso-8859-1" {
        let bytes = percent_decode_bytes(encoded);
        Some(bytes.into_iter().map(char::from).collect())
    } else {
        Some(percent_decode_utf8(encoded))
    }
}

fn percent_decode_bytes(input: &str) -> Vec<u8> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

pub fn filename_from_url(url: &url::Url) -> Option<String> {
    let seg = url
        .path_segments()
        .and_then(|mut s| s.next_back())
        .filter(|s| !s.is_empty())?;
    let decoded = percent_decode_utf8(seg);
    let trimmed = decoded.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

pub fn sanitize_filename(raw: &str) -> String {
    sanitize_filename_with_limit(raw, MAX_FILENAME_BYTES)
}

pub fn sanitize_filename_with_limit(raw: &str, max_bytes: usize) -> String {
    // Strip any directory prefix across both POSIX and Windows separators.
    let tail = raw.rsplit(['/', '\\']).next().unwrap_or(raw);

    let mut cleaned = String::with_capacity(tail.len());
    for ch in tail.chars() {
        let cp = ch as u32;
        // Strip ASCII controls + Unicode BiDi overrides/isolates/marks (prevents RLO extension spoofing).
        if cp <= 0x1F
            || cp == 0x7F
            || (0x202A..=0x202E).contains(&cp)
            || (0x2066..=0x2069).contains(&cp)
            || matches!(cp, 0x200E | 0x200F | 0x061C)
        {
            continue;
        }
        if matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
            cleaned.push('_');
        } else {
            cleaned.push(ch);
        }
    }

    let mut s = cleaned.trim().trim_end_matches(['.', ' ']).to_owned();
    if s.is_empty() {
        return "download".to_owned();
    }

    let stem = s
        .split('.')
        .next()
        .map(|p| p.trim_end().to_ascii_uppercase())
        .unwrap_or_default();
    if is_windows_reserved(&stem) {
        s.insert(0, '_');
    }

    if s.len() > max_bytes {
        let ext = extract_preserved_ext(&s);
        let base_end = s.len().saturating_sub(ext.len());
        let base = &s[..base_end];
        let budget = max_bytes.saturating_sub(ext.len());

        let mut cut = 0usize;
        for (idx, ch) in base.char_indices() {
            let next = idx + ch.len_utf8();
            if next > budget {
                break;
            }
            cut = next;
        }
        let truncated = base[..cut].trim_end_matches(['.', ' ']);
        let mut out = if truncated.is_empty() {
            "download".to_owned()
        } else {
            truncated.to_owned()
        };
        out.push_str(ext);
        return out;
    }

    s
}

fn extract_preserved_ext(s: &str) -> &str {
    let lower = s.to_ascii_lowercase();
    for ce in COMPOUND_EXTS {
        if lower.ends_with(ce) && s.len() > ce.len() {
            return &s[s.len() - ce.len()..];
        }
    }
    if let Some(dot) = s.rfind('.') {
        if dot > 0 && s.len() - dot <= 32 {
            return &s[dot..];
        }
    }
    ""
}

fn is_windows_reserved(stem_upper: &str) -> bool {
    matches!(
        stem_upper,
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

pub fn file_extension_lower(name: &str) -> Option<String> {
    let ext = extract_preserved_ext(name);
    let stripped = ext.strip_prefix('.')?;
    if stripped.is_empty() {
        None
    } else {
        Some(stripped.to_ascii_lowercase())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_attacks_and_persian() {
        assert_eq!(sanitize_filename("../../../etc/passwd"), "passwd");
        assert_eq!(sanitize_filename(r"C:\Windows\CON.exe"), "_CON.exe");
        assert_eq!(sanitize_filename("COM1 .txt"), "_COM1 .txt");
        assert_eq!(
            sanitize_filename("invoice\u{202E}gpj.exe"),
            "invoicegpj.exe"
        );
        assert_eq!(
            sanitize_filename("report:final?.pdf   .."),
            "report_final_.pdf"
        );
        assert_eq!(sanitize_filename("فایل تست.zip"), "فایل تست.zip");
        assert_eq!(sanitize_filename("   ...  "), "download");
        assert_eq!(sanitize_filename("foo\0bar.bin"), "foobar.bin");
    }

    #[test]
    fn preserves_compound_ext_on_utf8_truncate() {
        let long_fa = format!("{}.tar.gz", "فایل".repeat(40));
        let res = sanitize_filename(&long_fa);
        assert!(res.len() <= MAX_FILENAME_BYTES);
        assert!(res.ends_with(".tar.gz"));
    }

    #[test]
    fn parses_rfc6266_filename_star_first() {
        let hdr =
            r#"attachment; filename="fallback.zip"; filename*=UTF-8''%D9%81%D8%A7%DB%8C%D9%84.zip"#;
        assert_eq!(parse_content_disposition(hdr).as_deref(), Some("فایل.zip"));
    }
}
