//! Safe batch URL range expansion (`https://ex.com/img_[01..10:1].jpg`, max 500 URLs).

use dlm_core::HttpClient;

pub const MAX_BATCH_URLS: usize = 500;

pub fn expand_batch_pattern(pattern: &str) -> Result<Vec<String>, &'static str> {
    let trimmed = pattern.trim();
    if trimmed.is_empty() {
        return Err("empty URL pattern");
    }

    let Some(open) = trimmed.find('[') else {
        HttpClient::validate_url(trimmed).map_err(|_| "invalid HTTP/HTTPS URL")?;
        return Ok(vec![trimmed.to_owned()]);
    };
    let Some(close_rel) = trimmed[open + 1..].find(']') else {
        return Err("unclosed `[` in batch pattern");
    };
    let close = open + 1 + close_rel;
    let spec = &trimmed[open + 1..close];
    let (range_part, step_part) = spec.split_once(':').unwrap_or((spec, "1"));
    let (start_s, end_s) = range_part
        .split_once("..")
        .ok_or("expected `[start..end]` or `[start..end:step]`")?;

    let start: u64 = start_s.trim().parse().map_err(|_| "invalid range start")?;
    let end: u64 = end_s.trim().parse().map_err(|_| "invalid range end")?;
    let step: u64 = step_part.trim().parse().map_err(|_| "invalid range step")?;
    if step == 0 || end < start {
        return Err("invalid range bounds");
    }
    let count = (end - start) / step + 1;
    if count > MAX_BATCH_URLS as u64 {
        return Err("batch expands to more than 500 URLs");
    }

    let pad_width = if start_s.trim().starts_with('0') {
        start_s.trim().len()
    } else {
        0
    };
    let prefix = &trimmed[..open];
    let suffix = &trimmed[close + 1..];

    let mut out = Vec::with_capacity(count as usize);
    let mut cur = start;
    while cur <= end {
        let num = if pad_width > 0 {
            format!("{cur:0pad_width$}", pad_width = pad_width.min(20))
        } else {
            cur.to_string()
        };
        let url = format!("{prefix}{num}{suffix}");
        HttpClient::validate_url(&url).map_err(|_| "expanded URL is invalid HTTP/HTTPS")?;
        out.push(url);
        match cur.checked_add(step) {
            Some(n) => cur = n,
            None => break,
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_padded_range() {
        let urls = expand_batch_pattern("https://ex.com/img_[01..03].jpg").unwrap_or_default();
        assert_eq!(
            urls,
            vec![
                "https://ex.com/img_01.jpg".to_owned(),
                "https://ex.com/img_02.jpg".to_owned(),
                "https://ex.com/img_03.jpg".to_owned(),
            ]
        );
    }

    #[test]
    fn expands_step_and_plain_url() {
        let urls = expand_batch_pattern("https://ex.com/f_[1..5:2].bin").unwrap_or_default();
        assert_eq!(urls.len(), 3);
        assert_eq!(
            urls.last().map(String::as_str),
            Some("https://ex.com/f_5.bin")
        );
        let one = expand_batch_pattern("https://ex.com/a.zip").unwrap_or_default();
        assert_eq!(one.len(), 1);
    }

    #[test]
    fn rejects_overflows_and_bad_input() {
        assert!(expand_batch_pattern("https://ex.com/f_[1..999999].bin").is_err());
        assert!(expand_batch_pattern("https://ex.com/f_[9..1].bin").is_err());
        assert!(expand_batch_pattern("https://ex.com/f_[1..9:0].bin").is_err());
        assert!(expand_batch_pattern("https://ex.com/f_[1..9").is_err());
        assert!(expand_batch_pattern("file:///etc/passwd").is_err());
    }
}
