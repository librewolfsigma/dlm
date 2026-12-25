//! Exponential backoff with lock-free deterministic jitter and `Retry-After` parsing.

use reqwest::header::HeaderMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

static JITTER_SEQ: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

pub fn backoff_delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
    if let Some(d) = retry_after {
        return d.clamp(Duration::from_secs(1), Duration::from_secs(120));
    }
    let exp = attempt.min(6);
    let base_ms = 500u64.saturating_mul(1u64 << exp).min(30_000);
    let jitter_ms = next_pseudo_u64() % (base_ms / 4).max(1);
    Duration::from_millis(base_ms + jitter_ms)
}

pub fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let secs: u64 = raw.trim().parse().ok()?;
    Some(Duration::from_secs(secs))
}

fn next_pseudo_u64() -> u64 {
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(17, |d| u64::from(d.subsec_nanos()));
    let mut x = JITTER_SEQ.fetch_add(0xD1B5_4A32_D192_ED03, Ordering::Relaxed) ^ seed;
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}
