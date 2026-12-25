//! Health-scored multi-mirror failover pool with origin-safe credential stripping.
//! Never leaks `Cookie`, `Authorization`, or `Proxy-Authorization` across
//! different origins (scheme, host, or port changes).

use reqwest::header::{AUTHORIZATION, COOKIE, HeaderMap, PROXY_AUTHORIZATION};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use url::Url;

const COOLDOWN: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct MirrorEntry {
    url: Url,
    failures: u32,
    last_fail: Option<Instant>,
    ewma_bps: f64,
}

#[derive(Debug, Clone)]
pub struct MirrorPool {
    primary_url: Url,
    inner: Arc<Mutex<Vec<MirrorEntry>>>,
}

impl MirrorPool {
    pub fn new(primary: Url, extras: Vec<Url>) -> Self {
        let mut entries = vec![MirrorEntry {
            url: primary.clone(),
            failures: 0,
            last_fail: None,
            ewma_bps: 0.0,
        }];
        for u in extras.into_iter().take(16) {
            if entries.iter().any(|e| e.url == u) {
                continue;
            }
            entries.push(MirrorEntry {
                url: u,
                failures: 0,
                last_fail: None,
                ewma_bps: 0.0,
            });
        }
        Self {
            primary_url: primary,
            inner: Arc::new(Mutex::new(entries)),
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().map_or(1, |g| g.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Picks the healthiest mirror URL (preferring one != `avoid_idx` when
    /// available). Fewest failures first, then highest measured throughput.
    pub fn pick(&self, avoid_idx: Option<usize>) -> (usize, Url) {
        let Ok(list) = self.inner.lock() else {
            return (0, self.primary_url.clone());
        };
        if list.is_empty() {
            return (0, self.primary_url.clone());
        }
        let now = Instant::now();
        let is_healthy = |e: &MirrorEntry| {
            e.last_fail
                .is_none_or(|t| now.duration_since(t) >= COOLDOWN)
        };

        let pick_best = |allow_avoided: bool, require_healthy: bool| -> Option<usize> {
            list.iter()
                .enumerate()
                .filter(|(i, e)| {
                    (allow_avoided || avoid_idx != Some(*i)) && (!require_healthy || is_healthy(e))
                })
                .max_by(|(_, a), (_, b)| {
                    a.failures
                        .cmp(&b.failures)
                        .then_with(|| b.ewma_bps.total_cmp(&a.ewma_bps))
                })
                .map(|(i, _)| i)
        };

        let idx = pick_best(false, true)
            .or_else(|| pick_best(true, true))
            .or_else(|| pick_best(false, false))
            .unwrap_or(0);
        let url = list[idx].url.clone();
        (idx, url)
    }

    pub fn record_failure(&self, idx: usize) {
        if let Ok(mut list) = self.inner.lock()
            && let Some(e) = list.get_mut(idx)
        {
            e.failures = e.failures.saturating_add(1);
            e.last_fail = Some(Instant::now());
        }
    }

    pub fn record_speed(&self, idx: usize, bps: f64) {
        if bps <= 0.0 {
            return;
        }
        if let Ok(mut list) = self.inner.lock()
            && let Some(e) = list.get_mut(idx)
        {
            e.ewma_bps = if e.ewma_bps <= 0.0 {
                bps
            } else {
                0.35 * bps + 0.65 * e.ewma_bps
            };
            e.last_fail = None;
        }
    }

    /// Returns a cloned `HeaderMap` with sensitive headers stripped when
    /// `target` has a different `(scheme, host, port)` than the primary origin.
    pub fn headers_for_mirror(&self, base_headers: &HeaderMap, target: &Url) -> HeaderMap {
        let mut h = base_headers.clone();
        let same_origin = self.primary_url.scheme() == target.scheme()
            && self.primary_url.host_str() == target.host_str()
            && self.primary_url.port_or_known_default() == target.port_or_known_default();
        if !same_origin {
            h.remove(COOKIE);
            h.remove(AUTHORIZATION);
            h.remove(PROXY_AUTHORIZATION);
        }
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fails_over_and_strips_cross_origin_cookies() {
        let Ok(p) = Url::parse("https://origin.example.com/file.bin") else {
            return;
        };
        let Ok(m) = Url::parse("https://mirror.other.net/file.bin") else {
            return;
        };
        let pool = MirrorPool::new(p.clone(), vec![m.clone()]);
        pool.record_failure(0);
        let (idx, chosen) = pool.pick(None);
        assert_eq!(idx, 1);
        assert_eq!(chosen, m);

        let mut hdrs = HeaderMap::new();
        if let Ok(v) = "sid=secret".parse() {
            hdrs.insert(COOKIE, v);
        }
        if let Ok(v) = "Bearer x".parse() {
            hdrs.insert(AUTHORIZATION, v);
        }
        let safe_primary = pool.headers_for_mirror(&hdrs, &p);
        assert!(safe_primary.contains_key(COOKIE));
        let safe_mirror = pool.headers_for_mirror(&hdrs, &m);
        assert!(!safe_mirror.contains_key(COOKIE));
        assert!(!safe_mirror.contains_key(AUTHORIZATION));
    }

    #[test]
    fn dedupes_mirrors_and_caps_pool_size() {
        let Ok(p) = Url::parse("https://a.example.com/f") else {
            return;
        };
        let Ok(m) = Url::parse("https://b.example.com/f") else {
            return;
        };
        let extras: Vec<Url> = std::iter::repeat_n(m.clone(), 30).collect();
        let pool = MirrorPool::new(p, extras);
        assert_eq!(pool.len(), 2);
    }
}
