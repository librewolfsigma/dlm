//! Adaptive per-host concurrency caps that back off automatically on HTTP 429/503.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(120);

#[derive(Debug)]
struct HostEntry {
    cap: u8,
    last_rate_limit: Instant,
    /// Manual per-host cap installed by the host-rules editor; never expires.
    manual: Option<u8>,
}

impl Default for HostEntry {
    fn default() -> Self {
        Self {
            cap: u8::MAX,
            last_rate_limit: Instant::now(),
            manual: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct HostPolicyRegistry {
    inner: Arc<Mutex<HashMap<String, HostEntry>>>,
}

impl HostPolicyRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn effective_connections(&self, host: &str, requested: u8) -> u8 {
        let req = requested.clamp(1, 32);
        let Ok(map) = self.inner.lock() else {
            return req;
        };
        let Some(entry) = map.get(host) else {
            return req;
        };
        // Manual overrides never expire with the 429/503 cooldown.
        if let Some(manual) = entry.manual {
            return req.min(manual);
        }
        if entry.last_rate_limit.elapsed() >= RATE_LIMIT_COOLDOWN {
            req
        } else {
            req.min(entry.cap)
        }
    }

    /// Read helper so `dlm-daemon` persists learned 429/503 caps across
    /// restarts via `upsert_host_cap`.
    pub fn current_cap_override(&self, host: &str) -> Option<u8> {
        let map = self.inner.lock().ok()?;
        map.get(&host.to_ascii_lowercase()).map(|e| e.cap)
    }

    /// Installs or clears a manual per-host connection cap (host-rules editor).
    /// `None` removes the override so adaptive 429/503 learning applies again.
    pub fn set_manual_cap(&self, host: &str, cap: Option<u8>) {
        let Ok(mut map) = self.inner.lock() else {
            return;
        };
        let key = host.trim().to_ascii_lowercase();
        match cap {
            Some(c) => {
                let capped = c.clamp(1, 32);
                let entry = map.entry(key).or_default();
                // The override lives in `manual` only; the learned cap is kept
                // intact so clearing the override restores adaptive behaviour.
                entry.manual = Some(capped);
            }
            None => {
                if let Some(entry) = map.get_mut(&key) {
                    entry.manual = None;
                }
            }
        }
    }

    /// Halves the per-host cap (down to 1) when a server returns 429/503.
    pub fn record_rate_limit(&self, host: &str, current_cap: u8) -> u8 {
        let next_cap = (current_cap / 2).max(1);
        if let Ok(mut map) = self.inner.lock() {
            let entry = map.entry(host.to_ascii_lowercase()).or_default();
            entry.cap = entry.cap.min(next_cap).max(1);
            entry.last_rate_limit = Instant::now();
            return entry.cap;
        }
        next_cap
    }

    /// Restores a persisted host cap at daemon startup without triggering a
    /// fresh cooldown window for stale (old) 429 timestamps.
    pub fn seed_host_cap(&self, host: &str, cap: u8, last_429_at: Option<i64>) {
        let Some(ts) = last_429_at else {
            return;
        };
        // Only honor caps whose 429 is still inside the cooldown window;
        // older entries have naturally expired and must not throttle a restart.
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        let age_secs = (now_secs - ts).clamp(0, i64::from(i32::MAX)) as u64;
        if age_secs >= RATE_LIMIT_COOLDOWN.as_secs() {
            return;
        }
        if let Ok(mut map) = self.inner.lock() {
            let entry = map.entry(host.to_ascii_lowercase()).or_default();
            entry.cap = entry.cap.min(cap.clamp(1, 32)).max(1);
            entry.last_rate_limit = Instant::now();
        }
    }

    /// Snapshots every host whose learned cap is still inside the cooldown
    /// window (or has a manual override) so the daemon can persist them with
    /// `upsert_host_cap` across restarts.
    pub fn snapshot_active_caps(&self) -> Vec<(String, u8)> {
        let Ok(map) = self.inner.lock() else {
            return Vec::new();
        };
        map.iter()
            .filter_map(|(h, e)| {
                let cap = e.manual.unwrap_or(e.cap);
                (e.manual.is_some() || e.last_rate_limit.elapsed() < RATE_LIMIT_COOLDOWN)
                    .then(|| (h.clone(), cap))
            })
            .filter(|(_, cap)| *cap < u8::MAX)
            .collect()
    }
}
