//! Exact integer debt-based token-bucket speed limiter.
//! Supports live rate updates without restarting active downloads,
//! zero floating-point drift, and never holds a lock across `.await`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, watch};

const MAX_REFILL_WINDOW_NS: u128 = 10_000_000_000; // 10 seconds
const MIN_BURST_BYTES: i128 = 64 * 1024;
const MAX_SLEEP_SLICE: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct Bucket {
    available_bytes: i128,
    last_refill: Instant,
}

#[derive(Debug)]
pub struct SpeedLimiter {
    /// `0` means unlimited.
    rate_bps: AtomicU64,
    bucket: Mutex<Bucket>,
}

impl SpeedLimiter {
    pub fn new(initial_rate_bps: Option<u64>) -> Arc<Self> {
        let rate = initial_rate_bps.unwrap_or(0);
        Arc::new(Self {
            rate_bps: AtomicU64::new(rate),
            bucket: Mutex::new(Bucket {
                available_bytes: burst_for(rate),
                last_refill: Instant::now(),
            }),
        })
    }

    pub fn set_rate(&self, bytes_per_sec: Option<u64>) {
        self.rate_bps
            .store(bytes_per_sec.unwrap_or(0), Ordering::Relaxed);
    }

    pub fn rate(&self) -> Option<u64> {
        match self.rate_bps.load(Ordering::Relaxed) {
            0 => None,
            n => Some(n),
        }
    }

    /// Waits until `bytes` are permitted by the token bucket, or returns early if cancelled.
    pub async fn acquire(&self, bytes: usize, cancel: &mut watch::Receiver<bool>) {
        let rate = self.rate_bps.load(Ordering::Relaxed);
        if rate == 0 || bytes == 0 {
            return;
        }

        let mut remaining_wait = {
            let mut b = self.bucket.lock().await;
            let now = Instant::now();
            let elapsed_ns = now
                .duration_since(b.last_refill)
                .as_nanos()
                .min(MAX_REFILL_WINDOW_NS);
            let refill = (elapsed_ns.saturating_mul(u128::from(rate))) / 1_000_000_000u128;
            let burst = burst_for(rate);
            b.available_bytes = b
                .available_bytes
                .saturating_add(i128::try_from(refill).unwrap_or(i128::MAX))
                .min(burst);
            b.last_refill = now;
            b.available_bytes = b.available_bytes.saturating_sub(bytes as i128);

            if b.available_bytes >= 0 {
                return;
            }
            let deficit = (-b.available_bytes) as u128;
            let wait_ns = (deficit.saturating_mul(1_000_000_000u128)) / u128::from(rate);
            Duration::from_nanos(u64::try_from(wait_ns).unwrap_or(u64::MAX))
        };

        // Sleep in short slices so turning off the speed limit takes effect immediately.
        while !remaining_wait.is_zero() {
            if self.rate_bps.load(Ordering::Relaxed) == 0 || *cancel.borrow() {
                return;
            }
            let slice = remaining_wait.min(MAX_SLEEP_SLICE);
            tokio::select! {
                () = tokio::time::sleep(slice) => {
                    remaining_wait = remaining_wait.saturating_sub(slice);
                }
                _ = cancel.changed() => return,
            }
        }
    }
}

fn burst_for(rate: u64) -> i128 {
    i128::from(rate / 4).max(MIN_BURST_BYTES)
}
