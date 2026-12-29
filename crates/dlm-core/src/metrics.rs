//! Lock-free runtime counters shared across workers inside a single active job.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct JobMetrics {
    pub bytes_received: AtomicU64,
    pub retries: AtomicU64,
    pub stalls: AtomicU64,
    pub race_launches: AtomicU64,
    pub race_takeovers: AtomicU64,
    pub race_discarded_bytes: AtomicU64,
}

impl JobMetrics {
    pub fn add_bytes(&self, n: u64) {
        self.bytes_received.fetch_add(n, Ordering::Relaxed);
    }

    pub fn add_retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_stall(&self) {
        self.stalls.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_race(&self) {
        self.race_launches.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_race_takeover(&self) {
        self.race_takeovers.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add_race_discarded(&self, n: u64) {
        self.race_discarded_bytes.fetch_add(n, Ordering::Relaxed);
    }

    pub fn drain_received(&self) -> u64 {
        self.bytes_received.swap(0, Ordering::Relaxed)
    }

    /// Snapshot of every counter, in field order
    /// `(received, retries, stalls, races, takeovers, race_discarded_bytes)`.
    pub fn summary(&self) -> (u64, u64, u64, u64, u64, u64) {
        (
            self.bytes_received.load(Ordering::Relaxed),
            self.retries.load(Ordering::Relaxed),
            self.stalls.load(Ordering::Relaxed),
            self.race_launches.load(Ordering::Relaxed),
            self.race_takeovers.load(Ordering::Relaxed),
            self.race_discarded_bytes.load(Ordering::Relaxed),
        )
    }
}
