//! Lock-free runtime counters shared across workers inside a single active job.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct JobMetrics {
    pub bytes_received: AtomicU64,
    pub retries: AtomicU64,
    pub stalls: AtomicU64,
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

    pub fn drain_received(&self) -> u64 {
        self.bytes_received.swap(0, Ordering::Relaxed)
    }
}
