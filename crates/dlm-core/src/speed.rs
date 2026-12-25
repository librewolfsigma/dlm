//! Smooth EWMA transfer speed & ETA estimator.

use std::time::Instant;

#[derive(Debug)]
pub struct SpeedEstimator {
    last_sample: Instant,
    bytes_since_sample: u64,
    ewma_bps: f64,
    initialized: bool,
}

impl SpeedEstimator {
    pub fn new() -> Self {
        Self {
            last_sample: Instant::now(),
            bytes_since_sample: 0,
            ewma_bps: 0.0,
            initialized: false,
        }
    }

    pub fn record(&mut self, bytes: u64) {
        self.bytes_since_sample = self.bytes_since_sample.saturating_add(bytes);
    }

    pub fn sample(&mut self) -> u64 {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_sample).as_secs_f64();
        if elapsed < 0.25 {
            return self.ewma_bps.round() as u64;
        }
        let inst = self.bytes_since_sample as f64 / elapsed;
        self.bytes_since_sample = 0;
        self.last_sample = now;

        if self.initialized {
            const ALPHA: f64 = 0.35;
            self.ewma_bps = ALPHA * inst + (1.0 - ALPHA) * self.ewma_bps;
        } else {
            self.ewma_bps = inst;
            self.initialized = true;
        }
        self.ewma_bps.round().max(0.0) as u64
    }

    pub fn eta_seconds(speed_bps: u64, downloaded: u64, total: Option<u64>) -> Option<u64> {
        let t = total?;
        if speed_bps == 0 {
            return None;
        }
        let rem = t.saturating_sub(downloaded);
        Some(rem / speed_bps)
    }
}

impl Default for SpeedEstimator {
    fn default() -> Self {
        Self::new()
    }
}
