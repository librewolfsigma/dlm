//! RAII byte-budget semaphore enforcing hard global & per-job RAM limits.
//! Always acquire `global` BEFORE `job` to guarantee deadlock freedom.

use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Permits are denominated in 16 KiB units so large byte budgets fit inside `u32`.
const UNIT_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone)]
pub struct BufferBudget {
    sem: Arc<Semaphore>,
    max_units: u32,
}

#[derive(Debug)]
pub struct BudgetLease {
    _global: OwnedSemaphorePermit,
    _job: OwnedSemaphorePermit,
}

impl BufferBudget {
    pub fn new(max_bytes: usize) -> Self {
        let units = max_bytes.div_ceil(UNIT_BYTES).clamp(1, u32::MAX as usize) as u32;
        Self {
            sem: Arc::new(Semaphore::new(units as usize)),
            max_units: units,
        }
    }

    pub const fn unit_bytes() -> usize {
        UNIT_BYTES
    }

    pub const fn max_chunk_bytes(&self) -> usize {
        (self.max_units as usize).saturating_mul(UNIT_BYTES)
    }

    pub async fn acquire_pair(
        global: &Self,
        job: &Self,
        chunk_bytes: usize,
    ) -> Option<BudgetLease> {
        let raw_units = chunk_bytes.max(1).div_ceil(UNIT_BYTES);
        let max_allowed = global.max_units.min(job.max_units) as usize;
        let units = u32::try_from(raw_units.min(max_allowed)).unwrap_or(1);

        let g = Arc::clone(&global.sem)
            .acquire_many_owned(units)
            .await
            .ok()?;
        let j = Arc::clone(&job.sem).acquire_many_owned(units).await.ok()?;
        Some(BudgetLease {
            _global: g,
            _job: j,
        })
    }
}
