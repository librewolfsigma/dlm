//! Bounded per-job slab pool eliminating `512 KiB` allocator churn and `BytesMut` doubling.
//!
//! Safety contracts:
//! - Every `PooledBuf` has a single exclusive owner (zero aliasing, zero `unsafe`).
//! - `Drop` returns exact-capacity slabs straight back to the pool once `disk_writer`
//!   finishes `write_all_at` (or immediately on cancel/discard/error).
//! - Calling `pool.close()` on job exit drops all idle slabs so RAM returns to zero.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct PoolInner {
    idle: Vec<Vec<u8>>,
    closed: bool,
}

#[derive(Debug)]
pub struct BufferPool {
    slot_bytes: usize,
    max_idle: usize,
    inner: Mutex<PoolInner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BufferPool {
    pub fn new(slot_bytes: usize, max_idle: usize) -> Arc<Self> {
        Arc::new(Self {
            slot_bytes: slot_bytes.max(1),
            max_idle: max_idle.max(1),
            inner: Mutex::new(PoolInner {
                idle: Vec::with_capacity(max_idle.min(16)),
                closed: false,
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        })
    }

    pub const fn slot_bytes(&self) -> usize {
        self.slot_bytes
    }

    pub fn take(self: &Arc<Self>) -> PooledBuf {
        let reused = self
            .inner
            .lock()
            .ok()
            .and_then(|mut g| (!g.closed).then(|| g.idle.pop()).flatten());
        let buf = if let Some(mut b) = reused {
            self.hits.fetch_add(1, Ordering::Relaxed);
            b.clear();
            b
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            Vec::with_capacity(self.slot_bytes)
        };
        PooledBuf {
            buf,
            start: 0,
            end: 0,
            pool: Some(Arc::clone(self)),
        }
    }

    fn return_buf(&self, mut buf: Vec<u8>) {
        if buf.capacity() != self.slot_bytes {
            return;
        }
        buf.clear();
        if let Ok(mut g) = self.inner.lock()
            && !g.closed
            && g.idle.len() < self.max_idle
        {
            g.idle.push(buf);
        }
    }

    /// Marks the pool closed and immediately drops all idle slabs.
    pub fn close(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            g.idle.clear();
            g.idle.shrink_to_fit();
        }
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}

/// Owned byte buffer with O(1) front/back slicing and automatic pool return on `Drop`.
pub struct PooledBuf {
    buf: Vec<u8>,
    start: usize,
    end: usize,
    pool: Option<Arc<BufferPool>>,
}

impl Default for PooledBuf {
    fn default() -> Self {
        Self::empty()
    }
}

impl fmt::Debug for PooledBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledBuf")
            .field("len", &self.len())
            .field("capacity", &self.buf.capacity())
            .field("pooled", &self.pool.is_some())
            .finish_non_exhaustive()
    }
}

impl PooledBuf {
    pub const fn empty() -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            end: 0,
            pool: None,
        }
    }

    pub fn empty_with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
            start: 0,
            end: 0,
            pool: None,
        }
    }

    pub fn unpooled(data: Vec<u8>) -> Self {
        let len = data.len();
        Self {
            buf: data,
            start: 0,
            end: len,
            pool: None,
        }
    }

    pub fn len(&self) -> usize {
        self.end.saturating_sub(self.start)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }

    /// Appends bytes strictly within remaining capacity (never triggers reallocation).
    /// Returns the number of bytes actually copied.
    pub fn extend_within_capacity(&mut self, src: &[u8]) -> usize {
        let room = self.buf.capacity().saturating_sub(self.end);
        let take = src.len().min(room);
        if take > 0 {
            self.buf.extend_from_slice(&src[..take]);
            self.end = self.buf.len();
        }
        take
    }

    /// Zero-copy view adjustment matching `claim_write_at`'s `skip_front` and `accepted_len`.
    pub fn slice_in_place(&mut self, skip_front: usize, accepted_len: usize) {
        let new_start = self.start.saturating_add(skip_front).min(self.end);
        let new_end = new_start.saturating_add(accepted_len).min(self.end);
        self.start = new_start;
        self.end = new_end;
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        if let Some(pool) = self.pool.take() {
            pool.return_buf(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_exact_slab_and_frees_on_close() {
        let pool = BufferPool::new(1024, 2);
        let mut a = pool.take();
        assert_eq!(a.capacity(), 1024);
        assert_eq!(a.extend_within_capacity(&[1u8; 600]), 600);
        assert_eq!(a.extend_within_capacity(&[2u8; 600]), 424); // never grows past 1024!
        assert_eq!(a.capacity(), 1024);
        a.slice_in_place(100, 200);
        assert_eq!(a.len(), 200);
        drop(a);

        let b = pool.take();
        assert_eq!(b.capacity(), 1024);
        assert_eq!(pool.stats(), (1, 1));
        drop(b);

        pool.close();
        let c = pool.take();
        assert_eq!(pool.stats(), (1, 2)); // closed pool never serves stale slab
        drop(c);
    }
}
