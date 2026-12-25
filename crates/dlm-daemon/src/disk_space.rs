//! Free disk space probe used for status-bar telemetry and low-disk auto-pause guards.
//!
//! Phase 6: TTL-cached (`DiskSpaceCache`) so the 5 Hz progress broadcaster and
//! the queue pump never hammer `statvfs`/`GetDiskFreeSpaceExW`, with an
//! ancestor walk for not-yet-created save directories. Windows parity is
//! provided by `GetDiskFreeSpaceExW` via target-gated `windows-sys`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Walks `path` and its ancestors until an existing directory is found, so a
/// deeply nested `save_dir/foo/bar` that does not exist yet still resolves to
/// the volume that will hold it.
fn existing_ancestor(path: &Path) -> PathBuf {
    path.ancestors()
        .find(|p| p.as_os_str().is_empty() || p.exists())
        .map_or_else(|| path.to_path_buf(), Path::to_path_buf)
}

/// TTL cache of free-space probes keyed by canonical path.
#[derive(Debug)]
pub struct DiskSpaceCache {
    ttl: Duration,
    entries: Mutex<HashMap<PathBuf, (Instant, u64)>>,
}

impl DiskSpaceCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Remaining free bytes on the volume that will host `path` (cached).
    pub fn remaining_bytes(&self, path: &Path) -> Option<u64> {
        let target = existing_ancestor(path);
        if let Ok(map) = self.entries.lock()
            && let Some((at, free)) = map.get(&target)
            && at.elapsed() < self.ttl
        {
            return Some(*free);
        }
        let free = free_bytes_impl(&target)?;
        if let Ok(mut map) = self.entries.lock() {
            // Keep the map bounded: drop stale entries before inserting.
            map.retain(|_, (at, _)| at.elapsed() < self.ttl);
            map.insert(target, (Instant::now(), free));
        }
        Some(free)
    }
}

#[cfg(unix)]
fn free_bytes_impl(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    #[allow(unsafe_code)]
    // SAFETY: `c_path` is a valid NUL-terminated string and `stat` is a properly sized out-param.
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), stat.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    #[allow(unsafe_code)]
    // SAFETY: `statvfs` returned 0, so `stat` is initialized by the OS.
    let s = unsafe { stat.assume_init() };
    // Darwin libc: f_bavail is u32 while f_frsize/f_bsize are u64; Linux: all u64.
    #[cfg(target_os = "macos")]
    let avail = u64::from(s.f_bavail);
    #[cfg(not(target_os = "macos"))]
    let avail = s.f_bavail;
    let frsize = if s.f_frsize > 0 {
        s.f_frsize
    } else {
        s.f_bsize
    };
    avail.checked_mul(frsize)
}

#[cfg(windows)]
fn free_bytes_impl(path: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
    // `GetDiskFreeSpaceExW` wants an absolute, NUL-terminated wide path.
    let abs = std::fs::canonicalize(path).ok()?;
    let mut wide: Vec<u16> = abs.as_os_str().encode_wide().collect();
    // Strip the `\\?\` prefix canonicalize adds; plain Win32 paths are fine here.
    let prefix: Vec<u16> = r"\\?\".encode_utf16().collect();
    if wide.starts_with(&prefix) {
        wide.drain(..prefix.len());
    }
    wide.push(0);
    let mut avail: u64 = 0;
    #[allow(unsafe_code)]
    // SAFETY: `wide` is NUL-terminated and `avail` is a valid 8-byte out-param.
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &raw mut avail,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(avail)
}

#[cfg(test)]
#[allow(clippy::panic, clippy::expect_used)] // unit-test setup may abort on failure
mod tests {
    use super::*;

    #[test]
    fn remaining_bytes_and_ancestor_walk_work() {
        let cache = DiskSpaceCache::new(Duration::from_secs(5));
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("not_yet_created/sub");
        let a = cache.remaining_bytes(dir.path());
        let b = cache.remaining_bytes(&missing);
        assert!(a.is_some(), "existing dir must probe");
        assert_eq!(a, b, "ancestor walk must resolve to the same volume");
        // Second call must be served from the TTL cache (same answer).
        assert_eq!(cache.remaining_bytes(&missing), b);
        // A cached fresh probe of the temp dir equals the ancestor-walk probe.
        assert_eq!(cache.remaining_bytes(dir.path()), a);
    }
}
