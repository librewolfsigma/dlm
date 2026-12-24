//! Cross-platform free disk space probe with ancestor directory walk and 3s TTL cache.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Debug, Default)]
pub struct DiskSpaceCache {
    entry: Option<(PathBuf, Instant, Option<u64>)>,
}

impl DiskSpaceCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Drops the cached entry so the next `get` re-probes the disk.
    pub fn invalidate(&mut self) {
        self.entry = None;
    }

    pub fn get(&mut self, path: &Path) -> Option<u64> {
        const TTL: Duration = Duration::from_secs(3);
        if let Some((ref cached_path, at, val)) = self.entry
            && cached_path == path
            && at.elapsed() < TTL
        {
            return val;
        }
        let fresh = free_bytes_for_path(path);
        self.entry = Some((path.to_path_buf(), Instant::now(), fresh));
        fresh
    }
}

pub fn free_bytes_for_path(path: &Path) -> Option<u64> {
    let mut cur = Some(path);
    while let Some(p) = cur {
        if p.exists() {
            return free_bytes_impl(p);
        }
        cur = p.parent().filter(|parent| !parent.as_os_str().is_empty());
    }
    None
}

#[cfg(unix)]
fn free_bytes_impl(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::zeroed();
    #[allow(unsafe_code)]
    // SAFETY: `c_path` is NUL-terminated and `stat` is a writable out-param.
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), stat.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    #[allow(unsafe_code)]
    // SAFETY: `statvfs` returned 0, initializing `stat`.
    let s = unsafe { stat.assume_init() };
    // statvfs field widths differ per platform (macOS: u32, Linux: u64);
    // `u64::from` handles both without truncation.
    let avail = u64::from(s.f_bavail);
    let frsize = if s.f_frsize > 0 {
        u64::from(s.f_frsize)
    } else {
        u64::from(s.f_bsize)
    };
    avail.checked_mul(frsize)
}

#[cfg(windows)]
fn free_bytes_impl(path: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    wide.push(0);
    let mut avail: u64 = 0;
    #[allow(unsafe_code)]
    // SAFETY: `wide` is NUL-terminated UTF-16 and `avail` is a valid out-param.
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
