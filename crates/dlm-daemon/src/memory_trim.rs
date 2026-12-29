//! Returns retained allocator arenas to the OS when all downloads go idle.
//! Called only at the four empty-active-map sites in `app.rs` (zero hot-path cost).

pub fn trim_idle_memory() {
    #[allow(unsafe_code)]
    // SAFETY: `mi_collect(true)` is thread-safe and forces mimalloc to collect
    // and purge abandoned/free segments back to the OS on Linux, Windows, and macOS.
    unsafe {
        libmimalloc_sys::mi_collect(true);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        #[allow(unsafe_code)]
        // SAFETY: glibc's `malloc_trim(0)` is thread-safe and covers C libs (e.g. SQLite/OS).
        unsafe {
            let _ = libc::malloc_trim(0);
        }
    }
}
