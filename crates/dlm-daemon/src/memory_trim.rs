//! Returns retained allocator arenas to the OS when all downloads go idle.

pub fn trim_idle_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        #[allow(unsafe_code)]
        // SAFETY: glibc's malloc_trim(0) is thread-safe and has no Rust aliasing invariants.
        unsafe {
            let _ = libc::malloc_trim(0);
        }
    }
}
