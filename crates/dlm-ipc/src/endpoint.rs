//! Deterministic per-user OS paths for daemon DB, token, logs, and IPC endpoint.

use crate::error::IpcError;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct IpcPaths {
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub token_path: PathBuf,
    pub log_path: PathBuf,
    pub default_downloads_dir: PathBuf,
    /// Windows: `\\.\pipe\dlm-ipc-<user>-v1` | Unix: filesystem socket path.
    pub endpoint: String,
    #[cfg(unix)]
    pub socket_path: PathBuf,
}

pub fn resolve_paths() -> Result<IpcPaths, IpcError> {
    let data_dir = resolve_data_dir();
    let db_path = data_dir.join("dlm.db");
    let token_path = data_dir.join("ipc.token");
    let log_path = data_dir.join("daemon.log");
    let default_downloads_dir = resolve_downloads_dir(&data_dir);

    #[cfg(windows)]
    let endpoint = {
        let user_raw = std::env::var("USERNAME").unwrap_or_else(|_| "user".to_owned());
        let user_safe: String = user_raw
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
            .take(32)
            .collect();
        let tag = if user_safe.is_empty() {
            "user"
        } else {
            &user_safe
        };
        format!(r"\\.\pipe\dlm-ipc-{tag}-v1")
    };

    #[cfg(unix)]
    let (socket_path, endpoint) = {
        let preferred_dir = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .map_or_else(|| data_dir.clone(), |p| p.join("dlm"));
        let candidate = preferred_dir.join("daemon.sock");
        // macOS sockaddr_un.sun_path limit is 104 bytes (Linux is 108); leave headroom.
        let sock = if candidate.as_os_str().len() < 100 {
            candidate
        } else {
            let uid = current_uid();
            PathBuf::from(format!("/tmp/dlm-{uid}/daemon.sock"))
        };
        if sock.as_os_str().len() >= 100 {
            return Err(IpcError::PathTooLong(sock.as_os_str().len()));
        }
        let ep = sock.to_string_lossy().into_owned();
        (sock, ep)
    };

    Ok(IpcPaths {
        data_dir,
        db_path,
        token_path,
        log_path,
        default_downloads_dir,
        endpoint,
        #[cfg(unix)]
        socket_path,
    })
}

pub fn ensure_private_dir(dir: &Path) -> Result<(), IpcError> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn resolve_data_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("dlm");
        }
        // Tail expression: on Windows this block is the whole fn body.
        std::env::temp_dir().join("dlm")
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join("Library")
                .join("Application Support")
                .join("dlm");
        }
        // Tail expression: on macOS this block is the whole fn body.
        std::env::temp_dir().join("dlm")
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        if let Some(xdg) = std::env::var_os("XDG_STATE_HOME") {
            let p = PathBuf::from(xdg);
            if p.is_absolute() {
                return p.join("dlm");
            }
        }
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(".local").join("state").join("dlm");
        }
        std::env::temp_dir().join("dlm")
    }
}

fn resolve_downloads_dir(fallback_data_dir: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE") {
            return PathBuf::from(profile).join("Downloads");
        }
    }
    #[cfg(unix)]
    {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join("Downloads");
        }
    }
    fallback_data_dir.join("downloads")
}

#[cfg(unix)]
fn current_uid() -> u32 {
    // SAFETY: Fallback uses getuid; keep crate forbid(unsafe_code) clean by reading UID env or
    // using std::fs::metadata on /proc/self on Linux when possible.
    if let Ok(meta) = std::fs::metadata("/proc/self") {
        use std::os::unix::fs::MetadataExt;
        return meta.uid();
    }
    if let Ok(uid_s) = std::env::var("UID")
        && let Ok(u) = uid_s.parse::<u32>()
    {
        return u;
    }
    std::env::var("USER").ok().map_or(0, |s| {
        s.bytes().fold(0u32, |acc, b| {
            acc.wrapping_mul(31).wrapping_add(u32::from(b))
        })
    })
}
