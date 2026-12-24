//! Safe, shell-free external tool discovery and bounded output helpers.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Locates `tool` (checking app sibling dir first, then absolute `PATH` entries only).
/// Never resolves relative `.` entries in `PATH`.
pub fn find_tool(tool: &str) -> Option<PathBuf> {
    let exe_name = if cfg!(windows) {
        format!("{tool}.exe")
    } else {
        tool.to_owned()
    };

    if let Ok(self_exe) = std::env::current_exe()
        && let Some(dir) = self_exe.parent()
    {
        let sibling = dir.join(&exe_name);
        if is_regular_file(&sibling) {
            return Some(sibling);
        }
    }

    let path_var = std::env::var_os("PATH")?;
    for entry in std::env::split_paths(&path_var) {
        if !entry.is_absolute() {
            continue;
        }
        let candidate = entry.join(&exe_name);
        if is_regular_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_regular_file(p: &Path) -> bool {
    std::fs::metadata(p).is_ok_and(|m| m.is_file())
}

/// Builds a `tokio::process::Command` with `kill_on_drop(true)` and minimal safe env.
/// Never invokes `sh` or `cmd.exe`.
pub fn safe_command(exe: &Path) -> Command {
    let mut cmd = Command::new(exe);
    cmd.kill_on_drop(true);
    cmd.env_clear();

    for key in [
        "PATH",
        "HOME",
        "USERPROFILE",
        "TMP",
        "TEMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "SYSTEMROOT",
        "WINDIR",
        "APPDATA",
        "LOCALAPPDATA",
    ] {
        if let Some(val) = std::env::var_os(key) {
            cmd.env(key, val);
        }
    }
    cmd
}

/// Fixed-capacity ring buffer keeping only the trailing bytes of stderr for diagnostics.
#[derive(Debug)]
pub struct TailBuffer {
    max_bytes: usize,
    buf: VecDeque<u8>,
}

impl TailBuffer {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes: max_bytes.max(256),
            buf: VecDeque::new(),
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if self.buf.len() == self.max_bytes {
                self.buf.pop_front();
            }
            self.buf.push_back(b);
        }
    }

    pub fn into_lossy_string(self) -> String {
        let vec: Vec<u8> = self.buf.into_iter().collect();
        String::from_utf8_lossy(&vec).trim().to_owned()
    }
}
