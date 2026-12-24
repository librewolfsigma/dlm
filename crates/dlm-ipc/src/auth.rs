//! 244-bit CSPRNG session token generation (two `UUIDv4s` from OS `getrandom`),
//! atomic `0600` file writes, and constant-time comparison.

use crate::endpoint::ensure_private_dir;
use crate::error::IpcError;
use std::io::Write;
use std::path::Path;
use uuid::Uuid;

/// Generates a fresh session token and writes it atomically to `token_path` (`0600` on Unix).
pub fn rotate_token(token_path: &Path) -> Result<String, IpcError> {
    if let Some(parent) = token_path.parent() {
        ensure_private_dir(parent)?;
    }

    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let tmp_path = token_path.with_extension("token.tmp");

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }

    let mut file = opts.open(&tmp_path)?;
    file.write_all(token.as_bytes())?;
    file.sync_data()?;
    drop(file);

    #[cfg(windows)]
    {
        if token_path.exists() {
            let _ = std::fs::remove_file(token_path);
        }
    }
    std::fs::rename(&tmp_path, token_path)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(token_path, std::fs::Permissions::from_mode(0o600))?;
    }

    Ok(token)
}

pub fn read_token(token_path: &Path) -> Result<String, IpcError> {
    let raw = std::fs::read_to_string(token_path).map_err(|_| IpcError::AuthTokenMissing)?;
    let trimmed = raw.trim();
    if trimmed.len() < 32 {
        return Err(IpcError::AuthTokenMissing);
    }
    Ok(trimmed.to_owned())
}

/// Constant-time equality check to avoid timing side-channels on token checks.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ct_eq_works() {
        assert!(constant_time_eq("abc123", "abc123"));
        assert!(!constant_time_eq("abc123", "abc124"));
        assert!(!constant_time_eq("abc", "abcd"));
    }
}
