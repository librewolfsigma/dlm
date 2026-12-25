//! Streaming file checksum verifier (SHA-256 and MD5) running off the async runtime.

use crate::error::CoreError;
use dlm_proto::ChecksumAlgo;
use std::fs::File;
use std::io::Read;
use std::path::Path;

const READ_BUF_BYTES: usize = 256 * 1024;

pub async fn verify_file_checksum(
    path: &Path,
    algo: ChecksumAlgo,
    expected_hex: &str,
) -> Result<String, CoreError> {
    let owned_path = path.to_path_buf();
    let actual = tokio::task::spawn_blocking(move || compute_hex(&owned_path, algo))
        .await
        .map_err(|e| CoreError::Internal(format!("checksum task failed: {e}")))??;

    let expected_norm = expected_hex.trim().to_ascii_lowercase();
    if actual != expected_norm {
        return Err(CoreError::ChecksumMismatch {
            expected: expected_norm,
            actual,
        });
    }
    Ok(actual)
}

fn compute_hex(path: &Path, algo: ChecksumAlgo) -> Result<String, CoreError> {
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; READ_BUF_BYTES];

    match algo {
        ChecksumAlgo::Sha256 => {
            use sha2::Digest as _;
            let mut hasher = sha2::Sha256::new();
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hex::encode(hasher.finalize()))
        }
        ChecksumAlgo::Md5 => {
            use md5::Digest as _;
            let mut hasher = md5::Md5::new();
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hex::encode(hasher.finalize()))
        }
    }
}
