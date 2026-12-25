//! RFC 8216 §4.3.2.4 / §5.2 AES-128-CBC segment decryptor (key caching + IV parsing).
//! Uses `RustCrypto` `aes 0.9` + `cbc 0.2` (`cipher 0.5.x`: `decrypt_padded::<Pkcs7>`).

use crate::error::ProtocolAdapterError;
use aes::cipher::{BlockModeDecrypt as _, KeyIvInit as _, block_padding::Pkcs7};
use dlm_core::http_client::{HttpClient, map_reqwest_err};
use reqwest::Method;
use reqwest::header::HeaderMap;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

type Aes128CbcDec = cbc::Decryptor<aes::Aes128>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HlsKey {
    pub key_url: String,
    /// `None` = derive big-endian 128-bit IV from the segment's `#EXT-X-MEDIA-SEQUENCE`.
    pub explicit_iv: Option<[u8; 16]>,
}

/// Parses RFC 8216 hexadecimal IV (`0x...`, up to 32 hex chars, left-padded to 16 bytes).
pub fn parse_hls_iv(raw: &str) -> Result<[u8; 16], ProtocolAdapterError> {
    let hex = raw
        .trim()
        .strip_prefix("0x")
        .or_else(|| raw.trim().strip_prefix("0X"))
        .ok_or_else(|| {
            ProtocolAdapterError::MalformedManifest(format!("IV missing 0x prefix: {raw}"))
        })?;
    if hex.is_empty() || hex.len() > 32 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ProtocolAdapterError::MalformedManifest(format!(
            "invalid HLS IV: {raw}"
        )));
    }
    let padded = format!("{hex:0>32}");
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        let byte = u8::from_str_radix(&padded[i * 2..i * 2 + 2], 16).map_err(|_| {
            ProtocolAdapterError::MalformedManifest(format!("bad hex byte in IV: {raw}"))
        })?;
        *slot = byte;
    }
    Ok(out)
}

pub fn iv_for_segment(key: &HlsKey, media_sequence: u64) -> [u8; 16] {
    key.explicit_iv
        .unwrap_or_else(|| u128::from(media_sequence).to_be_bytes())
}

/// Decrypts an AES-128-CBC PKCS#7-padded segment buffer cleanly.
pub fn decrypt_aes128_cbc(
    key: &[u8; 16],
    iv: &[u8; 16],
    mut ciphertext: Vec<u8>,
) -> Result<Vec<u8>, ProtocolAdapterError> {
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(16) {
        return Err(ProtocolAdapterError::MalformedManifest(format!(
            "AES-128 ciphertext length {} is not a non-zero multiple of 16",
            ciphertext.len()
        )));
    }
    // cbc 0.2 / cipher 0.5 in-place padded decryption; returns the unpadded slice.
    let plain_len = Aes128CbcDec::new(key.into(), iv.into())
        .decrypt_padded::<Pkcs7>(&mut ciphertext)
        .map_err(|_| {
            ProtocolAdapterError::MalformedManifest(
                "AES-128-CBC PKCS#7 unpadding failed (wrong key or corrupt segment)".to_owned(),
            )
        })?
        .len();
    ciphertext.truncate(plain_len);
    Ok(ciphertext)
}

#[derive(Debug, Clone, Default)]
pub struct KeyCache {
    inner: Arc<Mutex<HashMap<String, [u8; 16]>>>,
}

impl KeyCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get_or_fetch(
        &self,
        client: &HttpClient,
        key_url: &str,
        base_headers: &HeaderMap,
    ) -> Result<[u8; 16], ProtocolAdapterError> {
        if let Some(cached) = self.inner.lock().await.get(key_url).copied() {
            return Ok(cached);
        }

        let url = HttpClient::validate_url(key_url)?;
        let resp = client
            .send_following_redirects(Method::GET, url, base_headers, &HeaderMap::new())
            .await?
            .response;
        let status = resp.status();
        if !status.is_success() {
            return Err(ProtocolAdapterError::MalformedManifest(format!(
                "HLS key request failed with HTTP {}",
                status.as_u16()
            )));
        }
        let bytes = resp.bytes().await.map_err(|e| map_reqwest_err(&e))?;
        if bytes.len() != 16 {
            return Err(ProtocolAdapterError::MalformedManifest(format!(
                "expected 16-byte AES-128 key, got {} bytes",
                bytes.len()
            )));
        }
        let mut key = [0u8; 16];
        key.copy_from_slice(&bytes);
        self.inner.lock().await.insert(key_url.to_owned(), key);
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iv_and_cbc_roundtrip() {
        use aes::cipher::BlockModeEncrypt as _;

        assert_eq!(
            parse_hls_iv("0x01").ok(),
            Some([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
        );
        assert!(parse_hls_iv("xyz").is_err());
        assert!(parse_hls_iv(&format!("0x{}", "a".repeat(33))).is_err());

        let key = [0x42u8; 16];
        let iv = iv_for_segment(
            &HlsKey {
                key_url: String::new(),
                explicit_iv: None,
            },
            258,
        );
        assert_eq!(&iv[14..], &[1, 2]);

        let plain = b"hello HLS AES-128 segment!";
        let mut buf = vec![0u8; 32];
        buf[..plain.len()].copy_from_slice(plain);
        let ct = cbc::Encryptor::<aes::Aes128>::new((&key).into(), (&iv).into())
            .encrypt_padded::<Pkcs7>(&mut buf, plain.len())
            .map(<[u8]>::to_vec);
        let Ok(ct_vec) = ct else {
            return;
        };
        let dec = decrypt_aes128_cbc(&key, &iv, ct_vec);
        assert_eq!(dec.ok().as_deref(), Some(plain.as_slice()));
    }
}
