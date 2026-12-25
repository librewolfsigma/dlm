//! 4-byte little-endian length-prefixed JSON framing.
//! Matches Chrome/Firefox Native Messaging so Rust, Qt C++, and TS share one codec.

use crate::error::{ErrorCode, ProtocolError};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io::{self, Read, Write};

/// Hard cap for daemon <-> UI/CLI local IPC (16 MiB).
pub const MAX_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Browser -> native host cap (4 MiB; keeps native-host RSS tiny).
pub const MAX_NATIVE_IN_BYTES: usize = 4 * 1024 * 1024;
/// Native host -> browser cap (1 MiB; Chrome hard limit).
pub const MAX_NATIVE_OUT_BYTES: usize = 1024 * 1024;

pub fn encode_frame<T: Serialize>(value: &T, max_bytes: usize) -> Result<Vec<u8>, ProtocolError> {
    let payload = serde_json::to_vec(value)
        .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, e.to_string()))?;
    if payload.len() > max_bytes {
        return Err(ProtocolError::new(
            ErrorCode::FrameTooLarge,
            format!(
                "frame payload {} exceeds limit {}",
                payload.len(),
                max_bytes
            ),
        ));
    }
    let len = u32::try_from(payload.len()).map_err(|_| {
        ProtocolError::new(ErrorCode::FrameTooLarge, "frame length exceeds u32::MAX")
    })?;
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

pub fn decode_frame_header(header: [u8; 4], max_bytes: usize) -> Result<usize, ProtocolError> {
    let len = u32::from_le_bytes(header) as usize;
    if len == 0 {
        return Err(ProtocolError::new(
            ErrorCode::InvalidRequest,
            "zero-length IPC frame is invalid",
        ));
    }
    if len > max_bytes {
        return Err(ProtocolError::new(
            ErrorCode::FrameTooLarge,
            format!("incoming frame {len} exceeds limit {max_bytes}"),
        ));
    }
    Ok(len)
}

pub fn decode_payload<T: DeserializeOwned>(payload: &[u8]) -> Result<T, ProtocolError> {
    serde_json::from_slice(payload)
        .map_err(|e| ProtocolError::new(ErrorCode::InvalidRequest, format!("bad JSON: {e}")))
}

/// Blocking read helper for `dlm-native-host` (avoids pulling Tokio into it).
pub fn read_frame_sync<R: Read, T: DeserializeOwned>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<T>, io::Error> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = decode_frame_header(header, max_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    // Allocate ONLY after header passed the cap check (prevents OOM DoS).
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    let msg =
        decode_payload(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    Ok(Some(msg))
}

/// Blocking write helper for `dlm-native-host`.
pub fn write_frame_sync<W: Write, T: Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), io::Error> {
    let frame = encode_frame(value, max_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    writer.write_all(&frame)?;
    writer.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request::Request;
    use std::io::Cursor;

    #[test]
    fn roundtrip_sync() {
        let mut buf = Vec::new();
        write_frame_sync(&mut buf, &Request::Ping, MAX_IPC_FRAME_BYTES).ok();
        let mut cur = Cursor::new(buf);
        let decoded: Option<Request> = read_frame_sync(&mut cur, MAX_IPC_FRAME_BYTES)
            .ok()
            .flatten();
        assert_eq!(decoded, Some(Request::Ping));
    }

    #[test]
    fn rejects_oversized_header_without_alloc() {
        let hdr = u32::MAX.to_le_bytes();
        let err = decode_frame_header(hdr, MAX_NATIVE_IN_BYTES);
        assert!(matches!(err, Err(e) if e.code == ErrorCode::FrameTooLarge));
    }

    #[test]
    fn rejects_zero_length() {
        let err = decode_frame_header([0, 0, 0, 0], MAX_IPC_FRAME_BYTES);
        assert!(matches!(err, Err(e) if e.code == ErrorCode::InvalidRequest));
    }
}
