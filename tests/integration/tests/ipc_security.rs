//! IPC security smoke tests: framing `DoS` guards (zero-length, `u32::MAX`,
//! truncated, oversized, invalid JSON) and token-auth invariants.
//! Fuzz-equivalent deterministic edge cases for `decode_frame_header` /
//! `decode_payload` / `read_frame_async` / `rotate_token`.

// Integration tests legitimately abort via `panic!` on setup failure.
#![allow(clippy::panic)]

use dlm_ipc::auth::{constant_time_eq, read_token, rotate_token};
use dlm_proto::framing::{
    MAX_IPC_FRAME_BYTES, MAX_NATIVE_IN_BYTES, decode_frame_header, decode_payload, encode_frame,
};
use dlm_proto::request::Request;
use std::io::ErrorKind;
use tokio::io::{AsyncWriteExt, duplex};

fn le_header(len: u32) -> [u8; 4] {
    len.to_le_bytes()
}

#[test]
fn zero_length_header_is_rejected() {
    let err = decode_frame_header(le_header(0), MAX_IPC_FRAME_BYTES);
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::InvalidRequest));
}

#[test]
fn u32_max_header_is_rejected_before_allocation() {
    let err = decode_frame_header(le_header(u32::MAX), MAX_NATIVE_IN_BYTES);
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::FrameTooLarge));
}

#[test]
fn header_one_byte_over_cap_is_rejected() {
    let err = decode_frame_header(
        le_header(u32::try_from(MAX_NATIVE_IN_BYTES + 1).unwrap_or(u32::MAX)),
        MAX_NATIVE_IN_BYTES,
    );
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::FrameTooLarge));
}

#[test]
fn header_exactly_at_cap_is_accepted() {
    // The cap itself is a legal length; only allocation happens after it.
    let ok = decode_frame_header(
        le_header(u32::try_from(MAX_NATIVE_IN_BYTES).unwrap_or(u32::MAX)),
        MAX_NATIVE_IN_BYTES,
    );
    assert!(matches!(ok, Ok(n) if n == MAX_NATIVE_IN_BYTES));
}

#[test]
fn invalid_json_payload_is_rejected() {
    let err = decode_payload::<Request>(b"{not json");
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::InvalidRequest));

    // Wrong tag (unknown request type) must also fail.
    let err = decode_payload::<Request>(br#"{"type":"definitely_not_a_request"}"#);
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::InvalidRequest));

    // Valid JSON of the wrong shape (array) must fail too.
    let err = decode_payload::<Request>(b"[1,2,3]");
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::InvalidRequest));
}

#[test]
fn encode_rejects_payload_over_cap() {
    let huge = vec![b'x'; MAX_NATIVE_IN_BYTES + 64];
    let err = encode_frame::<Vec<u8>>(&huge, MAX_NATIVE_IN_BYTES);
    assert!(matches!(err, Err(e) if e.code == dlm_proto::ErrorCode::FrameTooLarge));
}

#[tokio::test]
async fn truncated_body_stream_yields_io_error_not_alloc() {
    let req = serde_json::to_vec(&Request::Ping).unwrap_or_default();
    let header = le_header(u32::try_from(req.len()).unwrap_or(u32::MAX));
    let (mut tx, mut rx) = duplex(256);
    tx.write_all(&header).await.unwrap_or(());
    tx.write_all(&req[..req.len() / 2]).await.unwrap_or(());
    tx.shutdown().await.unwrap_or(());

    let res = dlm_ipc::codec::read_frame_async::<_, Request>(&mut rx, MAX_IPC_FRAME_BYTES).await;
    assert!(res.is_err(), "half-delivered payload must error, not block");
}

#[tokio::test]
async fn clean_eof_before_header_yields_none() {
    let (tx, mut rx) = duplex(64);
    drop(tx); // peer disconnected cleanly between frames
    let res = dlm_ipc::codec::read_frame_async::<_, Request>(&mut rx, MAX_IPC_FRAME_BYTES).await;
    assert!(matches!(res, Ok(None)));
}

#[tokio::test]
async fn zero_length_header_stream_yields_invalid_data() {
    let (mut tx, mut rx) = duplex(64);
    tx.write_all(&le_header(0)).await.unwrap_or(());
    tx.shutdown().await.unwrap_or(());
    let res = dlm_ipc::codec::read_frame_async::<_, Request>(&mut rx, MAX_IPC_FRAME_BYTES).await;
    let Err(err) = res else {
        panic!("zero-length IPC frame must be rejected by the reader");
    };
    assert_eq!(err.kind(), ErrorKind::InvalidData);
}

#[test]
fn token_rotate_read_roundtrip_and_ct_eq() {
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("tempdir: {e}"));
    let token_path = dir.path().join("dlm.token");
    let token = rotate_token(&token_path).unwrap_or_else(|e| panic!("rotate: {e}"));
    assert_eq!(token.len(), 64, "token = two UUIDv4 simple strings");

    let read = read_token(&token_path).unwrap_or_else(|e| panic!("read: {e}"));
    assert_eq!(read, token);

    assert!(constant_time_eq(&token, &token));
    let mut flipped = token.clone();
    flipped.replace_range(
        30..31,
        if token.as_bytes()[30] == b'a' {
            "b"
        } else {
            "a"
        },
    );
    assert!(!constant_time_eq(&token, &flipped));
    assert!(!constant_time_eq(&token, ""));

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&token_path)
            .unwrap_or_else(|e| panic!("metadata: {e}"))
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "token file must be owner-only");
    }
}
