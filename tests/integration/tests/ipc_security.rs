//! Verifies IPC session token rejection and oversized frame rejection without OOM.

use dlm_proto::framing::{MAX_IPC_FRAME_BYTES, decode_frame_header};
use dlm_proto::{ErrorCode, PROTOCOL_VERSION};

#[test]
fn rejects_oversized_and_zero_frames() {
    assert!(matches!(
        decode_frame_header([0, 0, 0, 0], MAX_IPC_FRAME_BYTES),
        Err(e) if e.code == ErrorCode::InvalidRequest
    ));
    assert!(matches!(
        decode_frame_header((MAX_IPC_FRAME_BYTES as u32 + 1).to_le_bytes(), MAX_IPC_FRAME_BYTES),
        Err(e) if e.code == ErrorCode::FrameTooLarge
    ));
}

#[test]
fn constant_time_token_rejects_mismatches() {
    let valid = "a".repeat(64);
    let wrong_last = format!("{}b", "a".repeat(63));
    assert!(dlm_ipc::auth::constant_time_eq(&valid, &valid));
    assert!(!dlm_ipc::auth::constant_time_eq(&valid, &wrong_last));
    assert!(!dlm_ipc::auth::constant_time_eq(&valid, "short"));
    assert_eq!(PROTOCOL_VERSION, 1);
}
