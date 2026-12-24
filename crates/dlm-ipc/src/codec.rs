//! Async 4-byte LE length-prefixed JSON framing (checks frame cap before allocating).

use dlm_proto::framing::{decode_frame_header, decode_payload, encode_frame};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub async fn read_frame_async<R: AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
    max_bytes: usize,
) -> io::Result<Option<T>> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = decode_frame_header(header, max_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    let msg =
        decode_payload(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    Ok(Some(msg))
}

pub async fn write_frame_async<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> io::Result<()> {
    let frame = encode_frame(value, max_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.message))?;
    writer.write_all(&frame).await?;
    writer.flush().await
}
