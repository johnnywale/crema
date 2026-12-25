//! Framing of messages on a TCP connection.
//!
//! A frame is a length (4 bytes, big endian) followed by that many bytes, at most
//! `MAX_MESSAGE_SIZE`. A message that is larger is sent as several frames one after
//! the other. The highest bit of the length marks all of them but the last.

use crate::network::server::MAX_MESSAGE_SIZE;
use bytes::{BufMut, BytesMut};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Set in the length of a frame if the message continues in the next frame.
const MORE_FRAMES: u32 = 1 << 31;

/// How much `write_all_in_time` writes at a time.
const WRITE_SIZE: usize = 1024 * 1024;

/// Append the frames of an encoded message to a buffer.
pub(crate) fn put_frames(message: &[u8], buffer: &mut impl BufMut) {
    let mut rest = message;
    while rest.len() > MAX_MESSAGE_SIZE {
        let (frame, after) = rest.split_at(MAX_MESSAGE_SIZE);
        buffer.put_u32(frame.len() as u32 | MORE_FRAMES);
        buffer.put_slice(frame);
        rest = after;
    }
    buffer.put_u32(rest.len() as u32);
    buffer.put_slice(rest);
}

/// The size of a message on the wire.
pub(crate) fn framed_len(message_len: usize) -> usize {
    message_len + 4 * message_len.div_ceil(MAX_MESSAGE_SIZE).max(1)
}

/// Read an encoded message whose first frame has this length field.
///
/// Fails with `InvalidData` if a frame is larger than allowed.
pub(crate) async fn read_message_after(
    first_len: [u8; 4],
    reader: &mut (impl AsyncRead + Unpin),
) -> io::Result<Vec<u8>> {
    let mut message = Vec::new();
    let mut len_field = u32::from_be_bytes(first_len);
    loop {
        let len = (len_field & !MORE_FRAMES) as usize;
        if len > MAX_MESSAGE_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "message too large: {} bytes (max {})",
                    len, MAX_MESSAGE_SIZE
                ),
            ));
        }

        let start = message.len();
        message.resize(start + len, 0);
        reader.read_exact(&mut message[start..]).await?;

        if len_field & MORE_FRAMES == 0 {
            return Ok(message);
        }
        len_field = reader.read_u32().await?;
    }
}

/// Read an encoded message.
pub(crate) async fn read_message(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let mut len_field = [0u8; 4];
    reader.read_exact(&mut len_field).await?;
    read_message_after(len_field, reader).await
}

/// Write all data. The timeout is for each megabyte, so that it does not depend on
/// the size of the data.
pub(crate) async fn write_all_in_time(
    writer: &mut (impl AsyncWrite + Unpin),
    data: &[u8],
    timeout: Duration,
) -> Result<io::Result<()>, tokio::time::error::Elapsed> {
    for part in data.chunks(WRITE_SIZE) {
        if let Err(e) = tokio::time::timeout(timeout, writer.write_all(part)).await? {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// Empty a send buffer for reuse, without keeping the memory of a large message.
pub(crate) fn reset_buffer(buffer: &mut BytesMut) {
    if buffer.capacity() > MAX_MESSAGE_SIZE {
        *buffer = BytesMut::new();
    }
    buffer.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_messages_of_any_size_arrive_unchanged() {
        let mut wire = BytesMut::new();
        let sizes = [
            0,
            1,
            MAX_MESSAGE_SIZE,
            MAX_MESSAGE_SIZE + 1,
            2 * MAX_MESSAGE_SIZE,
            2 * MAX_MESSAGE_SIZE + 7,
        ];
        let message = |size: usize| (0..size).map(|i| (i % 251) as u8).collect::<Vec<u8>>();
        for size in sizes {
            let before = wire.len();
            put_frames(&message(size), &mut wire);
            assert_eq!(wire.len() - before, framed_len(size));
        }

        let mut reader = &wire[..];
        for size in sizes {
            assert!(read_message(&mut reader).await.unwrap() == message(size));
        }
        assert!(reader.is_empty());
    }

    #[tokio::test]
    async fn test_frame_limit_still_holds() {
        for len in [
            MAX_MESSAGE_SIZE as u32 + 1,
            (MAX_MESSAGE_SIZE as u32 + 1) | MORE_FRAMES,
        ] {
            let error = read_message(&mut &len.to_be_bytes()[..]).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
    }
}
