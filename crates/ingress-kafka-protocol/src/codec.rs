// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::{BufMut, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum frame size we're willing to accept (16 MB).
const MAX_FRAME_SIZE: u32 = 16 * 1024 * 1024;

/// Read a length-prefixed Kafka frame from the stream.
/// Returns the frame bytes (excluding the 4-byte length prefix).
pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> Result<BytesMut, std::io::Error> {
    let len = reader.read_i32().await? as u32;
    if len > MAX_FRAME_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("frame too large: {len} bytes"),
        ));
    }

    let mut buf = BytesMut::zeroed(len as usize);
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Write a length-prefixed Kafka frame to the stream.
pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    data: &[u8],
) -> Result<(), std::io::Error> {
    let mut header = [0u8; 4];
    (&mut header[..]).put_i32(data.len() as i32);
    writer.write_all(&header).await?;
    writer.write_all(data).await?;
    writer.flush().await?;
    Ok(())
}
