use tokio::io::{
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};

use crate::MAX_FRAME_LEN;
use crate::error::ProtocolError;
use crate::messages::{
    ClientMessage,
    ServerMessage,
};
use crate::types::ChannelId;

const TAG_CONTROL: u8 = 0x01;
const TAG_IPC_OPEN: u8 = 0x02;
const TAG_IPC_DATA: u8 = 0x03;
const TAG_IPC_CLOSE: u8 = 0x04;

/// Length-prefixed binary frame multiplexed over the LAN TCP connection.
///
/// Wire format: `[u32 BE body_len][u8 tag][body bytes]`, where `body_len` is
/// bounded by [`MAX_FRAME_LEN`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// UTF-8 JSON-encoded control message ([`ClientMessage`] or [`ServerMessage`]).
    Control(Vec<u8>),
    /// Opens a new forwarded `discord-ipc-0` channel to the PC's Discord client.
    IpcOpen(ChannelId),
    /// Raw bytes relayed bidirectionally for an open `discord-ipc-0` channel.
    IpcData {
        channel: ChannelId,
        payload: Vec<u8>,
    },
    /// Closes an open forwarded `discord-ipc-0` channel.
    IpcClose(ChannelId),
}

impl Frame {
    /// Encodes a [`ClientMessage`] into a control frame.
    pub fn client_message(msg: &ClientMessage) -> Result<Self, ProtocolError> {
        Ok(Self::Control(serde_json::to_vec(msg)?))
    }

    /// Encodes a [`ServerMessage`] into a control frame.
    pub fn server_message(msg: &ServerMessage) -> Result<Self, ProtocolError> {
        Ok(Self::Control(serde_json::to_vec(msg)?))
    }
}

/// Reads a single frame from `reader`, returning `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Option<Frame>, ProtocolError> {
    let mut len_buf = [0_u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err.into()),
    }

    let body_len = u32::from_be_bytes(len_buf) as usize;
    if body_len > MAX_FRAME_LEN {
        return Err(ProtocolError::FrameTooLarge {
            len: body_len,
            max: MAX_FRAME_LEN,
        });
    }

    let tag = reader.read_u8().await?;
    let mut body = vec![0_u8; body_len];
    if body_len > 0 {
        reader.read_exact(&mut body).await?;
    }

    let frame = match tag {
        TAG_CONTROL => Frame::Control(body),
        TAG_IPC_OPEN => Frame::IpcOpen(read_channel_id(&body)?),
        TAG_IPC_CLOSE => Frame::IpcClose(read_channel_id(&body)?),
        TAG_IPC_DATA => {
            let channel = read_channel_id(&body)?;
            let payload = body[4..].to_vec();
            Frame::IpcData { channel, payload }
        }
        other => return Err(ProtocolError::UnknownFrameTag(other)),
    };

    Ok(Some(frame))
}

/// Writes a single frame to `writer` and flushes it.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &Frame,
) -> Result<(), ProtocolError> {
    let (tag, channel, payload): (u8, Option<ChannelId>, &[u8]) = match frame {
        Frame::Control(data) => (TAG_CONTROL, None, data.as_slice()),
        Frame::IpcOpen(ch) => (TAG_IPC_OPEN, Some(*ch), &[]),
        Frame::IpcClose(ch) => (TAG_IPC_CLOSE, Some(*ch), &[]),
        Frame::IpcData { channel, payload } => (TAG_IPC_DATA, Some(*channel), payload.as_slice()),
    };

    let ch_len = if channel.is_some() { 4 } else { 0 };
    let body_len = ch_len + payload.len();
    if body_len > MAX_FRAME_LEN {
        return Err(ProtocolError::FrameTooLarge {
            len: body_len,
            max: MAX_FRAME_LEN,
        });
    }

    let len_u32 = u32::try_from(body_len).map_err(|_| ProtocolError::FrameTooLarge {
        len: body_len,
        max: MAX_FRAME_LEN,
    })?;

    writer.write_all(&len_u32.to_be_bytes()).await?;
    writer.write_u8(tag).await?;
    if let Some(ch) = channel {
        writer.write_all(&ch.0.to_be_bytes()).await?;
    }
    if !payload.is_empty() {
        writer.write_all(payload).await?;
    }
    writer.flush().await?;
    Ok(())
}

fn read_channel_id(body: &[u8]) -> Result<ChannelId, ProtocolError> {
    let bytes: [u8; 4] = body
        .get(..4)
        .and_then(|slice| slice.try_into().ok())
        .ok_or(ProtocolError::TruncatedFrame {
            expected: 4,
            actual: body.len(),
        })?;
    Ok(ChannelId(u32::from_be_bytes(bytes)))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[tokio::test]
    async fn round_trip_all_frame_variants() {
        let frames = vec![
            Frame::client_message(&ClientMessage::Ping).expect("encode ping"),
            Frame::IpcOpen(ChannelId(7)),
            Frame::IpcData {
                channel: ChannelId(7),
                payload: b"\x00\x00\x00\x00{\"v\":1}".to_vec(),
            },
            Frame::IpcClose(ChannelId(7)),
        ];

        let mut buf = Vec::new();
        for frame in &frames {
            write_frame(&mut buf, frame).await.expect("write frame");
        }

        let mut cursor = Cursor::new(buf);
        for expected in frames {
            let actual = read_frame(&mut cursor)
                .await
                .expect("read frame")
                .expect("frame present");
            assert_eq!(actual, expected);
        }
        assert!(read_frame(&mut cursor).await.expect("eof").is_none());
    }

    #[tokio::test]
    async fn rejects_oversized_frame_header() {
        let mut buf = (u32::try_from(MAX_FRAME_LEN + 1).expect("fits u32"))
            .to_be_bytes()
            .to_vec();
        buf.push(TAG_CONTROL);

        let mut cursor = Cursor::new(buf);
        let err = read_frame(&mut cursor)
            .await
            .expect_err("oversized frame should fail");
        assert!(matches!(err, ProtocolError::FrameTooLarge { .. }));
    }
}
