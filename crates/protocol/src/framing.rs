//! Length-prefixed binary framing for multiplexed control and Discord IPC streams.

use std::io::{
    self,
    ErrorKind,
    IoSlice,
};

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
const HEADER_LEN: usize = 5;
const READ_CHUNK_LEN: usize = 8192;
const DEFAULT_BUF_CAP: usize = 16 * 1024;
const MAX_IDLE_BUF_CAP: usize = 64 * 1024;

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
        /// Multiplexed IPC channel identifier.
        channel: ChannelId,
        /// Raw forwarded `discord-ipc-0` byte payload.
        payload: Vec<u8>,
    },
    /// Closes an open forwarded `discord-ipc-0` channel.
    IpcClose(ChannelId),
}

impl Frame {
    /// Encodes a [`ClientMessage`] into a control frame.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::Json`] if serialization fails.
    pub fn client_message(msg: &ClientMessage) -> Result<Self, ProtocolError> {
        Ok(Self::Control(serde_json::to_vec(msg)?))
    }

    /// Encodes a [`ServerMessage`] into a control frame.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::Json`] if serialization fails.
    pub fn server_message(msg: &ServerMessage) -> Result<Self, ProtocolError> {
        Ok(Self::Control(serde_json::to_vec(msg)?))
    }
}

/// Cancel-safe buffered reader for [`Frame`] messages over an [`AsyncRead`] stream.
///
/// Dropping an in-flight [`Self::read_frame`] future inside `tokio::select!` preserves all
/// previously read bytes in the internal buffer.
#[derive(Debug)]
pub struct FrameReader<R> {
    reader: R,
    buf: Vec<u8>,
    cursor: usize,
}

impl<R> FrameReader<R> {
    /// Wraps `reader` with a reusable internal frame buffer.
    #[must_use]
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(DEFAULT_BUF_CAP),
            cursor: 0,
        }
    }

    /// Consumes this reader and returns the underlying stream.
    #[must_use]
    pub fn into_inner(self) -> R {
        self.reader
    }
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    /// Reads the next complete [`Frame`], returning `Ok(None)` only on clean EOF at a frame
    /// boundary.
    ///
    /// This method is cancellation-safe: dropping the returned future before completion
    /// retains all already-read bytes for the next call.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::Io`] on stream read errors, [`ProtocolError::FrameTooLarge`] if
    /// the declared frame body exceeds [`MAX_FRAME_LEN`], [`ProtocolError::TruncatedFrame`] on
    /// premature EOF or undersized channel bodies, or [`ProtocolError::UnknownFrameTag`] on
    /// unrecognized tags.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>, ProtocolError> {
        loop {
            let buffered = &self.buf[self.cursor..];
            if let Some(&len_bytes) = buffered.first_chunk::<4>() {
                let raw_len = u32::from_be_bytes(len_bytes);
                let body_len =
                    usize::try_from(raw_len).map_err(|_| ProtocolError::FrameTooLarge {
                        len: usize::MAX,
                        max: MAX_FRAME_LEN,
                    })?;
                if body_len > MAX_FRAME_LEN {
                    return Err(ProtocolError::FrameTooLarge {
                        len: body_len,
                        max: MAX_FRAME_LEN,
                    });
                }
                if buffered.len() >= HEADER_LEN + body_len {
                    let tag = buffered[4];
                    let body = &buffered[HEADER_LEN..HEADER_LEN + body_len];
                    let frame = decode_frame(tag, body)?;
                    self.cursor += HEADER_LEN + body_len;
                    if self.cursor == self.buf.len() {
                        self.buf.clear();
                        self.cursor = 0;
                        if self.buf.capacity() > MAX_IDLE_BUF_CAP {
                            self.buf.shrink_to(DEFAULT_BUF_CAP);
                        }
                    }
                    return Ok(Some(frame));
                }
            }

            if self.cursor > 0 {
                self.buf.drain(..self.cursor);
                self.cursor = 0;
            }

            if self.buf.capacity() - self.buf.len() < READ_CHUNK_LEN {
                self.buf.reserve(READ_CHUNK_LEN);
            }
            let n = self.reader.read_buf(&mut self.buf).await?;
            if n == 0 {
                let remaining = self.buf.len() - self.cursor;
                if remaining == 0 {
                    return Ok(None);
                }
                let expected =
                    self.buf[self.cursor..]
                        .first_chunk::<4>()
                        .map_or(HEADER_LEN, |&len_bytes| {
                            let body_len = usize::try_from(u32::from_be_bytes(len_bytes))
                                .unwrap_or(usize::MAX);
                            HEADER_LEN.saturating_add(body_len)
                        });
                return Err(ProtocolError::TruncatedFrame {
                    expected,
                    actual: remaining,
                });
            }
        }
    }
}

/// Writes a single frame to `writer` without allocating an intermediate staging buffer.
///
/// # Errors
///
/// Returns [`ProtocolError::FrameTooLarge`] if the encoded body exceeds [`MAX_FRAME_LEN`], or
/// [`ProtocolError::Io`] on underlying write/flush failures.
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

    let mut header = [0_u8; 9];
    header[..4].copy_from_slice(&len_u32.to_be_bytes());
    header[4] = tag;
    let header_len = if let Some(ch) = channel {
        header[5..9].copy_from_slice(&ch.0.to_be_bytes());
        9
    } else {
        5
    };

    write_vectored_pair(writer, &header[..header_len], payload).await?;
    writer.flush().await?;
    Ok(())
}

async fn write_vectored_pair<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut first: &[u8],
    mut second: &[u8],
) -> io::Result<()> {
    while !first.is_empty() || !second.is_empty() {
        let written = if first.is_empty() {
            writer.write(second).await?
        } else if second.is_empty() {
            writer.write(first).await?
        } else {
            writer
                .write_vectored(&[IoSlice::new(first), IoSlice::new(second)])
                .await?
        };
        if written == 0 {
            return Err(io::Error::new(
                ErrorKind::WriteZero,
                "failed to write whole frame buffer",
            ));
        }
        if written < first.len() {
            first = &first[written..];
        } else {
            second = &second[written - first.len()..];
            first = &[];
        }
    }
    Ok(())
}

fn decode_frame(tag: u8, body: &[u8]) -> Result<Frame, ProtocolError> {
    match tag {
        TAG_CONTROL => Ok(Frame::Control(body.to_vec())),
        TAG_IPC_OPEN => Ok(Frame::IpcOpen(read_channel_id(body)?)),
        TAG_IPC_CLOSE => Ok(Frame::IpcClose(read_channel_id(body)?)),
        TAG_IPC_DATA => {
            let channel = read_channel_id(body)?;
            let payload = body[4..].to_vec();
            Ok(Frame::IpcData { channel, payload })
        }
        other => Err(ProtocolError::UnknownFrameTag(other)),
    }
}

fn read_channel_id(body: &[u8]) -> Result<ChannelId, ProtocolError> {
    let &bytes = body
        .first_chunk::<4>()
        .ok_or(ProtocolError::TruncatedFrame {
            expected: 4,
            actual: body.len(),
        })?;
    Ok(ChannelId(u32::from_be_bytes(bytes)))
}

#[cfg(test)]
mod tests {
    use core::pin::Pin;
    use core::task::{
        Context,
        Poll,
    };
    use std::io::Cursor;

    use tokio::io::{
        AsyncWriteExt,
        ReadBuf,
    };
    use tokio::sync::oneshot;

    use super::*;

    struct PartialReader {
        data: Vec<u8>,
        pos: usize,
        chunk_size: usize,
        yield_once: bool,
    }

    impl AsyncRead for PartialReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.yield_once {
                self.yield_once = false;
                return Poll::Pending;
            }
            if self.pos >= self.data.len() {
                return Poll::Ready(Ok(()));
            }
            let end = (self.pos + self.chunk_size).min(self.data.len());
            let take = (end - self.pos).min(buf.remaining());
            buf.put_slice(&self.data[self.pos..self.pos + take]);
            self.pos += take;
            Poll::Ready(Ok(()))
        }
    }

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

        let mut reader = FrameReader::new(Cursor::new(buf));
        for expected in frames {
            let actual = reader
                .read_frame()
                .await
                .expect("read frame")
                .expect("frame present");
            assert_eq!(actual, expected);
        }
        assert!(reader.read_frame().await.expect("eof").is_none());
    }

    #[tokio::test]
    async fn cancel_safe_mid_frame_read() {
        let expected = Frame::IpcData {
            channel: ChannelId(42),
            payload: b"hello-world-frame-payload".to_vec(),
        };
        let mut wire = Vec::new();
        write_frame(&mut wire, &expected)
            .await
            .expect("encode frame");

        let (mut writer, reader) = tokio::io::duplex(128);
        let mut frame_reader = FrameReader::new(reader);
        let split = 7; // inside header + channel prefix

        writer.write_all(&wire[..split]).await.expect("write part1");
        let (tx, mut rx) = oneshot::channel::<()>();
        let _ = tx.send(());

        // Sibling branch wins after FrameReader has consumed the first partial bytes.
        tokio::select! {
            biased;
            res = frame_reader.read_frame() => panic!("unexpected early frame: {res:?}"),
            _ = &mut rx => {},
        }

        writer.write_all(&wire[split..]).await.expect("write part2");
        let decoded = frame_reader
            .read_frame()
            .await
            .expect("resume read")
            .expect("frame decoded");
        assert_eq!(decoded, expected);
    }

    #[tokio::test]
    async fn partial_reader_decodes_cleanly() {
        let expected = Frame::Control(br#"{"type":"ping"}"#.to_vec());
        let mut wire = Vec::new();
        write_frame(&mut wire, &expected)
            .await
            .expect("encode frame");
        let stream = PartialReader {
            data: wire,
            pos: 0,
            chunk_size: 2,
            yield_once: false,
        };
        let mut reader = FrameReader::new(stream);
        assert_eq!(reader.read_frame().await.expect("read"), Some(expected));
        assert!(reader.read_frame().await.expect("eof").is_none());
    }

    #[tokio::test]
    async fn truncated_header_returns_error() {
        let mut reader = FrameReader::new(Cursor::new(vec![0_u8, 0_u8, 4_u8]));
        let err = reader
            .read_frame()
            .await
            .expect_err("truncated header should fail");
        assert!(matches!(
            err,
            ProtocolError::TruncatedFrame {
                expected: HEADER_LEN,
                actual: 3
            }
        ));
    }

    #[tokio::test]
    async fn rejects_oversized_frame_header() {
        let mut buf = (u32::try_from(MAX_FRAME_LEN + 1).expect("fits u32"))
            .to_be_bytes()
            .to_vec();
        buf.push(TAG_CONTROL);

        let mut reader = FrameReader::new(Cursor::new(buf));
        let err = reader
            .read_frame()
            .await
            .expect_err("oversized frame should fail");
        assert!(matches!(err, ProtocolError::FrameTooLarge { .. }));
    }

    #[tokio::test]
    async fn round_trip_over_tiny_duplex_partial_vectored_writes() {
        let frames = vec![
            Frame::client_message(&ClientMessage::Ping).expect("encode ping"),
            Frame::IpcOpen(ChannelId(99)),
            Frame::IpcData {
                channel: ChannelId(99),
                payload: b"abcdefghijklmnopqrstuvwxyz0123456789".to_vec(),
            },
            Frame::IpcClose(ChannelId(99)),
        ];
        let to_send = frames.clone();
        let (mut writer, reader) = tokio::io::duplex(3);
        let send_task = tokio::spawn(async move {
            for frame in &to_send {
                write_frame(&mut writer, frame).await.expect("write frame");
            }
        });

        let mut frame_reader = FrameReader::new(reader);
        for expected in frames {
            let actual = frame_reader
                .read_frame()
                .await
                .expect("read frame")
                .expect("frame present");
            assert_eq!(actual, expected);
        }
        send_task.await.expect("sender finished");
        assert!(frame_reader.read_frame().await.expect("eof").is_none());
    }
}
