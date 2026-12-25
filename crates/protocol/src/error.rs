//! Error types returned by wire-protocol framing, discovery, and authentication routines.

use std::io;

use thiserror::Error;

/// Errors returned while encoding, decoding, or authenticating protocol frames.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// Underlying socket or stream I/O failure.
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),

    /// JSON serialization or deserialization failed.
    #[error("json codec error: {0}")]
    Json(#[from] serde_json::Error),

    /// Incoming frame exceeded [`crate::MAX_FRAME_LEN`].
    #[error("frame payload length {len} exceeds maximum {max}")]
    FrameTooLarge {
        /// Frame length declared on the wire.
        len: usize,
        /// Maximum permitted payload length.
        max: usize,
    },

    /// Incoming frame had a shorter body than its tag required.
    #[error("truncated frame body: expected at least {expected} bytes, got {actual}")]
    TruncatedFrame {
        /// Minimum number of bytes required for the header or body.
        expected: usize,
        /// Actual number of bytes received before EOF.
        actual: usize,
    },

    /// Incoming frame carried an unrecognized tag byte.
    #[error("unknown frame tag: {0:#04x}")]
    UnknownFrameTag(u8),

    /// Discovery packet did not match the expected magic string.
    #[error("invalid discovery magic string")]
    InvalidDiscoveryMagic,

    /// Hex-encoded token, nonce, or MAC was malformed.
    #[error("invalid hex encoding: {0}")]
    InvalidHex(#[from] hex::FromHexError),

    /// HMAC key length rejected by the cryptographic primitive.
    #[error("invalid hmac key length")]
    InvalidKeyLength,
}
