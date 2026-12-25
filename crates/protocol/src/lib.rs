//! Shared wire protocol, LAN discovery packets, framing, and authentication
//! primitives for the Steam Deck → PC Discord activity relay.

#![warn(missing_docs, clippy::missing_errors_doc)]

pub mod auth;
pub mod discovery;
pub mod error;
pub mod framing;
pub mod fs;
pub mod messages;
pub mod text;
pub mod types;

pub use error::ProtocolError;
pub use framing::{
    Frame,
    FrameReader,
    write_frame,
};
pub use messages::{
    ClientMessage,
    ServerMessage,
};
pub use types::{
    AuthToken,
    ChannelId,
    DiscordAppId,
    GameInfo,
    OsKind,
    PcPresenceState,
    PcStatusSnapshot,
    SteamAppId,
};

/// Wire protocol version negotiated during handshake and discovery.
pub const PROTOCOL_VERSION: u16 = 1;

/// Default UDP port used for LAN auto-discovery probes and announcements.
pub const DEFAULT_DISCOVERY_PORT: u16 = 48720;

/// Default TCP port used by the PC daemon for relay control and IPC tunneling.
pub const DEFAULT_TCP_PORT: u16 = 48721;

/// Default loopback TCP port on the Steam Deck for the Proton named-pipe bridge.
pub const DEFAULT_IPC_BRIDGE_PORT: u16 = 48722;

/// Maximum permitted wire frame payload size (1 MiB) to guard against OOM.
pub const MAX_FRAME_LEN: usize = 1024 * 1024;
