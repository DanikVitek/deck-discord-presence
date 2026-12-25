//! PC-side daemon for the Steam Deck → PC Discord activity relay.
//!
//! Combines:
//! - PC stub process: caches Discord's detectable games database and spawns an idle
//!   `deck-discord-stub` executable at the game's expected relative path.
//! - Discord SDK IPC tunnel: multiplexes raw `discord-ipc-0` byte streams from the Steam Deck
//!   to the local PC Discord Unix socket (Linux) or named pipe (Windows).

pub mod autostart;
pub mod config;
pub mod control;
pub mod detectable;
pub mod discord_ipc;
pub mod discovery;
pub mod rpc_presence;
pub mod runtime;
pub mod server;
pub mod state;
pub mod stub_manager;
pub mod tray;

pub use config::{
    CustomGameMapping,
    PcConfig,
    StubMode,
};
pub use detectable::{
    DetectableDb,
    MatchedGame,
    PresenceStrategy,
    StubTarget,
};
pub use rpc_presence::RpcPresenceManager;
pub use state::{
    DaemonState,
    PairingError,
    StatusSnapshot,
};
pub use stub_manager::{
    RelativeExePath,
    StubManager,
};

/// Formats an [`anyhow::Error`] with its full cause chain (`{err:#}`) lazily without allocation.
pub(crate) fn err_chain(err: &anyhow::Error) -> impl core::fmt::Display + '_ {
    core::fmt::from_fn(move |f| write!(f, "{err:#}"))
}
