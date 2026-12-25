//! Steam Deck daemon for the Steam Deck to PC Discord activity relay.
//!
//! Runs as user `deck` with no root privileges under the Decky Loader 4.0 plugin
//! (or standalone). It polls `/proc` for native, Proton, and non-Steam games,
//! serves `/run/user/<uid>/discord-ipc-0` and a loopback TCP endpoint for the
//! Proton named-pipe bridge, and tunnels game-state heartbeats and Discord SDK
//! IPC traffic over one authenticated LAN TCP connection to `deck-discord-pc`.

pub mod config;
pub mod control;
pub mod ipc_listener;
pub mod lan_client;
pub mod proc_watcher;
pub mod proton_bridge;
pub mod runtime;
pub mod state;
pub mod steam;

pub use config::{
    DeckConfig,
    LanDesiredState,
    LanTarget,
};
pub use proc_watcher::GameEvent;
pub use state::{
    ConnectedPeer,
    ConnectionState,
    DeckState,
    DeckStateSnapshot,
};
