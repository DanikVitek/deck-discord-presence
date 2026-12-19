//! Steam Deck daemon for the Steam Deck → PC Discord activity relay.
//!
//! Runs as user `deck` (no root required) under the Decky Loader 4.0 plugin
//! (or standalone), polling `/proc` for running native/Proton/non-Steam games,
//! serving `/run/user/<uid>/discord-ipc-0` plus a loopback TCP endpoint for the
//! Proton named-pipe bridge, and tunneling both game-state heartbeats and Discord SDK IPC traffic over a
//! single authenticated LAN TCP connection to `deck-discord-pc`.

pub mod config;
pub mod control;
pub mod ipc_listener;
pub mod lan_client;
pub mod proc_watcher;
pub mod proton_bridge;
pub mod state;
pub mod steam;

pub use config::DeckConfig;
pub use state::{
    ConnectionState,
    DeckState,
    DeckStateSnapshot,
};
