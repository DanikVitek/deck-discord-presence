use std::sync::Arc;

use deck_discord_protocol::{
    GameInfo,
    OsKind,
    PcStatusSnapshot,
    ServerMessage,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::sync::watch;

use crate::config::{
    DeckConfig,
    LanDesiredState,
};

/// Current LAN connection lifecycle state reported to Decky QAM.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionState {
    #[default]
    NotPaired,
    Disabled,
    Disconnected,
    Connecting,
    Connected,
}

/// Live identity reported by the currently connected PC daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectedPeer {
    pub hostname: String,
    pub os: OsKind,
}

/// Complete live state snapshot pushed to the Decky 4.0 frontend via NDJSON events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeckStateSnapshot {
    pub connection_state: ConnectionState,
    pub last_error: Option<String>,
    pub config: ConfigView,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connected_peer: Option<ConnectedPeer>,
    pub active_game: Option<GameInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pc_status: Option<PcStatusSnapshot>,
    pub local_ipc_clients: u32,
    pub ipc_socket_path: Option<String>,
    pub proton_launch_option: String,
    pub proton_bridge_available: bool,
}

/// Redacted view of [`DeckConfig`] sent to the UI (never exposes the raw `auth_token`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors independent boolean toggles serialized to the Decky QAM UI"
)]
pub struct ConfigView {
    pub enabled: bool,
    pub stub_relay_enabled: bool,
    pub ipc_tunnel_enabled: bool,
    pub proton_auto_bridge: bool,
    pub poll_interval_ms: u64,
    pub paired: bool,
    pub pc_host: Option<String>,
    pub pc_port: u16,
    pub pc_hostname: Option<String>,
    pub pc_os: Option<OsKind>,
    pub device_name: String,
    pub ipc_bridge_port: u16,
    pub ignored_exes: Vec<String>,
}

impl From<&DeckConfig> for ConfigView {
    fn from(cfg: &DeckConfig) -> Self {
        Self {
            enabled: cfg.enabled,
            stub_relay_enabled: cfg.stub_relay_enabled,
            ipc_tunnel_enabled: cfg.ipc_tunnel_enabled,
            proton_auto_bridge: cfg.proton_auto_bridge,
            poll_interval_ms: cfg.poll_interval_ms,
            paired: cfg.is_paired(),
            pc_host: cfg.pc_host.clone(),
            pc_port: cfg.pc_port,
            pc_hostname: cfg.pc_hostname.clone(),
            pc_os: cfg.pc_os,
            device_name: cfg.device_name.clone(),
            ipc_bridge_port: cfg.ipc_bridge_port,
            ignored_exes: cfg.ignored_exes.clone(),
        }
    }
}

/// Thread-safe shared state for the Steam Deck daemon.
#[derive(Debug)]
pub struct DeckState {
    tx: watch::Sender<DeckStateSnapshot>,
}

impl DeckState {
    /// Creates a new shared state initialized from `config`.
    #[must_use]
    pub fn new(
        config: &DeckConfig,
        proton_launch_option: String,
        proton_bridge_available: bool,
    ) -> Arc<Self> {
        let connection_state = match config.lan_desired_state() {
            LanDesiredState::Disabled => ConnectionState::Disabled,
            LanDesiredState::NotPaired => ConnectionState::NotPaired,
            LanDesiredState::Connect(_) => ConnectionState::Connecting,
        };
        let snapshot = DeckStateSnapshot {
            connection_state,
            config: ConfigView::from(config),
            proton_launch_option,
            proton_bridge_available,
            ..DeckStateSnapshot::default()
        };
        let (tx, _rx) = watch::channel(snapshot);
        Arc::new(Self { tx })
    }

    /// Subscribes to live state changes.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<DeckStateSnapshot> {
        self.tx.subscribe()
    }

    /// Returns a cloned snapshot of current state.
    #[must_use]
    pub fn snapshot(&self) -> DeckStateSnapshot {
        self.tx.borrow().clone()
    }

    /// Returns a clone of the currently active game without cloning the full snapshot.
    #[must_use]
    pub fn active_game(&self) -> Option<GameInfo> {
        self.tx.borrow().active_game.clone()
    }

    /// Returns the currently active game if stub relay forwarding is enabled.
    #[must_use]
    pub fn active_game_for_relay(&self) -> Option<GameInfo> {
        let snap = self.tx.borrow();
        (snap.config.enabled && snap.config.stub_relay_enabled)
            .then(|| snap.active_game.clone())
            .flatten()
    }

    /// Serializes the current state snapshot to JSON without cloning it first.
    pub fn to_json_value(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(&*self.tx.borrow())
    }

    /// Mutates state and broadcasts the updated snapshot only when `f` returns `true`.
    pub fn update(&self, f: impl FnOnce(&mut DeckStateSnapshot) -> bool) {
        self.tx.send_if_modified(f);
    }

    /// Applies an incoming [`ServerMessage::PcStatus`] update from the PC daemon.
    pub fn apply_pc_status(&self, status: ServerMessage) {
        if let ServerMessage::PcStatus(pc_status) = status {
            self.update(|s| set_if_changed(&mut s.pc_status, Some(pc_status)));
        }
    }
}

/// Replaces `slot` with `value` and returns `true` only when the value changed.
pub(crate) fn set_if_changed<T: PartialEq>(slot: &mut T, value: T) -> bool {
    if *slot == value {
        false
    } else {
        *slot = value;
        true
    }
}
