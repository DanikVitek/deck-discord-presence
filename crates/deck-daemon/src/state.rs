use std::sync::Arc;

use deck_discord_protocol::{
    DiscordAppId,
    GameInfo,
    OsKind,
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

/// Complete live state snapshot pushed to the Decky 4.0 frontend via NDJSON events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeckStateSnapshot {
    pub connection_state: ConnectionState,
    pub last_error: Option<String>,
    pub config: ConfigView,
    pub active_game: Option<GameInfo>,
    pub pc_matched_game: Option<String>,
    pub pc_discord_app_id: Option<DiscordAppId>,
    pub pc_stub_path: Option<String>,
    pub pc_stub_running: bool,
    pub pc_rpc_fallback_active: bool,
    pub pc_ipc_active_channels: u32,
    pub pc_detectable_db_count: usize,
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

    /// Serializes the current state snapshot to JSON without cloning it first.
    pub fn to_json_value(&self) -> serde_json::Result<serde_json::Value> {
        serde_json::to_value(&*self.tx.borrow())
    }

    /// Mutates state and broadcasts the updated snapshot to subscribers.
    pub fn update(&self, f: impl FnOnce(&mut DeckStateSnapshot)) {
        self.tx.send_modify(f);
    }

    /// Applies an incoming [`ServerMessage::PcStatus`] update from the PC daemon.
    pub fn apply_pc_status(&self, status: ServerMessage) {
        if let ServerMessage::PcStatus {
            matched_game,
            discord_app_id,
            stub_path,
            stub_running,
            rpc_fallback_active,
            ipc_active_channels,
            detectable_db_count,
        } = status
        {
            self.update(|s| {
                s.pc_matched_game = matched_game;
                s.pc_discord_app_id = discord_app_id;
                s.pc_stub_path = stub_path;
                s.pc_stub_running = stub_running;
                s.pc_rpc_fallback_active = rpc_fallback_active;
                s.pc_ipc_active_channels = ipc_active_channels;
                s.pc_detectable_db_count = detectable_db_count;
            });
        }
    }
}
