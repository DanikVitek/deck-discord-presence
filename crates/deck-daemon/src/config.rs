use std::env;
use std::path::Path;

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::fs::{
    read_etc_hostname,
    write_private_file,
};
use deck_discord_protocol::{
    AuthToken,
    DEFAULT_DISCOVERY_PORT,
    DEFAULT_IPC_BRIDGE_PORT,
    DEFAULT_TCP_PORT,
    OsKind,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::fs;

/// Validated connection parameters for an active, paired PC relay daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LanTarget {
    pub host: String,
    pub port: u16,
    pub token: AuthToken,
    pub device_name: String,
}

/// Desired LAN connection lifecycle state derived from [`DeckConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LanDesiredState {
    Disabled,
    NotPaired,
    Connect(LanTarget),
}

/// Persistent JSON configuration stored in `DECKY_PLUGIN_SETTINGS_DIR/settings.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors independent user-facing boolean toggles in settings.json"
)]
pub struct DeckConfig {
    /// Master enable switch for the relay.
    pub enabled: bool,
    /// Enable PC stub relay (game detection + heartbeats for PC stub process).
    pub stub_relay_enabled: bool,
    /// Enable Discord SDK IPC tunnel (`discord-ipc-0` forwarding to PC Discord).
    pub ipc_tunnel_enabled: bool,
    /// Automatically launch `deck-discord-pipe-bridge.exe` into running Proton prefixes.
    pub proton_auto_bridge: bool,
    /// `/proc` polling interval in milliseconds (clamped to `1000..=5000`).
    pub poll_interval_ms: u64,
    /// Paired PC hostname or IP address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pc_host: Option<String>,
    /// Paired PC TCP relay port.
    pub pc_port: u16,
    /// UDP port used for LAN auto-discovery.
    pub discovery_port: u16,
    /// Friendly hostname of the paired PC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pc_hostname: Option<String>,
    /// Operating system of the paired PC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pc_os: Option<OsKind>,
    /// Shared 256-bit hex authentication token obtained during PIN pairing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_token: Option<AuthToken>,
    /// Friendly device name reported to the PC daemon.
    pub device_name: String,
    /// Loopback TCP port on `127.0.0.1` for the Proton named-pipe bridge.
    pub ipc_bridge_port: u16,
    /// Additional executable basenames to ignore during `/proc` scanning.
    #[serde(default)]
    pub ignored_exes: Vec<String>,
}

impl Default for DeckConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            stub_relay_enabled: true,
            ipc_tunnel_enabled: true,
            proton_auto_bridge: true,
            poll_interval_ms: 2000,
            pc_host: None,
            pc_port: DEFAULT_TCP_PORT,
            discovery_port: DEFAULT_DISCOVERY_PORT,
            pc_hostname: None,
            pc_os: None,
            auth_token: None,
            device_name: default_device_name(),
            ipc_bridge_port: DEFAULT_IPC_BRIDGE_PORT,
            ignored_exes: Vec::new(),
        }
    }
}

impl DeckConfig {
    /// Clamps user-editable intervals into safe bounds.
    pub fn sanitize(&mut self) {
        self.poll_interval_ms = self.poll_interval_ms.clamp(1000, 5000);
        if self.pc_port == 0 {
            self.pc_port = DEFAULT_TCP_PORT;
        }
        if self.discovery_port == 0 {
            self.discovery_port = DEFAULT_DISCOVERY_PORT;
        }
        if self.ipc_bridge_port == 0 {
            self.ipc_bridge_port = DEFAULT_IPC_BRIDGE_PORT;
        }
    }

    /// Returns `true` when paired with a PC host and auth token.
    #[must_use]
    pub fn is_paired(&self) -> bool {
        self.pc_host.as_deref().is_some_and(|h| !h.is_empty())
            && self.auth_token.as_ref().is_some_and(|t| !t.is_empty())
    }

    /// Derives the desired LAN connection state from this configuration.
    #[must_use]
    pub fn lan_desired_state(&self) -> LanDesiredState {
        if !self.enabled {
            return LanDesiredState::Disabled;
        }
        if let Some(host) = self.pc_host.as_deref().filter(|h| !h.is_empty())
            && let Some(token) = self.auth_token.as_ref().filter(|t| !t.is_empty())
        {
            return LanDesiredState::Connect(LanTarget {
                host: host.to_owned(),
                port: self.pc_port,
                token: token.clone(),
                device_name: self.device_name.clone(),
            });
        }
        LanDesiredState::NotPaired
    }

    /// Returns the loopback bridge port when the local IPC listeners should be active.
    #[must_use]
    pub fn ipc_bridge_listen_port(&self) -> Option<u16> {
        (self.enabled && self.ipc_tunnel_enabled && self.is_paired())
            .then_some(self.ipc_bridge_port)
    }

    /// Loads `settings.json` from `settings_dir`, creating defaults if absent.
    pub async fn load_or_create(settings_dir: impl AsRef<Path>) -> Result<Self> {
        let settings_dir = settings_dir.as_ref();
        let path = settings_dir.join("settings.json");
        if fs::try_exists(&path).await? {
            let text = fs::read_to_string(&path)
                .await
                .with_context(|| format!("failed to read {}", path.display()))?;
            let mut cfg: Self = serde_json::from_str(&text)
                .with_context(|| format!("failed to parse {}", path.display()))?;
            cfg.sanitize();
            return Ok(cfg);
        }
        let cfg = Self {
            device_name: resolve_default_device_name().await,
            ..Self::default()
        };
        cfg.save(settings_dir).await?;
        Ok(cfg)
    }

    /// Persists `settings.json` atomically into `settings_dir` with owner-only permissions.
    pub async fn save(&self, settings_dir: impl AsRef<Path>) -> Result<()> {
        let settings_dir = settings_dir.as_ref();
        fs::create_dir_all(settings_dir).await?;
        let path = settings_dir.join("settings.json");
        let serialized = serde_json::to_vec_pretty(self)?;
        write_private_file(&path, &serialized)
            .await
            .with_context(|| format!("failed to write {}", path.display()))
    }
}

async fn resolve_default_device_name() -> String {
    if let Some(name) = env::var("HOSTNAME").ok().filter(|s| !s.trim().is_empty()) {
        return name;
    }
    read_etc_hostname()
        .await
        .unwrap_or_else(|| "Steam Deck".to_owned())
}

fn default_device_name() -> String {
    env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Steam Deck".to_owned())
}
