use core::net::{
    IpAddr,
    Ipv4Addr,
};
use std::env;
use std::path::{
    Path,
    PathBuf,
};

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::fs::{
    read_etc_hostname,
    write_private_file,
};
use deck_discord_protocol::text::AsciiCaseInsensitiveKey;
use deck_discord_protocol::{
    AuthToken,
    DEFAULT_DISCOVERY_PORT,
    DEFAULT_TCP_PORT,
    DiscordAppId,
    auth,
};
use directories::ProjectDirs;
use hashbrown::HashMap;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::fs;

/// Controls where the PC stub relay places the idle stub executable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum StubMode {
    /// Store stubs inside the daemon's own data directory (never touches Steam).
    #[default]
    Isolated,
    /// Opt-in strict Discord Quest mode: place stubs under `<path>/steamapps/common/<installdir>`
    /// alongside a temporary `appmanifest_<appid>.acf` when no real installation exists there.
    SteamLibrary { path: PathBuf },
}

/// Optional manual override for non-Steam games or titles absent from Discord's DB.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomGameMapping {
    /// Discord [`DiscordAppId`] snowflake (if known).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discord_app_id: Option<DiscordAppId>,
    /// Display name shown in logs and status snapshots.
    pub display_name: String,
    /// Relative executable path suffix used for the stub binary.
    pub executable_path: String,
    /// Optional command-line arguments passed to the stub process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<String>,
}

/// Persistent TOML configuration for `deck-discord-pc`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PcConfig {
    /// Stable identifier announced during LAN discovery.
    pub pc_id: String,
    /// Optional display hostname override (defaults to OS hostname).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname_override: Option<String>,
    /// Interface address to bind the TCP relay server on.
    pub bind_addr: IpAddr,
    /// TCP port for authenticated relay control and IPC tunneling.
    pub tcp_port: u16,
    /// UDP port for LAN auto-discovery probes.
    pub discovery_port: u16,
    /// Whether to respond to LAN UDP discovery broadcasts.
    pub enable_discovery: bool,
    /// Shared secret token issued to paired Steam Decks (256-bit hex).
    pub auth_token: AuthToken,
    /// Seconds without a heartbeat before an active game stub is terminated.
    pub heartbeat_timeout_secs: u64,
    /// Stub storage strategy (isolated by default, opt-in Steam library).
    pub stub_mode: StubMode,
    /// Optional explicit path to `deck-discord-stub` binary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stub_binary_override: Option<PathBuf>,
    /// Optional explicit path to Discord's local IPC socket or named pipe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discord_ipc_override: Option<PathBuf>,
    /// Cache TTL for Discord's detectable applications database (hours).
    pub detectable_db_ttl_hours: u64,
    /// Whether to show the system tray icon when a desktop session is available.
    pub enable_tray: bool,
    /// Manual mappings keyed by Steam [`deck_discord_protocol::SteamAppId`], executable name,
    /// or game title (matched ASCII-case-insensitively).
    #[serde(default)]
    pub custom_mappings: HashMap<AsciiCaseInsensitiveKey, CustomGameMapping>,
}

impl Default for PcConfig {
    fn default() -> Self {
        Self {
            pc_id: format!("pc-{}", &auth::generate_nonce_hex()[..12]),
            hostname_override: None,
            bind_addr: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            tcp_port: DEFAULT_TCP_PORT,
            discovery_port: DEFAULT_DISCOVERY_PORT,
            enable_discovery: true,
            auth_token: auth::generate_token(),
            heartbeat_timeout_secs: 15,
            stub_mode: StubMode::Isolated,
            stub_binary_override: None,
            discord_ipc_override: None,
            detectable_db_ttl_hours: 24,
            enable_tray: true,
            custom_mappings: HashMap::new(),
        }
    }
}

impl PcConfig {
    /// Returns the OS-appropriate config, data, and runtime directories.
    pub fn project_dirs() -> Result<ProjectDirs> {
        ProjectDirs::from("dev", "deck-discord-presence", "deck-discord-presence")
            .context("could not resolve platform configuration directories")
    }

    /// Returns the default path to `config.toml`.
    pub fn default_config_path() -> Result<PathBuf> {
        Ok(Self::project_dirs()?.config_dir().join("config.toml"))
    }

    /// Returns the default directory for cached detectable DB and isolated stubs.
    pub fn default_data_dir() -> Result<PathBuf> {
        Ok(Self::project_dirs()?.data_local_dir().to_path_buf())
    }

    /// Returns the directory for local daemon control sockets/state.
    pub fn default_runtime_dir() -> Result<PathBuf> {
        let dirs = Self::project_dirs()?;
        Ok(dirs
            .runtime_dir()
            .unwrap_or_else(|| dirs.data_local_dir())
            .to_path_buf())
    }

    /// Loads `config.toml`, creating and persisting a default config if missing.
    pub async fn load_or_create(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if fs::try_exists(path).await? {
            let content = fs::read_to_string(path)
                .await
                .with_context(|| format!("failed to read config at {}", path.display()))?;
            let config: Self = toml::from_str(&content)
                .with_context(|| format!("failed to parse config at {}", path.display()))?;
            return Ok(config);
        }

        let config = Self::default();
        config.save(path).await?;
        Ok(config)
    }

    /// Writes the configuration atomically with owner-only permissions on Unix.
    pub async fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await.with_context(|| {
                format!("failed to create config directory {}", parent.display())
            })?;
        }
        let serialized = toml::to_string_pretty(self).context("failed to serialize config")?;
        write_private_file(path, serialized.as_bytes())
            .await
            .with_context(|| format!("failed to write config at {}", path.display()))
    }

    /// Returns the hostname announced to Steam Deck clients.
    #[must_use]
    pub async fn effective_hostname(&self) -> String {
        if let Some(ref custom) = self.hostname_override {
            return custom.clone();
        }
        if let Some(name) = env::var("HOSTNAME")
            .or_else(|_| env::var("COMPUTERNAME"))
            .ok()
            .filter(|name| !name.trim().is_empty())
        {
            return name;
        }
        read_etc_hostname().await.unwrap_or_else(|| "PC".to_owned())
    }
}
