use std::path::{
    Path,
    PathBuf,
};

use anyhow::{
    Context,
    Result,
};
use deck_discord_protocol::{
    DEFAULT_DISCOVERY_PORT,
    DEFAULT_TCP_PORT,
    auth,
};
use directories::ProjectDirs;
use hashbrown::HashMap;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::io::AsyncWriteExt;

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
    /// Discord application ID snowflake (if known).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discord_app_id: Option<String>,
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
    pub bind_addr: String,
    /// TCP port for authenticated relay control and IPC tunneling.
    pub tcp_port: u16,
    /// UDP port for LAN auto-discovery probes.
    pub discovery_port: u16,
    /// Whether to respond to LAN UDP discovery broadcasts.
    pub enable_discovery: bool,
    /// Shared secret token issued to paired Steam Decks (256-bit hex).
    pub auth_token: String,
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
    /// Manual mappings keyed by Steam `AppID` string, executable name, or game title.
    #[serde(default)]
    pub custom_mappings: HashMap<String, CustomGameMapping>,
}

impl Default for PcConfig {
    fn default() -> Self {
        Self {
            pc_id: format!("pc-{}", &auth::generate_nonce_hex()[..12]),
            hostname_override: None,
            bind_addr: "0.0.0.0".to_owned(),
            tcp_port: DEFAULT_TCP_PORT,
            discovery_port: DEFAULT_DISCOVERY_PORT,
            enable_discovery: true,
            auth_token: auth::generate_token_hex(),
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
    pub async fn load_or_create(path: &Path) -> Result<Self> {
        if tokio::fs::try_exists(path).await? {
            let content = tokio::fs::read_to_string(path)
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
    pub async fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.with_context(|| {
                format!("failed to create config directory {}", parent.display())
            })?;
        }
        let serialized = toml::to_string_pretty(self).context("failed to serialize config")?;
        write_private_file(path, serialized.as_bytes()).await
    }

    /// Returns the hostname announced to Steam Deck clients.
    #[must_use]
    pub async fn effective_hostname(&self) -> String {
        if let Some(ref custom) = self.hostname_override {
            return custom.clone();
        }
        if let Some(name) = std::env::var("HOSTNAME")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .ok()
            .filter(|name| !name.trim().is_empty())
        {
            return name;
        }
        read_etc_hostname().await.unwrap_or_else(|| "PC".to_owned())
    }
}

async fn write_private_file(path: &Path, content: &[u8]) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.toml");
    let nonce = auth::generate_nonce_hex();
    let tmp_path = parent.join(format!(".{file_name}.{}.tmp", &nonce[..12]));

    let write_res = async {
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options
            .open(&tmp_path)
            .await
            .with_context(|| format!("failed to create temporary config {}", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .await
                .with_context(|| {
                    format!("failed to restrict permissions on {}", tmp_path.display())
                })?;
        }
        file.write_all(content)
            .await
            .with_context(|| format!("failed to write temporary config {}", tmp_path.display()))?;
        file.sync_all()
            .await
            .with_context(|| format!("failed to sync temporary config {}", tmp_path.display()))?;
        drop(file);
        tokio::fs::rename(&tmp_path, path)
            .await
            .with_context(|| format!("failed to replace config at {}", path.display()))?;
        Ok(())
    }
    .await;

    if write_res.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    write_res
}

async fn read_etc_hostname() -> Option<String> {
    tokio::fs::read_to_string("/etc/hostname")
        .await
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}
