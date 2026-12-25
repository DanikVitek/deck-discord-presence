//! Core protocol identifiers, OS metadata, and presence state types.

use core::fmt;
use core::num::ParseIntError;
use core::str::FromStr;

use serde::{
    Deserialize,
    Serialize,
};
use subtle::ConstantTimeEq;

/// Shared 256-bit hex authentication token exchanged after pairing.
///
/// [`fmt::Debug`] is redacted to avoid leaking tokens in logs or error reports.
#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AuthToken(String);

impl AuthToken {
    /// Creates a new [`AuthToken`] wrapping a hex-encoded secret string.
    #[must_use]
    pub const fn new(value: String) -> Self {
        Self(value)
    }

    /// Borrows the raw hex-encoded secret token.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns `true` if the token string is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl PartialEq for AuthToken {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_bytes().ct_eq(other.0.as_bytes()).into()
    }
}

impl AsRef<str> for AuthToken {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<String> for AuthToken {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for AuthToken {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Steam application identifier (e.g., `1245620` for Elden Ring).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SteamAppId(pub u32);

impl From<u32> for SteamAppId {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl FromStr for SteamAppId {
    type Err = ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.trim().parse::<u32>().map(Self)
    }
}

impl fmt::Display for SteamAppId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Discord application identifier snowflake string from Discord's detectable DB.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DiscordAppId(pub String);

impl DiscordAppId {
    /// Borrows the raw Discord application ID string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for DiscordAppId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<String> for DiscordAppId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for DiscordAppId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for DiscordAppId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifier distinguishing concurrent multiplexed `discord-ipc-0` connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChannelId(pub u32);

impl From<u32> for ChannelId {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Operating system reported by the PC daemon or matched against Discord's DB.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OsKind {
    /// Linux host.
    Linux,
    /// Windows host.
    Windows,
    /// macOS host.
    MacOs,
    /// Unrecognized operating system.
    Other,
}

impl OsKind {
    /// Returns the OS identifier for the currently compiled target.
    #[must_use]
    pub const fn current() -> Self {
        cfg_select! {
            target_os = "linux" => Self::Linux,
            target_os = "windows" => Self::Windows,
            target_os = "macos" => Self::MacOs,
            _ => Self::Other,
        }
    }

    /// Returns the Discord detectable DB `executables[].os` value.
    #[must_use]
    pub const fn as_discord_os(self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::Windows => "win32",
            Self::MacOs => "darwin",
            Self::Other => "unknown",
        }
    }
}

impl fmt::Display for OsKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Linux => "linux",
            Self::Windows => "windows",
            Self::MacOs => "macos",
            Self::Other => "other",
        };
        f.write_str(label)
    }
}

/// Current game-presence relay state reported by the PC daemon.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PcPresenceState {
    /// No active game session is being relayed.
    #[default]
    Idle,
    /// A Deck game is running, but no Discord catalog entry or custom mapping matched it.
    Unmatched,
    /// An idle `deck-discord-stub` process is running for OS process detection.
    Stub {
        /// Matched Discord catalog or custom display name.
        game_name: String,
        /// Matched Discord application ID, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        discord_app_id: Option<DiscordAppId>,
        /// Filesystem path where the idle stub binary is currently running.
        stub_path: String,
    },
    /// Fallback `SET_ACTIVITY` Rich Presence is active over local Discord IPC.
    RpcFallback {
        /// Matched Discord catalog or custom display name.
        game_name: String,
        /// Official Discord application ID used for `SET_ACTIVITY`.
        discord_app_id: DiscordAppId,
    },
    /// Fallback RPC is paused because the game opened its own Discord SDK IPC channel.
    PausedForSdkIpc {
        /// Matched Discord catalog or custom display name.
        game_name: String,
        /// Official Discord application ID paused while SDK IPC is active.
        discord_app_id: DiscordAppId,
    },
    /// A matching game was found, but launching the stub or fallback RPC failed.
    LaunchFailed {
        /// Matched Discord catalog or custom display name.
        game_name: String,
        /// Matched Discord application ID, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        discord_app_id: Option<DiscordAppId>,
    },
}

impl PcPresenceState {
    /// Returns the matched Discord game name, if any.
    #[must_use]
    pub fn matched_game_name(&self) -> Option<&str> {
        match self {
            Self::Idle | Self::Unmatched => None,
            Self::Stub { game_name, .. }
            | Self::RpcFallback { game_name, .. }
            | Self::PausedForSdkIpc { game_name, .. }
            | Self::LaunchFailed { game_name, .. } => Some(game_name.as_str()),
        }
    }

    /// Returns the matched [`DiscordAppId`], if any.
    #[must_use]
    pub const fn discord_app_id(&self) -> Option<&DiscordAppId> {
        match self {
            Self::Idle | Self::Unmatched => None,
            Self::Stub { discord_app_id, .. } | Self::LaunchFailed { discord_app_id, .. } => {
                discord_app_id.as_ref()
            }
            Self::RpcFallback { discord_app_id, .. }
            | Self::PausedForSdkIpc { discord_app_id, .. } => Some(discord_app_id),
        }
    }

    /// Returns `true` when either a stub process or fallback RPC activity is active.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self, Self::Stub { .. } | Self::RpcFallback { .. })
    }

    /// Returns `true` when a stub process is currently active.
    #[must_use]
    pub const fn is_stub(&self) -> bool {
        matches!(self, Self::Stub { .. })
    }

    /// Returns `true` when fallback `SET_ACTIVITY` RPC is currently active.
    #[must_use]
    pub const fn is_rpc_fallback(&self) -> bool {
        matches!(self, Self::RpcFallback { .. })
    }
}

/// Live status payload sent from the PC daemon to the Steam Deck.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PcStatusSnapshot {
    /// Active presence state on the PC daemon.
    pub presence: PcPresenceState,
    /// Number of currently active tunneled `discord-ipc-0` channels.
    pub ipc_active_channels: u32,
    /// Number of indexed entries in the PC daemon's Discord detectable database.
    pub detectable_db_count: usize,
}

/// Metadata describing a game currently running on the Steam Deck.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GameInfo {
    /// Steam [`SteamAppId`] when detected from Steam env vars or manifests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<SteamAppId>,
    /// Human-readable game title (from `appmanifest`, `shortcuts.vdf`, or exe fallback).
    pub name: String,
    /// Steam `installdir` folder name when known (used for opt-in Quest mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_dir: Option<String>,
    /// Full executable path or Proton Windows executable path.
    pub exe_path: String,
    /// Executable file name (e.g., `eldenring.exe` or `cs2`).
    pub exe_name: String,
    /// Whether the game is running under Proton/Wine.
    #[serde(default)]
    pub is_proton: bool,
    /// Whether the game is a non-Steam shortcut or standalone executable.
    #[serde(default)]
    pub is_non_steam: bool,
    /// Extra command-line arguments captured from the running process.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_args: Vec<String>,
}
