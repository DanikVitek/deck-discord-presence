use std::fmt;

use serde::{
    Deserialize,
    Serialize,
};

/// Steam application identifier (e.g., `1245620` for Elden Ring).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SteamAppId(pub u32);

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

impl fmt::Display for DiscordAppId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifier distinguishing concurrent multiplexed `discord-ipc-0` connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChannelId(pub u32);

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Operating system reported by the PC daemon or matched against Discord's DB.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OsKind {
    Linux,
    Windows,
    MacOs,
    Other,
}

impl OsKind {
    /// Returns the OS identifier for the currently compiled target.
    #[must_use]
    pub const fn current() -> Self {
        if cfg!(target_os = "linux") {
            Self::Linux
        } else if cfg!(target_os = "windows") {
            Self::Windows
        } else if cfg!(target_os = "macos") {
            Self::MacOs
        } else {
            Self::Other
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

/// Metadata describing a game currently running on the Steam Deck.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GameInfo {
    /// Steam `AppID` when detected from Steam env vars or manifests.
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
