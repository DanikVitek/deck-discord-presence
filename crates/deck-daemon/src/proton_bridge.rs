use core::time::Duration;
use core::{
    fmt,
    mem,
};
use std::env;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::path::{
    Path,
    PathBuf,
};
use std::process::Stdio;

use anyhow::{
    Result,
    anyhow,
    bail,
};
use deck_discord_protocol::fs::is_file_async;
use tokio::process::{
    Child,
    Command,
};
use tokio::{
    fs,
    time,
};
use tracing::{
    debug,
    info,
    warn,
};

use crate::err_chain;
use crate::proc_watcher::DetectedProcess;

const CONTAINER_FAST_EXIT_WINDOW: Duration = Duration::from_millis(100);

#[derive(Debug, Default)]
enum BridgeState {
    #[default]
    Idle,
    ContainerRunning {
        game_pid: u32,
        child: Child,
    },
    PrefixRunning {
        game_pid: u32,
        child: Child,
    },
    Failed {
        game_pid: u32,
    },
}

/// Manages launching `deck-discord-pipe-bridge.exe` into running Proton prefixes
/// and maintaining the optional per-game Steam launch wrapper script.
#[derive(Debug)]
pub struct ProtonBridgeManager {
    bridge_exe: Option<PathBuf>,
    helper_script_path: PathBuf,
    state: BridgeState,
}

impl ProtonBridgeManager {
    /// Creates a bridge manager looking for `bin/deck-discord-pipe-bridge.exe`.
    #[must_use]
    pub async fn new(plugin_dir: Option<&Path>, data_dir: &Path, bridge_port: u16) -> Self {
        let bridge_exe = locate_bridge_exe(plugin_dir).await;
        let helper_script_path = data_dir.join("proton-bridge.sh");
        if let Some(ref exe) = bridge_exe
            && let Err(err) = write_helper_script(&helper_script_path, exe, bridge_port).await
        {
            warn!(error = %err_chain(&err), "failed to write optional proton-bridge.sh helper script");
        }
        Self {
            bridge_exe,
            helper_script_path,
            state: BridgeState::Idle,
        }
    }

    /// Returns whether `deck-discord-pipe-bridge.exe` was found.
    #[must_use]
    pub const fn is_available(&self) -> bool {
        self.bridge_exe.is_some()
    }

    /// Returns the suggested Steam launch option string for games that require
    /// the named pipe immediately on startup.
    #[must_use]
    pub fn launch_option_command(&self) -> String {
        let path_str = self.helper_script_path.to_string_lossy();
        if path_str.contains(|c: char| c.is_whitespace() || c == '\'') {
            format!("{} %command%", shell_single_quote(&path_str))
        } else {
            format!("{path_str} %command%")
        }
    }

    /// Updates the helper script port if user changed `ipc_bridge_port`.
    pub async fn update_port(&self, bridge_port: u16) {
        if let Some(exe) = self.bridge_exe.as_deref()
            && let Err(err) = write_helper_script(&self.helper_script_path, exe, bridge_port).await
        {
            warn!(error = %err_chain(&err), "failed to update proton-bridge.sh port");
        }
    }

    /// Ensures a pipe-bridge process is spawned inside the active Proton game's prefix.
    pub async fn ensure_for_game(&mut self, detected: &DetectedProcess, bridge_port: u16) {
        if self.bridge_exe.is_none() {
            return;
        }
        if !detected.game.is_proton {
            self.stop().await;
            return;
        }

        let fallback_from_container = match self.state {
            BridgeState::ContainerRunning {
                game_pid,
                ref mut child,
            } if game_pid == detected.pid => {
                if matches!(child.try_wait(), Ok(None)) {
                    return;
                }
                debug!(
                    game = %detected.game.name,
                    game_pid = detected.pid,
                    "Proton container bridge exited; falling back to runinprefix"
                );
                let _ = child.wait().await;
                true
            }
            BridgeState::PrefixRunning {
                game_pid,
                ref mut child,
            } if game_pid == detected.pid => {
                if matches!(child.try_wait(), Ok(None)) {
                    return;
                }
                let _ = child.wait().await;
                self.state = BridgeState::Failed { game_pid };
                return;
            }
            BridgeState::Failed { game_pid } if game_pid == detected.pid => return,
            _ => false,
        };

        if !fallback_from_container {
            self.stop().await;
        }
        let Some(bridge_exe) = self.bridge_exe.as_deref() else {
            return;
        };
        self.state = if fallback_from_container {
            spawn_runinprefix_state(detected, bridge_exe, bridge_port).await
        } else {
            spawn_for_game(detected, bridge_exe, bridge_port).await
        };
    }

    /// Stops any active pipe-bridge subprocess.
    pub async fn stop(&mut self) {
        match mem::take(&mut self.state) {
            BridgeState::ContainerRunning { mut child, .. }
            | BridgeState::PrefixRunning { mut child, .. } => {
                let _ = child.kill().await;
            }
            BridgeState::Idle | BridgeState::Failed { .. } => {}
        }
    }
}

async fn spawn_for_game(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> BridgeState {
    if let Ok(mut child) = try_spawn_in_container(detected, bridge_exe, bridge_port).await {
        match time::timeout(CONTAINER_FAST_EXIT_WINDOW, child.wait()).await {
            Err(_) => {
                info!(
                    game = %detected.game.name,
                    game_pid = detected.pid,
                    bridge_pid = child.id().unwrap_or(0),
                    "launched Proton Discord pipe bridge in container"
                );
                return BridgeState::ContainerRunning {
                    game_pid: detected.pid,
                    child,
                };
            }
            Ok(Ok(status)) => {
                debug!(
                    game = %detected.game.name,
                    %status,
                    "steam-runtime-launch-client exited immediately; falling back to runinprefix"
                );
            }
            Ok(Err(err)) => {
                debug!(
                    game = %detected.game.name,
                    error = %err,
                    "failed waiting on container bridge; falling back to runinprefix"
                );
            }
        }
    }

    spawn_runinprefix_state(detected, bridge_exe, bridge_port).await
}

async fn spawn_runinprefix_state(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> BridgeState {
    match try_spawn_runinprefix(detected, bridge_exe, bridge_port).await {
        Ok(child) => {
            info!(
                game = %detected.game.name,
                game_pid = detected.pid,
                bridge_pid = child.id().unwrap_or(0),
                "launched Proton Discord pipe bridge via runinprefix"
            );
            BridgeState::PrefixRunning {
                game_pid: detected.pid,
                child,
            }
        }
        Err(err) => {
            warn!(
                game = %detected.game.name,
                error = %err_chain(&err),
                "could not auto-inject Proton pipe bridge; use the optional launch option if this game uses Discord SDK"
            );
            BridgeState::Failed {
                game_pid: detected.pid,
            }
        }
    }
}

async fn locate_bridge_exe(plugin_dir: Option<&Path>) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dir) = plugin_dir {
        candidates.push(dir.join("bin").join("deck-discord-pipe-bridge.exe"));
        candidates.push(dir.join("deck-discord-pipe-bridge.exe"));
    }
    if let Ok(exe) = env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join("deck-discord-pipe-bridge.exe"));
    }
    for candidate in candidates {
        if is_file_async(&candidate).await {
            return Some(candidate);
        }
    }
    None
}

async fn try_spawn_in_container(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> Result<Child> {
    let app_id = detected
        .game
        .app_id
        .ok_or_else(|| anyhow!("missing SteamAppId"))?;
    let home = env::var_os("HOME").map(PathBuf::from);
    let mut launcher = None;
    if let Some(home_dir) = home {
        for runtime in [
            "SteamLinuxRuntime_sniper",
            "SteamLinuxRuntime_soldier",
            "SteamLinuxRuntime_4",
        ] {
            let candidate = home_dir
                .join(".local/share/Steam/steamapps/common")
                .join(runtime)
                .join("pressure-vessel/bin/steam-runtime-launch-client");
            if is_file_async(&candidate).await {
                launcher = Some(candidate);
                break;
            }
        }
    }
    let client_bin = launcher.ok_or_else(|| anyhow!("launch client not found"))?;
    let mut cmd = Command::new(client_bin);
    cmd.arg(format!("--bus-name=com.steampowered.App{app_id}"))
        .arg("--")
        .arg("env")
        .arg(format!("DECK_DISCORD_BRIDGE_PORT={bridge_port}"))
        .arg("wine")
        .arg(bridge_exe)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    Ok(cmd.spawn()?)
}

async fn try_spawn_runinprefix(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> Result<Child> {
    let compat_data = detected
        .compat_data_path
        .as_ref()
        .ok_or_else(|| anyhow!("missing STEAM_COMPAT_DATA_PATH"))?;
    let proton_dir = detected
        .proton_dir
        .as_ref()
        .ok_or_else(|| anyhow!("missing STEAM_COMPAT_TOOL_PATHS"))?;
    let proton_bin = proton_dir.join("proton");
    if !is_file_async(&proton_bin).await {
        bail!("proton script not found at {}", proton_bin.display());
    }

    let mut cmd = Command::new(proton_bin);
    cmd.arg("runinprefix")
        .arg(bridge_exe)
        .env("STEAM_COMPAT_DATA_PATH", compat_data)
        .env(
            "STEAM_COMPAT_CLIENT_INSTALL_PATH",
            env::var_os("HOME").map_or_else(
                || PathBuf::from("/home/deck/.local/share/Steam"),
                |h| PathBuf::from(h).join(".local/share/Steam"),
            ),
        )
        .env("DECK_DISCORD_BRIDGE_PORT", bridge_port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    Ok(cmd.spawn()?)
}

fn shell_single_quote(raw: &str) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| {
        f.write_str("'")?;
        let mut rest = raw;
        while let Some(idx) = rest.find('\'') {
            f.write_str(&rest[..idx])?;
            f.write_str("'\\''")?;
            rest = &rest[idx + 1..];
        }
        f.write_str(rest)?;
        f.write_str("'")
    })
}

async fn write_helper_script(
    script_path: &Path,
    bridge_exe: &Path,
    bridge_port: u16,
) -> Result<()> {
    if let Some(parent) = script_path.parent() {
        fs::create_dir_all(parent).await?;
    }
    let exe_lossy = bridge_exe.to_string_lossy();
    let quoted_exe = shell_single_quote(&exe_lossy);
    let content = format!(
        "#!/usr/bin/env bash\n\
         set -u\n\
         export DECK_DISCORD_BRIDGE_PORT=\"${{DECK_DISCORD_BRIDGE_PORT:-{bridge_port}}}\"\n\
         BRIDGE_EXE={quoted_exe}\n\
         if [[ -n \"${{STEAM_COMPAT_DATA_PATH:-}}\" && -n \"${{STEAM_COMPAT_TOOL_PATHS:-}}\" && -f \"$BRIDGE_EXE\" ]]; then\n\
             PROTON_DIR=\"${{STEAM_COMPAT_TOOL_PATHS%%:*}}\"\n\
             if [[ -x \"$PROTON_DIR/proton\" ]]; then\n\
                 \"$PROTON_DIR/proton\" runinprefix \"$BRIDGE_EXE\" >/dev/null 2>&1 &\n\
                 BRIDGE_PID=$!\n\
                 trap 'kill \"$BRIDGE_PID\" 2>/dev/null || true' EXIT\n\
             fi\n\
         fi\n\
         exec \"$@\"\n"
    );
    fs::write(script_path, content).await?;
    fs::set_permissions(script_path, Permissions::from_mode(0o755)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_shell_paths_lazily() {
        assert_eq!(
            shell_single_quote("/tmp/bridge.exe").to_string(),
            "'/tmp/bridge.exe'"
        );
        assert_eq!(
            shell_single_quote("/home/deck/My Games/it's here.exe").to_string(),
            r"'/home/deck/My Games/it'\''s here.exe'"
        );
    }
}
