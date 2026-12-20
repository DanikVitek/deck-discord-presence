use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{
    Path,
    PathBuf,
};
use std::process::{
    Child,
    Command,
    Stdio,
};

use anyhow::Result;
use tracing::{
    info,
    warn,
};

use crate::proc_watcher::DetectedProcess;

/// Manages launching `deck-discord-pipe-bridge.exe` into running Proton prefixes
/// and maintaining the optional per-game Steam launch wrapper script.
#[derive(Debug)]
pub struct ProtonBridgeManager {
    bridge_exe: Option<PathBuf>,
    helper_script_path: PathBuf,
    active_pid: Option<u32>,
    active_child: Option<Child>,
}

impl ProtonBridgeManager {
    /// Creates a bridge manager looking for `bin/deck-discord-pipe-bridge.exe`.
    #[must_use]
    pub fn new(plugin_dir: Option<&Path>, data_dir: &Path, bridge_port: u16) -> Self {
        let bridge_exe = locate_bridge_exe(plugin_dir);
        let helper_script_path = data_dir.join("proton-bridge.sh");
        if let Some(ref exe) = bridge_exe
            && let Err(err) = write_helper_script(&helper_script_path, exe, bridge_port)
        {
            warn!(error = %err, "failed to write optional proton-bridge.sh helper script");
        }
        Self {
            bridge_exe,
            helper_script_path,
            active_pid: None,
            active_child: None,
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
        let formatted = if path_str.contains(|c: char| c.is_whitespace() || c == '\'') {
            shell_single_quote(&path_str)
        } else {
            path_str.into_owned()
        };
        format!("{formatted} %command%")
    }

    /// Updates the helper script port if user changed `ipc_bridge_port`.
    pub fn update_port(&self, bridge_port: u16) {
        if let Some(exe) = self.bridge_exe.as_deref() {
            let _ = write_helper_script(&self.helper_script_path, exe, bridge_port);
        }
    }

    /// Ensures a pipe-bridge process is spawned inside the active Proton game's prefix.
    pub fn ensure_for_game(&mut self, detected: &DetectedProcess, bridge_port: u16) {
        if self.bridge_exe.is_none() {
            return;
        }
        if !detected.game.is_proton {
            self.stop();
            return;
        }
        if self.active_pid == Some(detected.pid) {
            if let Some(child) = self.active_child.as_mut()
                && !matches!(child.try_wait(), Ok(None))
            {
                let _ = child.wait();
                self.active_child = None;
            }
            return;
        }

        self.stop();

        let Some(bridge_exe) = self.bridge_exe.as_deref() else {
            return;
        };
        let spawned = try_spawn_in_container(detected, bridge_exe, bridge_port)
            .or_else(|_| try_spawn_runinprefix(detected, bridge_exe, bridge_port));

        match spawned {
            Ok(child) => {
                info!(
                    game = %detected.game.name,
                    game_pid = detected.pid,
                    bridge_pid = child.id(),
                    "launched Proton Discord pipe bridge"
                );
                self.active_pid = Some(detected.pid);
                self.active_child = Some(child);
            }
            Err(err) => {
                warn!(
                    game = %detected.game.name,
                    error = %err,
                    "could not auto-inject Proton pipe bridge; use the optional launch option if this game uses Discord SDK"
                );
                self.active_pid = Some(detected.pid);
            }
        }
    }

    /// Stops any active pipe-bridge subprocess.
    pub fn stop(&mut self) {
        self.active_pid = None;
        if let Some(mut child) = self.active_child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ProtonBridgeManager {
    fn drop(&mut self) {
        self.stop();
    }
}

fn locate_bridge_exe(plugin_dir: Option<&Path>) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dir) = plugin_dir {
        candidates.push(dir.join("bin").join("deck-discord-pipe-bridge.exe"));
        candidates.push(dir.join("deck-discord-pipe-bridge.exe"));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join("deck-discord-pipe-bridge.exe"));
    }
    candidates.into_iter().find(|p| p.is_file())
}

fn try_spawn_in_container(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> Result<Child> {
    let app_id = detected
        .game
        .app_id
        .ok_or_else(|| anyhow::anyhow!("missing SteamAppId"))?;
    let home = std::env::var_os("HOME").map(PathBuf::from);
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
            if candidate.is_file() {
                launcher = Some(candidate);
                break;
            }
        }
    }
    let client_bin = launcher.ok_or_else(|| anyhow::anyhow!("launch client not found"))?;
    let mut cmd = Command::new(client_bin);
    cmd.arg(format!("--bus-name=com.steampowered.App{app_id}"))
        .arg("--")
        .arg("env")
        .arg(format!("DECK_DISCORD_BRIDGE_PORT={bridge_port}"))
        .arg("wine")
        .arg(bridge_exe)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    Ok(cmd.spawn()?)
}

fn try_spawn_runinprefix(
    detected: &DetectedProcess,
    bridge_exe: &Path,
    bridge_port: u16,
) -> Result<Child> {
    let compat_data = detected
        .compat_data_path
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing STEAM_COMPAT_DATA_PATH"))?;
    let proton_dir = detected
        .proton_dir
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing STEAM_COMPAT_TOOL_PATHS"))?;
    let proton_bin = proton_dir.join("proton");
    if !proton_bin.is_file() {
        anyhow::bail!("proton script not found at {}", proton_bin.display());
    }

    let mut cmd = Command::new(proton_bin);
    cmd.arg("runinprefix")
        .arg(bridge_exe)
        .env("STEAM_COMPAT_DATA_PATH", compat_data)
        .env(
            "STEAM_COMPAT_CLIENT_INSTALL_PATH",
            std::env::var_os("HOME").map_or_else(
                || PathBuf::from("/home/deck/.local/share/Steam"),
                |h| PathBuf::from(h).join(".local/share/Steam"),
            ),
        )
        .env("DECK_DISCORD_BRIDGE_PORT", bridge_port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    Ok(cmd.spawn()?)
}

fn shell_single_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "'\\''"))
}

fn write_helper_script(script_path: &Path, bridge_exe: &Path, bridge_port: u16) -> Result<()> {
    if let Some(parent) = script_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let quoted_exe = shell_single_quote(&bridge_exe.to_string_lossy());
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
    fs::write(script_path, content)?;
    fs::set_permissions(script_path, fs::Permissions::from_mode(0o755))?;
    Ok(())
}
