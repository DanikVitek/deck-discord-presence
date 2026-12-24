use core::time::Duration;
use std::fs;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use deck_discord_protocol::{
    GameInfo,
    SteamAppId,
};
use hashbrown::HashMap;
use tokio::sync::{
    mpsc,
    watch,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::config::DeckConfig;
use crate::steam::SteamLibraryIndex;

/// Default Wine, Proton, and Steam helper binaries ignored by exact lowercase basename.
const IGNORED_EXES: &[&str] = &[
    "wineserver",
    "wineboot.exe",
    "winecfg.exe",
    "services.exe",
    "winedevice.exe",
    "plugplay.exe",
    "svchost.exe",
    "rpcss.exe",
    "explorer.exe",
    "conhost.exe",
    "tabtip.exe",
    "start.exe",
    "rundll32.exe",
    "regedit.exe",
    "msiexec.exe",
    "steam.exe",
    "steamwebhelper",
    "steamwebhelper.exe",
    "reaper",
    "srt-bwrap",
    "pv-adverb",
    "crashhandler",
    "crashreportclient.exe",
    "deck-discord-pipe-bridge.exe",
    "winediscordipcbridge.exe",
    "iscriptevaluator.exe",
    "dxsetup.exe",
    "unitycrashhandler64.exe",
    "unitycrashhandler32.exe",
    "proton",
    "python",
    "python3",
    "bash",
    "sh",
    "dash",
    "env",
    "bwrap",
];

/// Versioned runtime/redistributable prefixes ignored during `/proc` scanning.
const IGNORED_EXE_PREFIXES: &[&str] = &[
    "steamlinuxruntime",
    "pressure-vessel",
    "dotnetfx",
    "vc_redist.",
    "python3.",
    "ue4prereqsetup",
    "ueprereqsetup",
];

/// A game process detected on the Steam Deck, enriched with Proton metadata if applicable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedProcess {
    pub pid: u32,
    pub game: GameInfo,
    pub compat_data_path: Option<PathBuf>,
    pub proton_dir: Option<PathBuf>,
}

/// Lifecycle events emitted by the background `/proc` scanner over a bounded channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GameEvent {
    Started(DetectedProcess),
    Heartbeat(DetectedProcess),
    Stopped,
}

/// Spawns a background task that refreshes Steam library metadata and runs `/proc`
/// scans on Tokio's blocking pool, publishing transitions over a bounded channel.
#[must_use]
pub fn spawn_game_watcher(
    mut config_rx: watch::Receiver<Arc<DeckConfig>>,
    shutdown: CancellationToken,
) -> (mpsc::Receiver<GameEvent>, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel::<GameEvent>(8);
    let handle = tokio::spawn(async move {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let mut steam_index = match home {
            Some(ref home_dir) => {
                Arc::new(SteamLibraryIndex::load_from_home_async(home_dir.clone()).await)
            }
            None => Arc::new(SteamLibraryIndex::default()),
        };
        let mut last_refresh = tokio::time::Instant::now();
        let mut last_game_key: Option<(u32, String)> = None;

        loop {
            let cfg = Arc::clone(&config_rx.borrow_and_update());
            let poll = Duration::from_millis(cfg.poll_interval_ms.clamp(1000, 5000));

            let woke_for_config = tokio::select! {
                () = shutdown.cancelled() => break,
                changed = config_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    true
                },
                () = tokio::time::sleep(poll) => false,
            };

            let cfg = if woke_for_config {
                Arc::clone(&config_rx.borrow_and_update())
            } else {
                cfg
            };

            if last_refresh.elapsed() > Duration::from_secs(60)
                && let Some(ref home_dir) = home
            {
                steam_index =
                    Arc::new(SteamLibraryIndex::load_from_home_async(home_dir.clone()).await);
                last_refresh = tokio::time::Instant::now();
            }

            let scan_index = Arc::clone(&steam_index);
            let scan_cfg = Arc::clone(&cfg);
            let detected = tokio::task::spawn_blocking(move || {
                scan_running_game(&scan_index, &scan_cfg.ignored_exes)
            })
            .await
            .ok()
            .flatten();

            match detected {
                Some(proc_info) => {
                    let is_new = last_game_key.as_ref().is_none_or(|(pid, exe_path)| {
                        *pid != proc_info.pid || exe_path != &proc_info.game.exe_path
                    });
                    if is_new {
                        last_game_key = Some((proc_info.pid, proc_info.game.exe_path.clone()));
                        tokio::select! {
                            () = shutdown.cancelled() => break,
                            res = tx.send(GameEvent::Started(proc_info)) => {
                                if res.is_err() {
                                    break;
                                }
                            },
                        }
                    } else {
                        let _ = tx.try_send(GameEvent::Heartbeat(proc_info));
                    }
                }
                None => {
                    if last_game_key.take().is_some() {
                        tokio::select! {
                            () = shutdown.cancelled() => break,
                            res = tx.send(GameEvent::Stopped) => {
                                if res.is_err() {
                                    break;
                                }
                            },
                        }
                    }
                }
            }
        }
    });
    (rx, handle)
}

/// Scans `/proc` for active native Steam, Proton, or non-Steam game processes.
#[must_use]
pub fn scan_running_game(
    steam_index: &SteamLibraryIndex,
    extra_ignored: &[String],
) -> Option<DetectedProcess> {
    let entries = fs::read_dir("/proc").ok()?;
    let mut best: Option<DetectedProcess> = None;

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(pid_str) = file_name.to_str() else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };

        let proc_dir = entry.path();
        let Ok(cmdline_bytes) = fs::read(proc_dir.join("cmdline")) else {
            continue;
        };
        let cmdline = parse_proc_cmdline(&cmdline_bytes);
        if cmdline.is_empty() {
            continue;
        }

        let environ_bytes = fs::read(proc_dir.join("environ")).unwrap_or_default();
        let environ = parse_proc_environ(&environ_bytes);
        let exe_link = fs::read_link(proc_dir.join("exe")).ok();

        if let Some(detected) = classify_process(
            pid,
            &cmdline,
            exe_link.as_deref(),
            &environ,
            steam_index,
            extra_ignored,
        ) {
            // Prefer Proton games with an explicit `.exe` and known Steam AppID.
            let should_replace = match &best {
                None => true,
                Some(prev) => process_priority(&detected) > process_priority(prev),
            };
            if should_replace {
                best = Some(detected);
            }
        }
    }

    best
}

fn process_priority(proc_info: &DetectedProcess) -> u8 {
    let mut score = 1_u8;
    if proc_info.game.is_proton {
        score += 2;
    }
    if proc_info.game.app_id.is_some() {
        score += 2;
    }
    if proc_info.game.install_dir.is_some() {
        score += 1;
    }
    score
}

/// Parses NUL-separated `/proc/<pid>/cmdline` bytes into argument strings.
#[must_use]
pub fn parse_proc_cmdline(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|&b| b == 0)
        .filter(|slice| !slice.is_empty())
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect()
}

/// Parses NUL-separated `/proc/<pid>/environ` bytes into a key-value map.
#[must_use]
pub fn parse_proc_environ(bytes: &[u8]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for entry in bytes.split(|&b| b == 0).filter(|slice| !slice.is_empty()) {
        if let Some((k, v)) = entry.split_once(|&b| b == b'=') {
            map.insert(
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            );
        }
    }
    map
}

/// Classifies a single Linux process into a [`DetectedProcess`] if it looks like a game.
#[must_use]
pub fn classify_process(
    pid: u32,
    cmdline: &[String],
    exe_link: Option<&Path>,
    environ: &HashMap<String, String>,
    steam_index: &SteamLibraryIndex,
    extra_ignored: &[String],
) -> Option<DetectedProcess> {
    let compat_data_path = environ
        .get("STEAM_COMPAT_DATA_PATH")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let proton_dir = environ
        .get("STEAM_COMPAT_TOOL_PATHS")
        .and_then(|s| s.split(':').next())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);

    let app_id = parse_steam_app_id(environ);
    let raw_game_id = environ
        .get("SteamGameId")
        .and_then(|s| s.trim().parse::<u64>().ok());
    let is_non_steam_env = raw_game_id.is_some_and(|id| id > u64::from(u32::MAX));

    // Check Proton / Wine `.exe` invocation first.
    if let Some((exe_idx, exe_arg)) = find_windows_exe_arg(cmdline) {
        let exe_name = extract_basename(exe_arg);
        if !is_ignored_exe(&exe_name, extra_ignored)
            && (compat_data_path.is_some()
                || app_id.is_some()
                || is_non_steam_env
                || exe_arg.to_ascii_lowercase().contains("steamapps/common/")
                || exe_arg.to_ascii_lowercase().contains("steamapps\\common\\"))
        {
            let manifest = app_id.and_then(|id| steam_index.by_app_id(id)).or_else(|| {
                extract_install_dir_from_path(exe_arg)
                    .and_then(|dir| steam_index.by_install_dir(&dir))
            });
            let shortcut = steam_index.match_non_steam_shortcut(exe_arg);
            let name = manifest
                .map(|m| m.name.clone())
                .or_else(|| shortcut.map(|s| s.app_name.clone()))
                .unwrap_or_else(|| fallback_title(&exe_name));

            return Some(DetectedProcess {
                pid,
                game: GameInfo {
                    app_id: app_id.or_else(|| manifest.map(|m| m.app_id)),
                    name,
                    install_dir: manifest
                        .map(|m| m.install_dir.clone())
                        .or_else(|| extract_install_dir_from_path(exe_arg)),
                    exe_path: exe_arg.clone(),
                    exe_name,
                    is_proton: true,
                    is_non_steam: is_non_steam_env || (manifest.is_none() && app_id.is_none()),
                    launch_args: cmdline.get(exe_idx + 1..).unwrap_or(&[]).to_vec(),
                },
                compat_data_path,
                proton_dir,
            });
        }
    }

    // Check native Linux Steam game (under `steamapps/common/`) or registered non-Steam shortcut.
    let exe_path_str = exe_link
        .map(|p| p.to_string_lossy().into_owned())
        .or_else(|| cmdline.first().cloned())?;
    let exe_name = extract_basename(&exe_path_str);
    if is_ignored_exe(&exe_name, extra_ignored) {
        return None;
    }

    let in_steamapps = exe_path_str
        .to_ascii_lowercase()
        .contains("/steamapps/common/");
    let shortcut = steam_index.match_non_steam_shortcut(&exe_path_str);

    if !in_steamapps && shortcut.is_none() {
        return None;
    }

    let install_dir = extract_install_dir_from_path(&exe_path_str);
    let manifest = app_id.and_then(|id| steam_index.by_app_id(id)).or_else(|| {
        install_dir
            .as_deref()
            .and_then(|d| steam_index.by_install_dir(d))
    });

    let name = manifest
        .map(|m| m.name.clone())
        .or_else(|| shortcut.map(|s| s.app_name.clone()))
        .unwrap_or_else(|| fallback_title(&exe_name));

    Some(DetectedProcess {
        pid,
        game: GameInfo {
            app_id: app_id.or_else(|| manifest.map(|m| m.app_id)),
            name,
            install_dir: manifest.map(|m| m.install_dir.clone()).or(install_dir),
            exe_path: exe_path_str,
            exe_name,
            is_proton: false,
            is_non_steam: is_non_steam_env || (manifest.is_none() && shortcut.is_some()),
            launch_args: cmdline.get(1..).unwrap_or(&[]).to_vec(),
        },
        compat_data_path,
        proton_dir,
    })
}

fn parse_steam_app_id(environ: &HashMap<String, String>) -> Option<SteamAppId> {
    environ
        .get("SteamAppId")
        .or_else(|| environ.get("STEAM_COMPAT_APP_ID"))
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&id| id > 0)
        .map(SteamAppId)
}

fn find_windows_exe_arg(cmdline: &[String]) -> Option<(usize, &String)> {
    // Skip wrapper args that merely specify paths to `.exe` installers or Proton tools.
    for (idx, arg) in cmdline.iter().enumerate() {
        if Path::new(arg)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
        {
            return Some((idx, arg));
        }
    }
    None
}

fn is_ignored_exe(exe_name: &str, extra_ignored: &[String]) -> bool {
    let lower = exe_name.to_ascii_lowercase();
    if lower.is_empty() {
        return true;
    }
    if IGNORED_EXES.contains(&lower.as_str()) {
        return true;
    }
    if IGNORED_EXE_PREFIXES
        .iter()
        .any(|prefix| lower.starts_with(prefix))
    {
        return true;
    }
    extra_ignored
        .iter()
        .any(|ignored| lower.eq_ignore_ascii_case(ignored))
}

fn extract_basename(path: &str) -> String {
    path.replace('\\', "/")
        .rsplit('/')
        .next()
        .unwrap_or(path)
        .trim_matches('"')
        .to_owned()
}

fn extract_install_dir_from_path(path: &str) -> Option<String> {
    let norm = path.replace('\\', "/");
    let lower = norm.to_ascii_lowercase();
    let marker = "/steamapps/common/";
    let idx = lower.find(marker)?;
    let rest = &norm[idx + marker.len()..];
    let dir = rest.split('/').next()?;
    if dir.is_empty() {
        None
    } else {
        Some(dir.to_owned())
    }
}

fn fallback_title(exe_name: &str) -> String {
    exe_name
        .strip_suffix(".exe")
        .or_else(|| exe_name.strip_suffix(".EXE"))
        .unwrap_or(exe_name)
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::steam::parse_app_manifest_acf;

    #[test]
    fn classifies_proton_game_and_ignores_wine_helpers() {
        let mut steam_index = SteamLibraryIndex::default();
        let manifest = parse_app_manifest_acf(
            "\"AppState\" { \"appid\" \"1245620\" \"name\" \"ELDEN RING\" \"installdir\" \"ELDEN RING\" }",
        )
        .expect("parse elden ring manifest");
        steam_index.insert_manifest(manifest);

        let mut env = HashMap::new();
        env.insert("SteamAppId".to_owned(), "1245620".to_owned());
        env.insert(
            "STEAM_COMPAT_DATA_PATH".to_owned(),
            "/home/deck/.local/share/Steam/steamapps/compatdata/1245620".to_owned(),
        );

        let helper_cmd = vec!["C:\\windows\\system32\\winedevice.exe".to_owned()];
        assert!(classify_process(100, &helper_cmd, None, &env, &steam_index, &[]).is_none());

        let bridge_cmd = vec!["Z:\\home\\deck\\bin\\deck-discord-pipe-bridge.exe".to_owned()];
        assert!(classify_process(101, &bridge_cmd, None, &env, &steam_index, &[]).is_none());

        let game_cmd = vec![
            "wine64-preloader".to_owned(),
            "Z:\\home\\deck\\.local\\share\\Steam\\steamapps\\common\\ELDEN RING\\Game\\eldenring.exe".to_owned(),
            "-fullscreen".to_owned(),
        ];
        let detected = classify_process(200, &game_cmd, None, &env, &steam_index, &[])
            .expect("detect elden ring");
        assert_eq!(detected.pid, 200);
        assert!(detected.game.is_proton);
        assert_eq!(detected.game.app_id, Some(SteamAppId(1_245_620)));
        assert_eq!(detected.game.name, "ELDEN RING");
        assert_eq!(detected.game.exe_name, "eldenring.exe");
        assert_eq!(detected.game.install_dir.as_deref(), Some("ELDEN RING"));
        assert_eq!(detected.game.launch_args, vec!["-fullscreen".to_owned()]);
    }

    #[test]
    fn ignores_exact_helpers_without_matching_game_prefixes() {
        let steam_index = SteamLibraryIndex::default();
        let env = HashMap::new();

        let sh_exe = Path::new("/home/deck/.local/share/Steam/steamapps/common/Tool/sh");
        assert!(
            classify_process(
                10,
                &[sh_exe.to_string_lossy().into_owned()],
                Some(sh_exe),
                &env,
                &steam_index,
                &[]
            )
            .is_none()
        );
        let env_exe = Path::new("/home/deck/.local/share/Steam/steamapps/common/Tool/env");
        assert!(
            classify_process(
                11,
                &[env_exe.to_string_lossy().into_owned()],
                Some(env_exe),
                &env,
                &steam_index,
                &[]
            )
            .is_none()
        );

        let shovel =
            Path::new("/home/deck/.local/share/Steam/steamapps/common/Shovel Knight/shovelknight");
        let detected_shovel = classify_process(
            12,
            &[shovel.to_string_lossy().into_owned()],
            Some(shovel),
            &env,
            &steam_index,
            &[],
        )
        .expect("detect shovelknight");
        assert_eq!(detected_shovel.game.exe_name, "shovelknight");

        let shadow = vec![
            "Z:\\steamapps\\common\\Shadow of the Tomb Raider\\shadowofthetombraider.exe"
                .to_owned(),
        ];
        let detected_shadow = classify_process(13, &shadow, None, &env, &steam_index, &[])
            .expect("detect shadowofthetombraider.exe");
        assert_eq!(detected_shadow.game.exe_name, "shadowofthetombraider.exe");
    }

    #[test]
    fn classifies_native_linux_steam_game() {
        let steam_index = SteamLibraryIndex::default();
        let mut env = HashMap::new();
        env.insert("SteamAppId".to_owned(), "620".to_owned());

        let exe =
            Path::new("/home/deck/.local/share/Steam/steamapps/common/Portal 2/portal2_linux");
        let cmd = vec![exe.to_string_lossy().into_owned()];
        let detected = classify_process(300, &cmd, Some(exe), &env, &steam_index, &[])
            .expect("detect native game");
        assert!(!detected.game.is_proton);
        assert_eq!(detected.game.exe_name, "portal2_linux");
        assert_eq!(detected.game.install_dir.as_deref(), Some("Portal 2"));
    }
}
