use core::cmp::Reverse;
use core::time::Duration;
use std::env;
use std::fs::{
    self,
    File,
};
use std::io::Read;
use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use deck_discord_protocol::{
    GameInfo,
    SteamAppId,
};
use tokio::sync::{
    mpsc,
    watch,
};
use tokio::task::{
    self,
    JoinHandle,
};
use tokio::time::{
    self,
    Instant,
};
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

/// Basename substrings marking likely game launchers, crash handlers, or anti-cheat helpers.
const DEMOTED_EXE_SUBSTRINGS: &[&str] = &[
    "launcher",
    "crash",
    "updater",
    "redist",
    "setup",
    "bootstrapper",
    "eac_",
    "battleye",
];

/// Subset of `/proc/<pid>/environ` fields needed for game classification without map allocations.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ProcessEnv {
    pub steam_app_id: Option<SteamAppId>,
    pub steam_compat_app_id: Option<SteamAppId>,
    pub is_non_steam_env: bool,
    pub compat_data_path: Option<PathBuf>,
    pub proton_dir: Option<PathBuf>,
}

impl ProcessEnv {
    /// Extracts the five Steam/Proton environment fields from raw NUL-separated bytes.
    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let mut env = Self::default();
        for entry in bytes.split(|&b| b == 0).filter(|slice| !slice.is_empty()) {
            let Some((key, val)) = entry.split_once(|&b| b == b'=') else {
                continue;
            };
            match key {
                b"SteamAppId" => {
                    env.steam_app_id = parse_app_id_bytes(val);
                }
                b"STEAM_COMPAT_APP_ID" => {
                    env.steam_compat_app_id = parse_app_id_bytes(val);
                }
                b"SteamGameId" => {
                    env.is_non_steam_env = core::str::from_utf8(val)
                        .ok()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .is_some_and(|id| id > u64::from(u32::MAX));
                }
                b"STEAM_COMPAT_DATA_PATH" if !val.is_empty() => {
                    env.compat_data_path =
                        Some(PathBuf::from(String::from_utf8_lossy(val).into_owned()));
                }
                b"STEAM_COMPAT_TOOL_PATHS" if !val.is_empty() => {
                    let first = val.split_once(|&b| b == b':').map_or(val, |(head, _)| head);
                    if !first.is_empty() {
                        env.proton_dir =
                            Some(PathBuf::from(String::from_utf8_lossy(first).into_owned()));
                    }
                }
                _ => {}
            }
        }
        env
    }

    const fn app_id(&self) -> Option<SteamAppId> {
        match self.steam_app_id {
            Some(id) => Some(id),
            None => self.steam_compat_app_id,
        }
    }
}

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
        let home = env::var_os("HOME").map(PathBuf::from);
        let mut steam_index = match home {
            Some(ref home_dir) => {
                Arc::new(SteamLibraryIndex::load_from_home_async(home_dir.clone()).await)
            }
            None => Arc::new(SteamLibraryIndex::default()),
        };
        let mut last_refresh = Instant::now();
        let mut last_game_key: Option<(u32, Arc<str>)> = None;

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
                () = time::sleep(poll) => false,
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
                last_refresh = Instant::now();
            }

            let scan_index = Arc::clone(&steam_index);
            let scan_cfg = Arc::clone(&cfg);
            let current_hint = last_game_key
                .as_ref()
                .map(|(pid, exe_path)| (*pid, Arc::clone(exe_path)));
            let detected = task::spawn_blocking(move || {
                scan_running_game_with_hint(
                    &scan_index,
                    &scan_cfg.ignored_exes,
                    current_hint.as_ref(),
                )
            })
            .await
            .ok()
            .flatten();

            if !emit_detected_event(detected, &mut last_game_key, &tx, &shutdown).await {
                break;
            }
        }
    });
    (rx, handle)
}

async fn emit_detected_event(
    detected: Option<DetectedProcess>,
    last_game_key: &mut Option<(u32, Arc<str>)>,
    tx: &mpsc::Sender<GameEvent>,
    shutdown: &CancellationToken,
) -> bool {
    match detected {
        Some(proc_info) => {
            let is_new = last_game_key.as_ref().is_none_or(|(pid, exe_path)| {
                *pid != proc_info.pid || exe_path.as_ref() != proc_info.game.exe_path.as_str()
            });
            if is_new {
                *last_game_key = Some((
                    proc_info.pid,
                    Arc::<str>::from(proc_info.game.exe_path.as_str()),
                ));
                tokio::select! {
                    () = shutdown.cancelled() => false,
                    res = tx.send(GameEvent::Started(proc_info)) => res.is_ok(),
                }
            } else {
                let _ = tx.try_send(GameEvent::Heartbeat(proc_info));
                true
            }
        }
        None => {
            if last_game_key.take().is_some() {
                tokio::select! {
                    () = shutdown.cancelled() => false,
                    res = tx.send(GameEvent::Stopped) => res.is_ok(),
                }
            } else {
                true
            }
        }
    }
}

/// Scans `/proc` for active native Steam, Proton, or non-Steam game processes.
#[must_use]
pub fn scan_running_game(
    steam_index: &SteamLibraryIndex,
    extra_ignored: &[String],
) -> Option<DetectedProcess> {
    scan_running_game_with_hint(steam_index, extra_ignored, None)
}

fn scan_running_game_with_hint(
    steam_index: &SteamLibraryIndex,
    extra_ignored: &[String],
    current_hint: Option<&(u32, Arc<str>)>,
) -> Option<DetectedProcess> {
    let entries = fs::read_dir("/proc").ok()?;
    let mut best: Option<DetectedProcess> = None;
    let mut proc_path = PathBuf::with_capacity(32);
    let mut cmdline_buf = Vec::with_capacity(512);
    let mut environ_buf = Vec::with_capacity(2048);
    let mut cmdline_args = Vec::with_capacity(16);

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(pid_str) = file_name.to_str() else {
            continue;
        };
        let Ok(pid) = pid_str.parse::<u32>() else {
            continue;
        };

        proc_path.clear();
        proc_path.push("/proc");
        proc_path.push(pid_str);

        proc_path.push("cmdline");
        let has_cmdline = read_file_into(&proc_path, &mut cmdline_buf);
        proc_path.pop();
        if !has_cmdline {
            continue;
        }
        let arg_count = fill_proc_cmdline(&cmdline_buf, &mut cmdline_args);
        if arg_count == 0 {
            continue;
        }
        let cmdline = &cmdline_args[..arg_count];

        let has_win_exe = find_windows_exe_arg(cmdline, extra_ignored).is_some();
        let exe_link = if has_win_exe {
            None
        } else {
            proc_path.push("exe");
            let link = fs::read_link(&proc_path).ok();
            proc_path.pop();
            link
        };
        let maybe_native_candidate = if has_win_exe {
            false
        } else {
            let link_lossy = exe_link.as_deref().map(Path::to_string_lossy);
            let candidate = link_lossy
                .as_deref()
                .or_else(|| cmdline.first().map(String::as_str));
            candidate.is_some_and(|exe| {
                let exe_name = extract_basename(exe);
                !is_ignored_exe(exe_name, extra_ignored)
                    && (is_in_steamapps_common(exe)
                        || steam_index.match_non_steam_shortcut(exe).is_some())
            })
        };
        if !has_win_exe && !maybe_native_candidate {
            continue;
        }

        proc_path.push("environ");
        let env = if read_file_into(&proc_path, &mut environ_buf) {
            ProcessEnv::from_bytes(&environ_buf)
        } else {
            ProcessEnv::default()
        };
        proc_path.pop();

        let exe_link = if has_win_exe {
            proc_path.push("exe");
            let link = fs::read_link(&proc_path).ok();
            proc_path.pop();
            link
        } else {
            exe_link
        };

        if let Some(detected) = classify_process(
            pid,
            cmdline,
            exe_link.as_deref(),
            &env,
            steam_index,
            extra_ignored,
        ) {
            let should_replace = match &best {
                None => true,
                Some(prev) => {
                    candidate_rank(&detected, current_hint) > candidate_rank(prev, current_hint)
                }
            };
            if should_replace {
                best = Some(detected);
            }
        }
    }

    best
}

fn read_file_into(path: &Path, buf: &mut Vec<u8>) -> bool {
    buf.clear();
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    file.read_to_end(buf).is_ok()
}

fn candidate_rank(
    proc_info: &DetectedProcess,
    current_hint: Option<&(u32, Arc<str>)>,
) -> (u8, bool, Reverse<u32>) {
    let is_current = current_hint.is_some_and(|(pid, exe_path)| {
        *pid == proc_info.pid && exe_path.as_ref() == proc_info.game.exe_path.as_str()
    });
    (
        process_priority(proc_info),
        is_current,
        Reverse(proc_info.pid),
    )
}

fn process_priority(proc_info: &DetectedProcess) -> u8 {
    let mut score = 1_u8;
    if proc_info.game.is_proton {
        score += 4;
    }
    if proc_info.game.app_id.is_some() {
        score += 4;
    }
    if proc_info.game.install_dir.is_some() {
        score += 2;
    }
    if is_in_steamapps_common(&proc_info.game.exe_path) {
        score += 2;
    }
    let base_bytes = proc_info.game.exe_name.as_bytes();
    if DEMOTED_EXE_SUBSTRINGS
        .iter()
        .any(|needle| find_ascii_ci(base_bytes, needle.as_bytes()).is_some())
    {
        score = score.saturating_sub(5);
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

fn fill_proc_cmdline(bytes: &[u8], out: &mut Vec<String>) -> usize {
    let mut count = 0_usize;
    for slice in bytes.split(|&b| b == 0).filter(|slice| !slice.is_empty()) {
        let lossy = String::from_utf8_lossy(slice);
        if let Some(slot) = out.get_mut(count) {
            slot.clear();
            slot.push_str(&lossy);
        } else {
            out.push(lossy.into_owned());
        }
        count += 1;
    }
    count
}

/// Classifies a single Linux process into a [`DetectedProcess`] if it looks like a game.
#[must_use]
pub fn classify_process(
    pid: u32,
    cmdline: &[String],
    exe_link: Option<&Path>,
    env: &ProcessEnv,
    steam_index: &SteamLibraryIndex,
    extra_ignored: &[String],
) -> Option<DetectedProcess> {
    let app_id = env.app_id();

    // Check Proton / Wine `.exe` invocation first.
    if let Some((exe_idx, exe_arg)) = find_windows_exe_arg(cmdline, extra_ignored) {
        let exe_name = extract_basename(exe_arg);
        if env.compat_data_path.is_some()
            || app_id.is_some()
            || env.is_non_steam_env
            || is_in_steamapps_common(exe_arg)
        {
            let install_dir = extract_install_dir_from_path(exe_arg);
            let manifest = app_id
                .and_then(|id| steam_index.by_app_id(id))
                .or_else(|| install_dir.and_then(|dir| steam_index.by_install_dir(dir)));
            let shortcut = steam_index.match_non_steam_shortcut(exe_arg);
            let name = manifest
                .map(|m| m.name.clone())
                .or_else(|| shortcut.map(|s| s.app_name.clone()))
                .unwrap_or_else(|| fallback_title(exe_name));

            return Some(DetectedProcess {
                pid,
                game: GameInfo {
                    app_id: app_id.or_else(|| manifest.map(|m| m.app_id)),
                    name,
                    install_dir: manifest
                        .map(|m| m.install_dir.clone())
                        .or_else(|| install_dir.map(str::to_owned)),
                    exe_path: exe_arg.to_owned(),
                    exe_name: exe_name.to_owned(),
                    is_proton: true,
                    is_non_steam: env.is_non_steam_env || (manifest.is_none() && app_id.is_none()),
                    launch_args: cmdline.get(exe_idx + 1..).unwrap_or(&[]).to_vec(),
                },
                compat_data_path: env.compat_data_path.clone(),
                proton_dir: env.proton_dir.clone(),
            });
        }
    }

    // Check native Linux Steam game (under `steamapps/common/`) or registered non-Steam shortcut.
    let exe_path_str = exe_link
        .map(|p| p.to_string_lossy().into_owned())
        .or_else(|| cmdline.first().cloned())?;
    let exe_name = extract_basename(&exe_path_str);
    if is_ignored_exe(exe_name, extra_ignored) {
        return None;
    }

    let in_steamapps = is_in_steamapps_common(&exe_path_str);
    let shortcut = steam_index.match_non_steam_shortcut(&exe_path_str);

    if !in_steamapps && shortcut.is_none() {
        return None;
    }

    let install_dir = extract_install_dir_from_path(&exe_path_str);
    let manifest = app_id
        .and_then(|id| steam_index.by_app_id(id))
        .or_else(|| install_dir.and_then(|d| steam_index.by_install_dir(d)));

    let name = manifest
        .map(|m| m.name.clone())
        .or_else(|| shortcut.map(|s| s.app_name.clone()))
        .unwrap_or_else(|| fallback_title(exe_name));

    let install_dir_owned = manifest
        .map(|m| m.install_dir.clone())
        .or_else(|| install_dir.map(str::to_owned));
    let exe_name_owned = exe_name.to_owned();

    Some(DetectedProcess {
        pid,
        game: GameInfo {
            app_id: app_id.or_else(|| manifest.map(|m| m.app_id)),
            name,
            install_dir: install_dir_owned,
            exe_path: exe_path_str,
            exe_name: exe_name_owned,
            is_proton: false,
            is_non_steam: env.is_non_steam_env || (manifest.is_none() && shortcut.is_some()),
            launch_args: cmdline.get(1..).unwrap_or(&[]).to_vec(),
        },
        compat_data_path: env.compat_data_path.clone(),
        proton_dir: env.proton_dir.clone(),
    })
}

fn parse_app_id_bytes(val: &[u8]) -> Option<SteamAppId> {
    core::str::from_utf8(val)
        .ok()
        .and_then(|s| s.parse::<SteamAppId>().ok())
        .filter(|id| id.0 > 0)
}

fn find_ascii_ci(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|window| {
        window
            .iter()
            .zip(needle)
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    })
}

fn find_steamapps_common(path: &str, require_leading_sep: bool) -> Option<usize> {
    let needle: &[u8] = if require_leading_sep {
        b"/steamapps/common/"
    } else {
        b"steamapps/common/"
    };
    path.as_bytes()
        .windows(needle.len())
        .position(|window| {
            window.iter().zip(needle).all(|(&a, &b)| {
                let norm = if a == b'\\' {
                    b'/'
                } else {
                    a.to_ascii_lowercase()
                };
                norm == b
            })
        })
        .map(|idx| idx + needle.len())
}

fn is_in_steamapps_common(path: &str) -> bool {
    find_steamapps_common(path, false).is_some()
}

fn find_windows_exe_arg<'a, S: AsRef<str>>(
    cmdline: &'a [S],
    extra_ignored: &[String],
) -> Option<(usize, &'a str)> {
    let mut fallback: Option<(usize, &'a str)> = None;
    for (idx, raw_arg) in cmdline.iter().enumerate() {
        let arg = raw_arg.as_ref();
        let is_exe = Path::new(arg)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"));
        if !is_exe {
            continue;
        }
        let base = extract_basename(arg);
        if is_ignored_exe(base, extra_ignored) {
            continue;
        }
        if is_in_steamapps_common(arg) {
            return Some((idx, arg));
        }
        fallback.get_or_insert((idx, arg));
    }
    fallback
}

fn is_ignored_exe(exe_name: &str, extra_ignored: &[String]) -> bool {
    if exe_name.is_empty() {
        return true;
    }
    if IGNORED_EXES
        .iter()
        .any(|&ignored| exe_name.eq_ignore_ascii_case(ignored))
    {
        return true;
    }
    if IGNORED_EXE_PREFIXES.iter().any(|&prefix| {
        exe_name
            .get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    }) {
        return true;
    }
    extra_ignored
        .iter()
        .any(|ignored| exe_name.eq_ignore_ascii_case(ignored))
}

fn extract_basename(path: &str) -> &str {
    path.rsplit(['/', '\\'])
        .next()
        .unwrap_or(path)
        .trim_matches('"')
}

fn extract_install_dir_from_path(path: &str) -> Option<&str> {
    let start = find_steamapps_common(path, true)?;
    let rest = path.get(start..)?;
    let dir = rest.split(['/', '\\']).next()?;
    (!dir.is_empty()).then_some(dir)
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

        let env = ProcessEnv::from_bytes(
            b"SteamAppId=1245620\0STEAM_COMPAT_DATA_PATH=/home/deck/.local/share/Steam/steamapps/compatdata/1245620\0",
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
    fn skips_ignored_wrapper_exe_args() {
        let steam_index = SteamLibraryIndex::default();
        let env = ProcessEnv::from_bytes(b"SteamAppId=999\0");
        let cmd = vec![
            "C:\\windows\\system32\\start.exe".to_owned(),
            "/unix".to_owned(),
            "Z:\\steamapps\\common\\CoolGame\\CoolGame.exe".to_owned(),
            "-dx12".to_owned(),
        ];
        let detected = classify_process(55, &cmd, None, &env, &steam_index, &[])
            .expect("skip start.exe and detect CoolGame.exe");
        assert_eq!(detected.game.exe_name, "CoolGame.exe");
        assert_eq!(detected.game.launch_args, vec!["-dx12".to_owned()]);
    }

    #[test]
    fn demotes_launchers_and_applies_sticky_tie_breaking() {
        let steam_index = SteamLibraryIndex::default();
        let env = ProcessEnv::from_bytes(b"SteamAppId=1091500\0");
        let launcher_cmd =
            vec!["Z:\\steamapps\\common\\Cyberpunk 2077\\REDprelauncher.exe".to_owned()];
        let game_cmd =
            vec!["Z:\\steamapps\\common\\Cyberpunk 2077\\bin\\x64\\Cyberpunk2077.exe".to_owned()];

        let launcher =
            classify_process(100, &launcher_cmd, None, &env, &steam_index, &[]).expect("launcher");
        let game = classify_process(200, &game_cmd, None, &env, &steam_index, &[]).expect("game");
        assert!(candidate_rank(&game, None) > candidate_rank(&launcher, None));

        let game_b = DetectedProcess {
            pid: 300,
            ..game.clone()
        };
        let hint = (300, Arc::<str>::from(game_b.game.exe_path.as_str()));
        assert!(candidate_rank(&game_b, Some(&hint)) > candidate_rank(&game, Some(&hint)));
        // Without a hint, lower PID wins deterministically.
        assert!(candidate_rank(&game, None) > candidate_rank(&game_b, None));
    }

    #[test]
    fn ignores_exact_helpers_without_matching_game_prefixes() {
        let steam_index = SteamLibraryIndex::default();
        let env = ProcessEnv::default();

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
        let env = ProcessEnv::from_bytes(b"SteamAppId=620\0");

        let exe =
            Path::new("/home/deck/.local/share/Steam/steamapps/common/Portal 2/portal2_linux");
        let cmd = vec![exe.to_string_lossy().into_owned()];
        let detected = classify_process(300, &cmd, Some(exe), &env, &steam_index, &[])
            .expect("detect native game");
        assert!(!detected.game.is_proton);
        assert_eq!(detected.game.exe_name, "portal2_linux");
        assert_eq!(detected.game.install_dir.as_deref(), Some("Portal 2"));
    }

    #[test]
    fn zero_alloc_path_helpers_handle_mixed_separators_and_case() {
        assert_eq!(
            extract_basename(r#""Z:\steamapps/Common\MyGame.EXE""#),
            "MyGame.EXE"
        );
        assert!(is_in_steamapps_common(
            r"Z:\home\deck/.local\share/SteamApps\COMMON/Game/game.exe"
        ));
        assert!(!is_in_steamapps_common("/usr/bin/game"));
        assert_eq!(
            extract_install_dir_from_path(
                r"Z:\home\deck\.local/share\SteamApps\Common\Elden Ring/Game\eldenring.exe"
            ),
            Some("Elden Ring")
        );
        assert_eq!(extract_install_dir_from_path("/tmp/other/game.exe"), None);

        let steam_index = SteamLibraryIndex::default();
        let env = ProcessEnv::from_bytes(b"SteamAppId=1091500\0");
        let launcher_cmd =
            vec!["Z:\\steamapps\\common\\Cyberpunk 2077\\REDPreLauncher.EXE".to_owned()];
        let game_cmd =
            vec!["Z:\\steamapps\\common\\Cyberpunk 2077\\bin\\x64\\Cyberpunk2077.exe".to_owned()];
        let launcher =
            classify_process(100, &launcher_cmd, None, &env, &steam_index, &[]).expect("launcher");
        let game = classify_process(200, &game_cmd, None, &env, &steam_index, &[]).expect("game");
        assert!(process_priority(&game) > process_priority(&launcher));
    }
}
