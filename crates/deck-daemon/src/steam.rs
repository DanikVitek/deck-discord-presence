use std::fs;
use std::path::{
    Path,
    PathBuf,
};

use deck_discord_protocol::SteamAppId;
use deck_discord_protocol::text::{
    AsciiCaseInsensitiveKey,
    AsciiCaseInsensitiveRef,
};
use hashbrown::hash_map::EntryRef;
use hashbrown::{
    HashMap,
    HashSet,
};

/// Metadata extracted from a Steam `appmanifest_<appid>.acf` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SteamAppManifest {
    pub app_id: SteamAppId,
    pub name: String,
    pub install_dir: String,
}

/// Metadata extracted from a non-Steam entry in `shortcuts.vdf`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonSteamShortcut {
    pub app_name: String,
    pub exe: String,
    pub start_dir: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct IndexedShortcut {
    shortcut: NonSteamShortcut,
    norm_exe: String,
}

impl IndexedShortcut {
    fn new(shortcut: NonSteamShortcut) -> Self {
        let norm_exe = normalize_shortcut_path(shortcut.exe.trim_matches('"'));
        Self { shortcut, norm_exe }
    }
}

/// Index of Steam libraries, installed app manifests, and non-Steam shortcuts.
#[derive(Debug, Clone, Default)]
pub struct SteamLibraryIndex {
    manifests: HashMap<SteamAppId, SteamAppManifest>,
    by_install_dir: HashMap<AsciiCaseInsensitiveKey, SteamAppId>,
    shortcuts: Vec<IndexedShortcut>,
}

impl SteamLibraryIndex {
    /// Scans the user's Steam installation (including microSD / secondary libraries).
    #[must_use]
    pub fn load_from_home(home: impl AsRef<Path>) -> Self {
        let home = home.as_ref();
        let raw_roots = [
            home.join(".local/share/Steam"),
            home.join(".steam/steam"),
            home.join(".var/app/com.valvesoftware.Steam/.local/share/Steam"),
        ];
        let mut steam_roots = Vec::with_capacity(raw_roots.len());
        for root in raw_roots {
            if root.is_dir() {
                let canon = fs::canonicalize(&root).unwrap_or(root);
                if !steam_roots.contains(&canon) {
                    steam_roots.push(canon);
                }
            }
        }

        let mut index = Self::default();
        let mut seen_libraries = HashSet::new();

        for root in &steam_roots {
            let main_steamapps = root.join("steamapps");
            if main_steamapps.is_dir() {
                let canon = fs::canonicalize(&main_steamapps).unwrap_or(main_steamapps);
                let vdf_path = canon.join("libraryfolders.vdf");
                if let Ok(content) = fs::read_to_string(&vdf_path) {
                    for lib_path in parse_library_folders_vdf(&content) {
                        let steamapps = lib_path.join("steamapps");
                        if steamapps.is_dir() {
                            let canon_lib = fs::canonicalize(&steamapps).unwrap_or(steamapps);
                            seen_libraries.insert(canon_lib);
                        }
                    }
                }
                seen_libraries.insert(canon);
            }

            let userdata = root.join("userdata");
            if let Ok(entries) = fs::read_dir(&userdata) {
                for entry in entries.flatten() {
                    let shortcuts_path = entry.path().join("config/shortcuts.vdf");
                    if let Ok(bytes) = fs::read(&shortcuts_path) {
                        index.shortcuts.extend(
                            parse_shortcuts_vdf(&bytes)
                                .into_iter()
                                .map(IndexedShortcut::new),
                        );
                    }
                }
            }
        }

        for steamapps in seen_libraries {
            if let Ok(entries) = fs::read_dir(&steamapps) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name_str = name.to_string_lossy();
                    if name_str.starts_with("appmanifest_")
                        && name_str.ends_with(".acf")
                        && let Ok(content) = fs::read_to_string(entry.path())
                        && let Some(manifest) = parse_app_manifest_acf(&content)
                    {
                        index.insert_manifest(manifest);
                    }
                }
            }
        }

        index
    }

    /// Loads Steam library metadata on Tokio's blocking thread pool.
    pub async fn load_from_home_async(home: PathBuf) -> Self {
        tokio::task::spawn_blocking(move || Self::load_from_home(&home))
            .await
            .unwrap_or_default()
    }

    /// Inserts or replaces an app manifest in the index.
    pub fn insert_manifest(&mut self, manifest: SteamAppManifest) {
        match self
            .by_install_dir
            .entry_ref(&AsciiCaseInsensitiveRef(&manifest.install_dir))
        {
            EntryRef::Occupied(mut slot) => {
                slot.insert(manifest.app_id);
            }
            EntryRef::Vacant(slot) => {
                slot.insert_with_key(
                    AsciiCaseInsensitiveKey::new(manifest.install_dir.clone()),
                    manifest.app_id,
                );
            }
        }
        self.manifests.insert(manifest.app_id, manifest);
    }

    /// Looks up a manifest by [`SteamAppId`].
    #[must_use]
    pub fn by_app_id(&self, app_id: SteamAppId) -> Option<&SteamAppManifest> {
        self.manifests.get(&app_id)
    }

    /// Looks up a manifest by `steamapps/common/<installdir>` folder name.
    #[must_use]
    pub fn by_install_dir(&self, install_dir: &str) -> Option<&SteamAppManifest> {
        let id = self
            .by_install_dir
            .get(&AsciiCaseInsensitiveRef(install_dir))?;
        self.manifests.get(id)
    }

    /// Matches a running executable path against non-Steam shortcuts from `shortcuts.vdf`.
    #[must_use]
    pub fn match_non_steam_shortcut(&self, exe_path: &str) -> Option<&NonSteamShortcut> {
        if self.shortcuts.is_empty() {
            return None;
        }
        let norm_candidate = normalize_shortcut_path(exe_path);
        let candidate_base = norm_candidate.rsplit('/').next().unwrap_or("");
        self.shortcuts
            .iter()
            .find(|entry| {
                let norm_exe = entry.norm_exe.as_str();
                if norm_exe.is_empty() {
                    return false;
                }
                norm_candidate == norm_exe
                    || norm_candidate.ends_with(norm_exe)
                    || (!candidate_base.is_empty()
                        && norm_exe.rsplit('/').next() == Some(candidate_base))
            })
            .map(|entry| &entry.shortcut)
    }
}

fn normalize_shortcut_path(raw: &str) -> String {
    raw.chars()
        .map(|ch| {
            if ch == '\\' {
                '/'
            } else {
                ch.to_ascii_lowercase()
            }
        })
        .collect()
}

/// Extracts library root paths from Steam's `libraryfolders.vdf` text file.
#[must_use]
pub fn parse_library_folders_vdf(content: &str) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    visit_vdf_kv_pairs(content, |_depth, key, value| {
        if key.eq_ignore_ascii_case("path") && !value.trim().is_empty() {
            paths.push(PathBuf::from(value));
        }
    });
    paths
}

/// Extracts `appid`, `name`, and `installdir` from a Steam `appmanifest_*.acf` file.
#[must_use]
pub fn parse_app_manifest_acf(content: &str) -> Option<SteamAppManifest> {
    let mut app_id: Option<SteamAppId> = None;
    let mut name: Option<String> = None;
    let mut install_dir: Option<String> = None;

    visit_vdf_kv_pairs(content, |depth, key, value| {
        if depth != 1 {
            return;
        }
        if key.eq_ignore_ascii_case("appid") {
            app_id = value.parse::<SteamAppId>().ok();
        } else if key.eq_ignore_ascii_case("name") {
            name = Some(value.to_owned());
        } else if key.eq_ignore_ascii_case("installdir") {
            install_dir = Some(value.to_owned());
        }
    });

    Some(SteamAppManifest {
        app_id: app_id?,
        name: name?,
        install_dir: install_dir?,
    })
}

/// Parses Steam's binary `shortcuts.vdf` to recover non-Steam game titles and exe paths.
#[must_use]
pub fn parse_shortcuts_vdf(mut rest: &[u8]) -> Vec<NonSteamShortcut> {
    let mut shortcuts = Vec::new();
    let mut in_shortcut = false;
    let mut app_name: Option<String> = None;
    let mut exe: Option<String> = None;
    let mut start_dir: Option<String> = None;
    let mut depth = 0_usize;

    while let Some((&tag, after_tag)) = rest.split_first() {
        rest = after_tag;
        match tag {
            0x00 => {
                // Start of nested object map
                if !skip_c_string(&mut rest) {
                    break;
                }
                depth += 1;
                if depth == 2 {
                    in_shortcut = true;
                    app_name = None;
                    exe = None;
                    start_dir = None;
                }
            }
            0x01 => {
                // String value
                let Some(key) = read_c_string_slice(&mut rest) else {
                    break;
                };
                let Some(val) = read_c_string_slice(&mut rest) else {
                    break;
                };
                if depth == 2 && in_shortcut {
                    if key.eq_ignore_ascii_case(b"appname") {
                        app_name = Some(String::from_utf8_lossy(val).into_owned());
                    } else if key.eq_ignore_ascii_case(b"exe") {
                        exe = Some(String::from_utf8_lossy(val).into_owned());
                    } else if key.eq_ignore_ascii_case(b"startdir") {
                        start_dir = Some(String::from_utf8_lossy(val).into_owned());
                    }
                }
            }
            0x02 | 0x03 | 0x04 | 0x06 => {
                // 32-bit integer, float, pointer, or color value
                if !skip_c_string(&mut rest) {
                    break;
                }
                let Some((_, tail)) = rest.split_at_checked(4) else {
                    break;
                };
                rest = tail;
            }
            0x07 | 0x0a => {
                // 64-bit integer value
                if !skip_c_string(&mut rest) {
                    break;
                }
                let Some((_, tail)) = rest.split_at_checked(8) else {
                    break;
                };
                rest = tail;
            }
            0x08 => {
                // End of object map
                if depth == 2 && in_shortcut {
                    in_shortcut = false;
                    if let Some(app_name) = app_name.take() {
                        shortcuts.push(NonSteamShortcut {
                            app_name,
                            exe: exe.take().unwrap_or_default(),
                            start_dir: start_dir.take().unwrap_or_default(),
                        });
                    }
                }
                depth = depth.saturating_sub(1);
            }
            _ => break,
        }
    }

    shortcuts
}

fn read_c_string_slice<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (slice, tail) = rest.split_once(|&b| b == 0)?;
    *rest = tail;
    Some(slice)
}

fn skip_c_string(rest: &mut &[u8]) -> bool {
    read_c_string_slice(rest).is_some()
}

fn visit_vdf_kv_pairs(content: &str, mut f: impl FnMut(usize, &str, &str)) {
    let mut chars = content.chars().peekable();
    let mut depth = 0_usize;
    let mut has_key = false;
    let mut key_buf = String::new();
    let mut val_buf = String::new();

    while let Some(ch) = chars.next() {
        match ch {
            '/' if chars.peek() == Some(&'/') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
            }
            '{' => {
                has_key = false;
                depth += 1;
            }
            '}' => {
                has_key = false;
                depth = depth.saturating_sub(1);
            }
            '"' => {
                let target = if has_key { &mut val_buf } else { &mut key_buf };
                target.clear();
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        if let Some(escaped) = chars.next() {
                            target.push(escaped);
                        }
                    } else if c == '"' {
                        break;
                    } else {
                        target.push(c);
                    }
                }
                if has_key {
                    f(depth, &key_buf, &val_buf);
                    has_key = false;
                } else {
                    has_key = true;
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_library_folders_and_app_manifest() {
        let libraries = r#"
        "libraryfolders"
        {
            "0"
            {
                "path" "/home/deck/.local/share/Steam"
            }
            "1"
            {
                "path" "/run/media/mmcblk0p1"
            }
        }"#;
        let parsed = parse_library_folders_vdf(libraries);
        assert_eq!(
            parsed,
            vec![
                PathBuf::from("/home/deck/.local/share/Steam"),
                PathBuf::from("/run/media/mmcblk0p1"),
            ]
        );

        let acf = r#"
        "AppState"
        {
            "appid" "1245620"
            "name" "ELDEN RING"
            "installdir" "ELDEN RING"
            "Nested"
            {
                "name" "Should Not Override"
            }
        }"#;
        let manifest = parse_app_manifest_acf(acf).expect("parse manifest");
        assert_eq!(manifest.app_id, SteamAppId(1_245_620));
        assert_eq!(manifest.name, "ELDEN RING");
        assert_eq!(manifest.install_dir, "ELDEN RING");

        let single_line =
            r#""AppState" { "appid" "620" "name" "Portal 2" "installdir" "Portal 2" }"#;
        let parsed_single = parse_app_manifest_acf(single_line).expect("parse single-line acf");
        assert_eq!(parsed_single.app_id, SteamAppId(620));
        assert_eq!(parsed_single.name, "Portal 2");
        assert_eq!(parsed_single.install_dir, "Portal 2");
    }

    #[test]
    fn parses_binary_shortcuts_vdf() {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"\x00shortcuts\x00");
        buf.extend_from_slice(b"\x000\x00");
        buf.extend_from_slice(b"\x02appid\x00\x01\x02\x03\x04");
        buf.extend_from_slice(b"\x07extra64\x00\x01\x02\x03\x04\x05\x06\x07\x08");
        buf.extend_from_slice(b"\x01AppName\x00Cool Indie\x00");
        buf.extend_from_slice(b"\x01Exe\x00\"/home/deck/Games/cool.exe\"\x00");
        buf.extend_from_slice(b"\x01StartDir\x00/home/deck/Games\x00");
        buf.extend_from_slice(b"\x08\x08");

        let shortcuts = parse_shortcuts_vdf(&buf);
        assert_eq!(shortcuts.len(), 1);
        assert_eq!(shortcuts[0].app_name, "Cool Indie");
        assert!(shortcuts[0].exe.contains("cool.exe"));
    }

    #[test]
    fn looks_up_and_updates_install_dir_case_insensitively() {
        let mut index = SteamLibraryIndex::default();
        index.insert_manifest(SteamAppManifest {
            app_id: SteamAppId(620),
            name: "Portal 2".to_owned(),
            install_dir: "Portal 2".to_owned(),
        });
        assert_eq!(
            index.by_install_dir("portal 2").map(|m| m.app_id),
            Some(SteamAppId(620))
        );
        assert_eq!(
            index.by_install_dir("PORTAL 2").map(|m| m.app_id),
            Some(SteamAppId(620))
        );

        index.insert_manifest(SteamAppManifest {
            app_id: SteamAppId(621),
            name: "Portal 2 Updated".to_owned(),
            install_dir: "PORTAL 2".to_owned(),
        });
        assert_eq!(
            index.by_install_dir("Portal 2").map(|m| m.app_id),
            Some(SteamAppId(621))
        );
    }
}
