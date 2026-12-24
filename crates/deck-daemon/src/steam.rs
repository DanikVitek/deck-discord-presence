use core::hash::{
    Hash,
    Hasher,
};
use std::fs;
use std::path::{
    Path,
    PathBuf,
};

use deck_discord_protocol::SteamAppId;
use hashbrown::hash_map::EntryRef;
use hashbrown::{
    Equivalent,
    HashMap,
};

#[derive(Debug, Clone, Eq)]
struct AsciiCaseInsensitiveKey(String);

impl PartialEq for AsciiCaseInsensitiveKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(&other.0)
    }
}

impl Hash for AsciiCaseInsensitiveKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_ascii_lowercase(&self.0, state);
    }
}

struct AsciiCaseInsensitiveRef<'a>(&'a str);

impl Hash for AsciiCaseInsensitiveRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        hash_ascii_lowercase(self.0, state);
    }
}

impl Equivalent<AsciiCaseInsensitiveKey> for AsciiCaseInsensitiveRef<'_> {
    fn equivalent(&self, key: &AsciiCaseInsensitiveKey) -> bool {
        self.0.eq_ignore_ascii_case(&key.0)
    }
}

fn hash_ascii_lowercase<H: Hasher>(s: &str, state: &mut H) {
    for b in s.bytes() {
        state.write_u8(b.to_ascii_lowercase());
    }
    state.write_u8(0xff);
}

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

/// Index of Steam libraries, installed app manifests, and non-Steam shortcuts.
#[derive(Debug, Clone, Default)]
pub struct SteamLibraryIndex {
    manifests: HashMap<SteamAppId, SteamAppManifest>,
    by_install_dir: HashMap<AsciiCaseInsensitiveKey, SteamAppId>,
    shortcuts: Vec<NonSteamShortcut>,
}

impl SteamLibraryIndex {
    /// Scans the user's Steam installation (including microSD / secondary libraries).
    #[must_use]
    pub fn load_from_home(home: &Path) -> Self {
        let mut steam_roots = vec![
            home.join(".local/share/Steam"),
            home.join(".steam/steam"),
            home.join(".var/app/com.valvesoftware.Steam/.local/share/Steam"),
        ];
        steam_roots.retain(|p| p.is_dir());

        let mut index = Self::default();
        let mut seen_libraries = Vec::new();

        for root in &steam_roots {
            let main_steamapps = root.join("steamapps");
            if main_steamapps.is_dir() && !seen_libraries.contains(&main_steamapps) {
                seen_libraries.push(main_steamapps.clone());
            }

            let vdf_path = main_steamapps.join("libraryfolders.vdf");
            if let Ok(content) = fs::read_to_string(&vdf_path) {
                for lib_path in parse_library_folders_vdf(&content) {
                    let steamapps = lib_path.join("steamapps");
                    if steamapps.is_dir() && !seen_libraries.contains(&steamapps) {
                        seen_libraries.push(steamapps);
                    }
                }
            }

            let userdata = root.join("userdata");
            if let Ok(entries) = fs::read_dir(&userdata) {
                for entry in entries.flatten() {
                    let shortcuts_path = entry.path().join("config/shortcuts.vdf");
                    if let Ok(bytes) = fs::read(&shortcuts_path) {
                        index.shortcuts.extend(parse_shortcuts_vdf(&bytes));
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
                    AsciiCaseInsensitiveKey(manifest.install_dir.clone()),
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
        let norm_candidate = exe_path.replace('\\', "/").to_ascii_lowercase();
        let candidate_base = norm_candidate.rsplit('/').next().unwrap_or("");
        self.shortcuts.iter().find(|s| {
            let norm_exe = s
                .exe
                .trim_matches('"')
                .replace('\\', "/")
                .to_ascii_lowercase();
            if norm_exe.is_empty() {
                return false;
            }
            norm_candidate == norm_exe
                || norm_candidate.ends_with(&norm_exe)
                || (!candidate_base.is_empty()
                    && norm_exe.rsplit('/').next() == Some(candidate_base))
        })
    }
}

/// Extracts library root paths from Steam's `libraryfolders.vdf` text file.
#[must_use]
pub fn parse_library_folders_vdf(content: &str) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for (_depth, key, value) in parse_vdf_kv_pairs(content) {
        if key.eq_ignore_ascii_case("path") && !value.trim().is_empty() {
            paths.push(PathBuf::from(value));
        }
    }
    paths
}

/// Extracts `appid`, `name`, and `installdir` from a Steam `appmanifest_*.acf` file.
#[must_use]
pub fn parse_app_manifest_acf(content: &str) -> Option<SteamAppManifest> {
    let mut app_id: Option<SteamAppId> = None;
    let mut name: Option<String> = None;
    let mut install_dir: Option<String> = None;

    for (depth, key, value) in parse_vdf_kv_pairs(content) {
        if depth != 1 {
            continue;
        }
        if key.eq_ignore_ascii_case("appid") {
            app_id = value.trim().parse::<u32>().ok().map(SteamAppId);
        } else if key.eq_ignore_ascii_case("name") {
            name = Some(value);
        } else if key.eq_ignore_ascii_case("installdir") {
            install_dir = Some(value);
        }
    }

    Some(SteamAppManifest {
        app_id: app_id?,
        name: name?,
        install_dir: install_dir?,
    })
}

/// Parses Steam's binary `shortcuts.vdf` to recover non-Steam game titles and exe paths.
#[must_use]
pub fn parse_shortcuts_vdf(bytes: &[u8]) -> Vec<NonSteamShortcut> {
    let mut pos = 0;
    let mut shortcuts = Vec::new();
    let mut current_map: Option<HashMap<String, String>> = None;
    let mut depth = 0_usize;

    while pos < bytes.len() {
        let tag = bytes[pos];
        pos += 1;
        match tag {
            0x00 => {
                // Start of nested object map
                let Some(_name) = read_c_string(bytes, &mut pos) else {
                    break;
                };
                depth += 1;
                if depth == 2 {
                    current_map = Some(HashMap::new());
                }
            }
            0x01 => {
                // String value
                let Some(key) = read_c_string(bytes, &mut pos) else {
                    break;
                };
                let Some(val) = read_c_string(bytes, &mut pos) else {
                    break;
                };
                if depth == 2
                    && let Some(ref mut map) = current_map
                {
                    map.insert(key.to_ascii_lowercase(), val);
                }
            }
            0x02 => {
                // 32-bit integer value
                if read_c_string(bytes, &mut pos).is_none() || pos + 4 > bytes.len() {
                    break;
                }
                pos += 4;
            }
            0x08 => {
                // End of object map
                if depth == 2
                    && let Some(mut map) = current_map.take()
                    && let Some(app_name) = map.remove("appname")
                {
                    let exe = map.remove("exe").unwrap_or_default();
                    let start_dir = map.remove("startdir").unwrap_or_default();
                    shortcuts.push(NonSteamShortcut {
                        app_name,
                        exe,
                        start_dir,
                    });
                }
                depth = depth.saturating_sub(1);
            }
            _ => break,
        }
    }

    shortcuts
}

fn read_c_string(bytes: &[u8], pos: &mut usize) -> Option<String> {
    let (slice, _) = bytes.get(*pos..)?.split_once(|&b| b == 0)?;
    *pos += slice.len() + 1;
    Some(String::from_utf8_lossy(slice).into_owned())
}

fn parse_vdf_kv_pairs(content: &str) -> Vec<(usize, String, String)> {
    let mut pairs = Vec::new();
    let mut chars = content.chars().peekable();
    let mut depth = 0_usize;
    let mut pending_key: Option<String> = None;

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
                pending_key = None;
                depth += 1;
            }
            '}' => {
                pending_key = None;
                depth = depth.saturating_sub(1);
            }
            '"' => {
                let mut token = String::new();
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        if let Some(escaped) = chars.next() {
                            token.push(escaped);
                        }
                    } else if c == '"' {
                        break;
                    } else {
                        token.push(c);
                    }
                }
                if let Some(key) = pending_key.take() {
                    pairs.push((depth, key, token));
                } else {
                    pending_key = Some(token);
                }
            }
            _ => {}
        }
    }
    pairs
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
