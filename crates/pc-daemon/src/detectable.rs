use core::fmt::NumBuffer;
use core::mem;
use core::time::Duration;
use std::path::Path;
use std::time::{
    SystemTime,
    UNIX_EPOCH,
};

use anyhow::{
    Context,
    Error,
    Result,
};
use deck_discord_protocol::fs::write_atomic_file;
use deck_discord_protocol::text::{
    AsciiCaseInsensitiveKey,
    AsciiCaseInsensitiveRef,
};
use deck_discord_protocol::{
    DiscordAppId,
    GameInfo,
    OsKind,
    SteamAppId,
};
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;
use parking_lot::RwLock;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::{
    fs,
    task,
};
use tracing::{
    info,
    warn,
};

use crate::config::CustomGameMapping;
use crate::err_chain;
use crate::state::DaemonState;
use crate::stub_manager::RelativeExePath;

/// Official Discord detectable applications database endpoint.
pub const DETECTABLE_API_URL: &str = "https://discord.com/api/v9/applications/detectable";

/// Raw application entry from Discord's detectable DB.
#[derive(Debug, Clone, Deserialize)]
pub struct DetectableApp {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub executables: Vec<DetectableExecutable>,
    #[serde(default)]
    pub third_party_skus: Vec<ThirdPartySku>,
}

/// Raw executable rule inside a [`DetectableApp`].
#[derive(Debug, Clone, Deserialize)]
pub struct DetectableExecutable {
    pub name: String,
    pub os: String,
    #[serde(default)]
    pub is_launcher: bool,
    #[serde(default)]
    pub arguments: Option<String>,
}

/// Third-party distributor SKU mapping (used to match Steam `AppID`s directly).
#[derive(Debug, Clone, Deserialize)]
pub struct ThirdPartySku {
    pub distributor: String,
    pub id: Option<String>,
}

/// Validated launch specification for spawning an idle `deck-discord-stub` process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StubTarget {
    pub relative_exe_path: RelativeExePath,
    pub arguments: Option<String>,
    pub discord_app_id: Option<DiscordAppId>,
}

/// Mutually exclusive presence strategy for a matched Discord game.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PresenceStrategy {
    /// Launch `deck-discord-stub` at a validated relative executable path.
    Stub(StubTarget),
    /// Fall back to local Discord IPC `SET_ACTIVITY` using the official Discord application ID.
    RpcFallback { discord_app_id: DiscordAppId },
}

/// Resolved Discord game match used by [`crate::StubManager`], [`crate::RpcPresenceManager`],
/// and status reporting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedGame {
    pub name: String,
    pub match_source: MatchSource,
    pub strategy: PresenceStrategy,
}

/// Explains how a running Deck game was resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchSource {
    CustomMapping,
    SteamAppId,
    ExecutableSuffix,
    ExecutableBasename,
    TitleOrAlias,
}

#[derive(Debug, Clone, Copy)]
enum BasenameEntry {
    Unique(usize),
    Ambiguous,
}

#[derive(Debug, Clone)]
enum AppIndexList {
    One(usize),
    Many(Vec<usize>),
}

impl AppIndexList {
    fn push_unique(&mut self, idx: usize) {
        match self {
            Self::One(existing) => {
                if *existing != idx {
                    *self = Self::Many(vec![*existing, idx]);
                }
            }
            Self::Many(vec) => {
                if vec.last().copied() != Some(idx) && !vec.contains(&idx) {
                    vec.push(idx);
                }
            }
        }
    }

    fn as_slice(&self) -> &[usize] {
        match self {
            Self::One(idx) => core::slice::from_ref(idx),
            Self::Many(vec) => vec.as_slice(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheMeta {
    fetched_at_unix_secs: u64,
}

/// Indexed in-memory view of Discord's detectable games database.
#[derive(Debug, Clone, Default)]
pub struct DetectableDb {
    apps: Vec<DetectableApp>,
    by_steam_app_id: HashMap<SteamAppId, AppIndexList>,
    by_exe_suffix: HashMap<String, AppIndexList>,
    by_exe_basename: HashMap<String, BasenameEntry>,
    by_normalized_name: HashMap<String, AppIndexList>,
}

impl DetectableDb {
    /// Returns the number of indexed Discord application entries.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.apps.len()
    }

    /// Returns `true` if no detectable entries are loaded.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.apps.is_empty()
    }

    /// Builds search indices from raw detectable application entries.
    #[must_use]
    pub fn from_apps(apps: Vec<DetectableApp>) -> Self {
        let app_count = apps.len();
        let mut by_steam_app_id: HashMap<SteamAppId, AppIndexList> =
            HashMap::with_capacity(app_count / 2);
        let mut by_exe_suffix: HashMap<String, AppIndexList> = HashMap::with_capacity(app_count);
        let mut by_exe_basename: HashMap<String, BasenameEntry> = HashMap::with_capacity(app_count);
        let mut by_normalized_name: HashMap<String, AppIndexList> =
            HashMap::with_capacity(app_count);
        let mut scratch = String::new();

        for (idx, app) in apps.iter().enumerate() {
            for sku in &app.third_party_skus {
                if sku.distributor.eq_ignore_ascii_case("steam")
                    && let Some(raw_id) = sku.id.as_deref()
                    && let Ok(app_id) = raw_id.parse::<SteamAppId>()
                {
                    by_steam_app_id
                        .entry(app_id)
                        .and_modify(|list| list.push_unique(idx))
                        .or_insert(AppIndexList::One(idx));
                }
            }

            normalize_title_into(&app.name, &mut scratch);
            if !scratch.is_empty() {
                insert_string_index(&mut by_normalized_name, &scratch, idx);
            }
            for alias in &app.aliases {
                normalize_title_into(alias, &mut scratch);
                if !scratch.is_empty() {
                    insert_string_index(&mut by_normalized_name, &scratch, idx);
                }
            }

            for exe in &app.executables {
                normalize_exe_path_into(&exe.name, &mut scratch);
                if !scratch.is_empty() {
                    if let Some(base) = exe_basename(&scratch) {
                        match by_exe_basename.entry_ref(base) {
                            EntryRef::Vacant(slot) => {
                                slot.insert_with_key(base.to_owned(), BasenameEntry::Unique(idx));
                            }
                            EntryRef::Occupied(mut slot) => {
                                if matches!(
                                    *slot.get(),
                                    BasenameEntry::Unique(existing) if existing != idx
                                ) {
                                    *slot.get_mut() = BasenameEntry::Ambiguous;
                                }
                            }
                        }
                    }
                    insert_string_index(&mut by_exe_suffix, &scratch, idx);
                }
            }
        }

        Self {
            apps,
            by_steam_app_id,
            by_exe_suffix,
            by_exe_basename,
            by_normalized_name,
        }
    }

    /// Parses raw JSON bytes from Discord's detectable DB endpoint.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        let apps: Vec<DetectableApp> =
            serde_json::from_slice(bytes).context("failed to parse Discord detectable DB JSON")?;
        Ok(Self::from_apps(apps))
    }

    /// Loads the cached DB from disk if fresh, otherwise refreshes from Discord's API
    /// (falling back to any stale disk cache if offline).
    pub async fn load_or_fetch(cache_dir: &Path, ttl_hours: u64) -> Result<Self> {
        let db_path = cache_dir.join("detectable.json");
        let meta_path = cache_dir.join("detectable.meta.json");

        if fs::try_exists(&db_path).await.unwrap_or(false)
            && is_cache_fresh(&meta_path, ttl_hours).await
        {
            let loaded = match fs::read(&db_path).await {
                Ok(bytes) => task::spawn_blocking(move || Self::from_json_bytes(&bytes))
                    .await
                    .map_err(Error::from)
                    .and_then(|res| res),
                Err(err) => Err(err.into()),
            };
            match loaded {
                Ok(db) => {
                    info!(count = db.len(), path = %db_path.display(), "loaded cached Discord detectable DB");
                    return Ok(db);
                }
                Err(err) => {
                    warn!(error = %err_chain(&err), "failed to load cached detectable DB; refetching");
                }
            }
        }

        match Self::fetch_and_save(cache_dir).await {
            Ok(db) => Ok(db),
            Err(fetch_err) => {
                if fs::try_exists(&db_path).await.unwrap_or(false) {
                    warn!(
                        error = %err_chain(&fetch_err),
                        "failed to refresh Discord detectable DB; falling back to stale cache"
                    );
                    let bytes = fs::read(&db_path).await?;
                    task::spawn_blocking(move || Self::from_json_bytes(&bytes))
                        .await
                        .context("detectable DB parse task failed")?
                } else {
                    warn!(
                        error = %err_chain(&fetch_err),
                        "failed to fetch Discord detectable DB and no cache exists; continuing with empty DB"
                    );
                    Ok(Self::default())
                }
            }
        }
    }

    /// Forces a fresh download of Discord's detectable DB and persists it atomically to
    /// `cache_dir`.
    pub async fn fetch_and_save(cache_dir: &Path) -> Result<Self> {
        fs::create_dir_all(cache_dir).await?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("failed to construct HTTP client")?;
        let response = client
            .get(DETECTABLE_API_URL)
            .send()
            .await
            .context("request to Discord detectable DB failed")?
            .error_for_status()
            .context("Discord detectable DB returned error status")?;
        let bytes = response
            .bytes()
            .await
            .context("failed reading detectable DB response body")?;

        let parse_bytes = bytes.clone();
        let db = task::spawn_blocking(move || Self::from_json_bytes(&parse_bytes))
            .await
            .context("detectable DB parse task failed")??;
        let db_path = cache_dir.join("detectable.json");
        let meta_path = cache_dir.join("detectable.meta.json");
        write_atomic_file(&db_path, &bytes)
            .await
            .with_context(|| format!("failed writing {}", db_path.display()))?;
        let meta = CacheMeta {
            fetched_at_unix_secs: now_unix_secs(),
        };
        let meta_bytes = serde_json::to_vec(&meta)?;
        write_atomic_file(&meta_path, &meta_bytes)
            .await
            .with_context(|| format!("failed writing {}", meta_path.display()))?;
        info!(count = db.len(), path = %db_path.display(), "refreshed Discord detectable DB");
        Ok(db)
    }

    /// Downloads a fresh detectable DB, swaps it into `db`, and updates [`DaemonState`].
    ///
    /// Drops the previous DB instance outside the write lock on Tokio's blocking pool.
    pub async fn refresh_shared(
        cache_dir: &Path,
        db: &RwLock<Self>,
        state: &DaemonState,
    ) -> Result<usize> {
        let new_db = Self::fetch_and_save(cache_dir).await?;
        let count = new_db.len();
        let old_db = mem::replace(&mut *db.write(), new_db);
        let _ = task::spawn_blocking(move || drop(old_db)).await;
        state.set_detectable_db_count(count);
        Ok(count)
    }

    /// Resolves a Steam Deck [`GameInfo`] into a [`MatchedGame`] suitable for stub spawning
    /// or Discord IPC `SET_ACTIVITY` fallback when no executable rule exists.
    #[must_use]
    pub fn resolve_game(
        &self,
        game: &GameInfo,
        pc_os: OsKind,
        custom_mappings: &HashMap<AsciiCaseInsensitiveKey, CustomGameMapping>,
    ) -> Option<MatchedGame> {
        if let Some(mapped) = find_custom_mapping(game, custom_mappings) {
            return build_custom_match(mapped);
        }

        let norm_exe_name = normalize_exe_path(&game.exe_name);
        let mut ipc_fallback: Option<MatchedGame> = None;

        // 1. Exact Steam AppID SKU match
        if let Some(app_id) = game.app_id
            && let Some(candidates) = self.by_steam_app_id.get(&app_id)
            && let Some(matched) = self.best_candidate_match(
                candidates.as_slice(),
                pc_os,
                &norm_exe_name,
                MatchSource::SteamAppId,
            )
        {
            if matches!(matched.strategy, PresenceStrategy::Stub(_)) {
                return Some(matched);
            }
            ipc_fallback.get_or_insert(matched);
        }

        // 2. Executable suffix match (e.g., `game/eldenring.exe`)
        let norm_exe_path = normalize_exe_path(&game.exe_path);
        for suffix in candidate_suffixes(&norm_exe_path) {
            if let Some(candidates) = self.by_exe_suffix.get(suffix)
                && let Some(matched) = self.best_candidate_match(
                    candidates.as_slice(),
                    pc_os,
                    &norm_exe_name,
                    MatchSource::ExecutableSuffix,
                )
            {
                if matches!(matched.strategy, PresenceStrategy::Stub(_)) {
                    return Some(matched);
                }
                ipc_fallback.get_or_insert(matched);
            }
        }

        // 3. Normalized game title / alias match (before basename to avoid generic exe collisions)
        let norm_title = normalize_title(&game.name);
        if let Some(candidates) = self.by_normalized_name.get(&norm_title)
            && let Some(matched) = self.best_candidate_match(
                candidates.as_slice(),
                pc_os,
                &norm_exe_name,
                MatchSource::TitleOrAlias,
            )
        {
            if matches!(matched.strategy, PresenceStrategy::Stub(_)) {
                return Some(matched);
            }
            ipc_fallback.get_or_insert(matched);
        }

        // 4. Unique executable basename match (skips ambiguous names claimed by multiple apps)
        if let Some(BasenameEntry::Unique(idx)) = self.by_exe_basename.get(&norm_exe_name)
            && let Some((_score, app_idx, strategy)) =
                self.score_candidate(*idx, pc_os, &norm_exe_name)
            && let Some(matched) =
                self.materialize_match(app_idx, strategy, MatchSource::ExecutableBasename)
        {
            if matches!(matched.strategy, PresenceStrategy::Stub(_)) {
                return Some(matched);
            }
            ipc_fallback.get_or_insert(matched);
        }

        ipc_fallback
    }

    fn best_candidate_match(
        &self,
        candidates: &[usize],
        pc_os: OsKind,
        game_exe_name: &str,
        match_source: MatchSource,
    ) -> Option<MatchedGame> {
        let (_score, app_idx, strategy) = candidates
            .iter()
            .filter_map(|&idx| self.score_candidate(idx, pc_os, game_exe_name))
            .max_by_key(|(score, _, _)| *score)?;
        self.materialize_match(app_idx, strategy, match_source)
    }

    fn score_candidate(
        &self,
        idx: usize,
        pc_os: OsKind,
        game_exe_name: &str,
    ) -> Option<(u8, usize, CandidateStrategy)> {
        let app = self.apps.get(idx)?;
        if let Some((score, exe_idx, relative_exe_path)) =
            select_executable(&app.executables, pc_os, game_exe_name)
        {
            return Some((
                score,
                idx,
                CandidateStrategy::Stub {
                    exe_idx,
                    relative_exe_path,
                },
            ));
        }
        if app.id.trim().is_empty() {
            return None;
        }
        Some((10, idx, CandidateStrategy::RpcFallback))
    }

    fn materialize_match(
        &self,
        idx: usize,
        strategy: CandidateStrategy,
        match_source: MatchSource,
    ) -> Option<MatchedGame> {
        let app = self.apps.get(idx)?;
        let app_id = (!app.id.trim().is_empty()).then(|| DiscordAppId(app.id.clone()));
        let strategy = match strategy {
            CandidateStrategy::Stub {
                exe_idx,
                relative_exe_path,
            } => {
                let exe = app.executables.get(exe_idx)?;
                PresenceStrategy::Stub(StubTarget {
                    relative_exe_path,
                    arguments: exe.arguments.clone(),
                    discord_app_id: app_id,
                })
            }
            CandidateStrategy::RpcFallback => PresenceStrategy::RpcFallback {
                discord_app_id: app_id?,
            },
        };
        Some(MatchedGame {
            name: app.name.clone(),
            match_source,
            strategy,
        })
    }
}

enum CandidateStrategy {
    Stub {
        exe_idx: usize,
        relative_exe_path: RelativeExePath,
    },
    RpcFallback,
}

fn insert_string_index(map: &mut HashMap<String, AppIndexList>, key: &str, idx: usize) {
    match map.entry_ref(key) {
        EntryRef::Occupied(mut slot) => slot.get_mut().push_unique(idx),
        EntryRef::Vacant(slot) => {
            slot.insert_with_key(key.to_owned(), AppIndexList::One(idx));
        }
    }
}

fn build_custom_match(mapped: &CustomGameMapping) -> Option<MatchedGame> {
    let norm_path = normalize_exe_path(&mapped.executable_path);
    let discord_app_id = mapped
        .discord_app_id
        .as_ref()
        .map(|id| id.as_str().trim())
        .filter(|id| !id.is_empty())
        .map(DiscordAppId::from);
    if !norm_path.is_empty() {
        match RelativeExePath::parse(&norm_path) {
            Ok(relative_exe_path) => {
                return Some(MatchedGame {
                    name: mapped.display_name.clone(),
                    match_source: MatchSource::CustomMapping,
                    strategy: PresenceStrategy::Stub(StubTarget {
                        relative_exe_path,
                        arguments: mapped.arguments.clone(),
                        discord_app_id,
                    }),
                });
            }
            Err(err) => {
                warn!(
                    error = %err_chain(&err),
                    game = %mapped.display_name,
                    path = %mapped.executable_path,
                    "custom mapping executable_path is invalid"
                );
            }
        }
    }
    if let Some(discord_app_id) = discord_app_id {
        return Some(MatchedGame {
            name: mapped.display_name.clone(),
            match_source: MatchSource::CustomMapping,
            strategy: PresenceStrategy::RpcFallback { discord_app_id },
        });
    }
    warn!(
        game = %mapped.display_name,
        "custom mapping has neither a valid executable_path nor a discord_app_id"
    );
    None
}

fn find_custom_mapping<'a>(
    game: &GameInfo,
    custom_mappings: &'a HashMap<AsciiCaseInsensitiveKey, CustomGameMapping>,
) -> Option<&'a CustomGameMapping> {
    if custom_mappings.is_empty() {
        return None;
    }
    if let Some(app_id) = game.app_id {
        let mut buf = NumBuffer::new();
        let app_id_str = app_id.0.format_into(&mut buf);
        if let Some(mapping) = custom_mappings.get(&AsciiCaseInsensitiveRef(app_id_str)) {
            return Some(mapping);
        }
    }
    custom_mappings
        .get(&AsciiCaseInsensitiveRef(&game.exe_name))
        .or_else(|| custom_mappings.get(&AsciiCaseInsensitiveRef(&game.name)))
}

/// Selects the highest-scoring valid executable rule for `pc_os`.
///
/// On Linux and macOS, native entries are preferred first; if none exist, we fall back to
/// `win32` entries so the stub spawns at the Windows `.exe` subpath.
fn select_executable(
    executables: &[DetectableExecutable],
    pc_os: OsKind,
    game_exe_name: &str,
) -> Option<(u8, usize, RelativeExePath)> {
    let win_os = OsKind::Windows.as_discord_os();
    let preferred_os: &[&str] = match pc_os {
        OsKind::Windows => &[win_os],
        OsKind::Linux => &[OsKind::Linux.as_discord_os(), win_os],
        OsKind::MacOs => &[OsKind::MacOs.as_discord_os(), win_os],
        OsKind::Other => &["linux", win_os],
    };

    executables
        .iter()
        .enumerate()
        .filter_map(|(exe_idx, exe)| {
            let os_rank = preferred_os
                .iter()
                .position(|target| exe.os.eq_ignore_ascii_case(target))?;
            let norm = normalize_exe_path(&exe.name);
            let rel_path = RelativeExePath::parse_normalized(&norm).ok()?;
            let mut score = match (os_rank, exe.is_launcher) {
                (0, false) => 50_u8,
                (_, false) => 40_u8,
                (0, true) => 30_u8,
                (_, true) => 20_u8,
            };
            if !game_exe_name.is_empty() && exe_basename(&norm) == Some(game_exe_name) {
                score += 1;
            }
            Some((score, exe_idx, rel_path))
        })
        .max_by_key(|(score, _, _)| *score)
}

fn normalize_exe_path(raw: &str) -> String {
    raw.trim()
        .trim_start_matches(['/', '\\', '>'])
        .chars()
        .map(|ch| {
            if ch == '\\' {
                '/'
            } else {
                ch.to_ascii_lowercase()
            }
        })
        .collect()
}

fn normalize_exe_path_into(raw: &str, out: &mut String) {
    out.clear();
    out.extend(
        raw.trim()
            .trim_start_matches(['/', '\\', '>'])
            .chars()
            .map(|ch| {
                if ch == '\\' {
                    '/'
                } else {
                    ch.to_ascii_lowercase()
                }
            }),
    );
}

fn normalize_title(raw: &str) -> String {
    raw.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn normalize_title_into(raw: &str, out: &mut String) {
    out.clear();
    out.extend(
        raw.chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase()),
    );
}

fn exe_basename(normalized_path: &str) -> Option<&str> {
    normalized_path.rsplit('/').next().filter(|s| !s.is_empty())
}

fn candidate_suffixes(normalized_path: &str) -> impl Iterator<Item = &str> {
    let trimmed = normalized_path.trim_matches('/');
    let first = (!trimmed.is_empty()).then_some(trimmed);
    let rest = trimmed
        .char_indices()
        .filter(|&(idx, ch)| ch == '/' && idx + 1 < trimmed.len())
        .map(|(idx, _)| &trimmed[idx + 1..]);
    first.into_iter().chain(rest)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or_default(|d| d.as_secs())
}

async fn is_cache_fresh(meta_path: &Path, ttl_hours: u64) -> bool {
    let Ok(bytes) = fs::read(meta_path).await else {
        return false;
    };
    let Ok(meta) = serde_json::from_slice::<CacheMeta>(&bytes) else {
        return false;
    };
    let max_age_secs = ttl_hours.saturating_mul(3600);
    now_unix_secs().saturating_sub(meta.fetched_at_unix_secs) < max_age_secs
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_db() -> DetectableDb {
        let json = r#"[
            {
                "id": "111",
                "name": "Elden Ring",
                "aliases": ["ELDEN RING"],
                "executables": [
                    { "name": "eldenring/game/eldenring.exe", "os": "win32", "is_launcher": false }
                ],
                "third_party_skus": [
                    { "distributor": "steam", "id": "1245620" }
                ]
            },
            {
                "id": "222",
                "name": "Portal 2",
                "aliases": [],
                "executables": [
                    { "name": "portal2/portal2_linux", "os": "linux", "is_launcher": false },
                    { "name": "portal2/portal2.exe", "os": "win32", "is_launcher": false }
                ],
                "third_party_skus": [
                    { "distributor": "steam", "id": "620" }
                ]
            }
        ]"#;
        DetectableDb::from_json_bytes(json.as_bytes()).expect("parse sample db")
    }

    #[test]
    fn prefers_linux_entry_on_linux_and_falls_back_to_win32() {
        let db = sample_db();
        let custom = HashMap::new();

        let portal = GameInfo {
            app_id: Some(SteamAppId(620)),
            name: "Portal 2".to_owned(),
            install_dir: Some("Portal 2".to_owned()),
            exe_path: "/home/deck/.local/share/Steam/steamapps/common/Portal 2/portal2_linux"
                .to_owned(),
            exe_name: "portal2_linux".to_owned(),
            is_proton: false,
            is_non_steam: false,
            launch_args: vec![],
        };
        let matched = db
            .resolve_game(&portal, OsKind::Linux, &custom)
            .expect("match portal 2");
        assert!(matches!(
            matched.strategy,
            PresenceStrategy::Stub(ref target)
                if target.relative_exe_path.as_path() == Path::new("portal2/portal2_linux")
        ));
        assert_eq!(matched.match_source, MatchSource::SteamAppId);

        let elden = GameInfo {
            app_id: Some(SteamAppId(1_245_620)),
            name: "ELDEN RING".to_owned(),
            install_dir: Some("ELDEN RING".to_owned()),
            exe_path: "Z:\\steamapps\\common\\ELDEN RING\\Game\\eldenring.exe".to_owned(),
            exe_name: "eldenring.exe".to_owned(),
            is_proton: true,
            is_non_steam: false,
            launch_args: vec![],
        };
        let matched_linux = db
            .resolve_game(&elden, OsKind::Linux, &custom)
            .expect("match elden ring on linux via win32 fallback");
        assert!(matches!(
            matched_linux.strategy,
            PresenceStrategy::Stub(ref target)
                if target.relative_exe_path.as_path() == Path::new("eldenring/game/eldenring.exe")
        ));

        let matched_win = db
            .resolve_game(&elden, OsKind::Windows, &custom)
            .expect("match elden ring on windows");
        assert!(matches!(
            matched_win.strategy,
            PresenceStrategy::Stub(ref target)
                if target.relative_exe_path.as_path() == Path::new("eldenring/game/eldenring.exe")
        ));
    }

    #[test]
    fn custom_mapping_takes_priority_case_insensitively() {
        let db = sample_db();
        let mut custom = HashMap::new();
        custom.insert(
            AsciiCaseInsensitiveKey::from("MyGame.EXE"),
            CustomGameMapping {
                discord_app_id: Some(DiscordAppId::from("999")),
                display_name: "My Custom Game".to_owned(),
                executable_path: "CustomDir/mygame.exe".to_owned(),
                arguments: Some("--stub".to_owned()),
            },
        );
        let game = GameInfo {
            app_id: None,
            name: "Unknown".to_owned(),
            install_dir: None,
            exe_path: "Z:\\games\\mygame.exe".to_owned(),
            exe_name: "mygame.exe".to_owned(),
            is_proton: true,
            is_non_steam: true,
            launch_args: vec![],
        };
        let matched = db
            .resolve_game(&game, OsKind::Linux, &custom)
            .expect("match custom mapping");
        assert_eq!(matched.match_source, MatchSource::CustomMapping);
        assert!(matches!(
            matched.strategy,
            PresenceStrategy::Stub(ref target)
                if target.discord_app_id == Some(DiscordAppId("999".to_owned()))
                    && target.relative_exe_path.as_path() == Path::new("customdir/mygame.exe")
        ));
    }

    #[test]
    fn empty_executables_entry_returns_rpc_fallback_match() {
        let json = r#"[
            {
                "id": "1428172026623037490",
                "name": "Esoteric Ebb",
                "aliases": [],
                "executables": [],
                "third_party_skus": [
                    { "distributor": "steam", "id": "2057760" }
                ]
            }
        ]"#;
        let db = DetectableDb::from_json_bytes(json.as_bytes()).expect("parse db");
        let game = GameInfo {
            app_id: Some(SteamAppId(2_057_760)),
            name: "Esoteric Ebb".to_owned(),
            install_dir: Some("Esoteric Ebb".to_owned()),
            exe_path: "Z:\\steamapps\\common\\Esoteric Ebb\\Esoteric Ebb.exe".to_owned(),
            exe_name: "Esoteric Ebb.exe".to_owned(),
            is_proton: true,
            is_non_steam: false,
            launch_args: vec![],
        };
        let matched = db
            .resolve_game(&game, OsKind::Linux, &HashMap::new())
            .expect("match esoteric ebb as fallback");
        assert_eq!(
            matched.strategy,
            PresenceStrategy::RpcFallback {
                discord_app_id: DiscordAppId("1428172026623037490".to_owned()),
            }
        );
        assert_eq!(matched.match_source, MatchSource::SteamAppId);
    }

    #[test]
    fn prefers_os_compatible_candidate_over_earlier_darwin_only_entry() {
        let json = r#"[
            {
                "id": "100",
                "name": "Shared Game",
                "aliases": [],
                "executables": [
                    { "name": "shared/game.app", "os": "darwin", "is_launcher": false }
                ],
                "third_party_skus": [
                    { "distributor": "steam", "id": "777" }
                ]
            },
            {
                "id": "200",
                "name": "Shared Game",
                "aliases": [],
                "executables": [
                    { "name": "shared/game.exe", "os": "win32", "is_launcher": false }
                ],
                "third_party_skus": [
                    { "distributor": "steam", "id": "777" }
                ]
            }
        ]"#;
        let db = DetectableDb::from_json_bytes(json.as_bytes()).expect("parse db");
        let game = GameInfo {
            app_id: Some(SteamAppId(777)),
            name: "Shared Game".to_owned(),
            install_dir: None,
            exe_path: "Z:\\steamapps\\common\\Shared\\other.exe".to_owned(),
            exe_name: "other.exe".to_owned(),
            is_proton: true,
            is_non_steam: false,
            launch_args: vec![],
        };
        for os in [OsKind::Windows, OsKind::Linux] {
            let matched = db
                .resolve_game(&game, os, &HashMap::new())
                .expect("match preferred win32 entry");
            assert!(matches!(
                matched.strategy,
                PresenceStrategy::Stub(ref target)
                    if target.discord_app_id == Some(DiscordAppId("200".to_owned()))
                        && target.relative_exe_path.as_path() == Path::new("shared/game.exe")
            ));
        }
    }

    #[test]
    fn matches_title_before_ambiguous_generic_basename() {
        let json = r#"[
            {
                "id": "10",
                "name": "Unrelated App A",
                "aliases": [],
                "executables": [{ "name": "a/game.exe", "os": "win32", "is_launcher": false }],
                "third_party_skus": []
            },
            {
                "id": "20",
                "name": "Unrelated App B",
                "aliases": [],
                "executables": [{ "name": "b/game.exe", "os": "win32", "is_launcher": false }],
                "third_party_skus": []
            },
            {
                "id": "30",
                "name": "Real Game",
                "aliases": [],
                "executables": [{ "name": "real/launcher.exe", "os": "win32", "is_launcher": false }],
                "third_party_skus": []
            }
        ]"#;
        let db = DetectableDb::from_json_bytes(json.as_bytes()).expect("parse db");
        let game = GameInfo {
            app_id: None,
            name: "Real Game".to_owned(),
            install_dir: None,
            exe_path: "Z:\\other\\game.exe".to_owned(),
            exe_name: "game.exe".to_owned(),
            is_proton: true,
            is_non_steam: true,
            launch_args: vec![],
        };
        let matched = db
            .resolve_game(&game, OsKind::Windows, &HashMap::new())
            .expect("match by title");
        assert_eq!(matched.name, "Real Game");
        assert_eq!(matched.match_source, MatchSource::TitleOrAlias);

        let unknown = GameInfo {
            name: "Totally Unknown".to_owned(),
            ..game
        };
        assert!(
            db.resolve_game(&unknown, OsKind::Windows, &HashMap::new())
                .is_none()
        );
    }

    #[test]
    fn skips_empty_executable_rule_and_tie_breaks_on_game_exe_name() {
        let json = r#"[
            {
                "id": "40",
                "name": "Tie Break Game",
                "aliases": [],
                "executables": [
                    { "name": "   ", "os": "win32", "is_launcher": false },
                    { "name": "tie/first.exe", "os": "win32", "is_launcher": false },
                    { "name": "tie/second.exe", "os": "win32", "is_launcher": false }
                ],
                "third_party_skus": [
                    { "distributor": "steam", "id": "888" }
                ]
            }
        ]"#;
        let db = DetectableDb::from_json_bytes(json.as_bytes()).expect("parse db");
        let game = GameInfo {
            app_id: Some(SteamAppId(888)),
            name: "Tie Break Game".to_owned(),
            install_dir: None,
            exe_path: "Z:\\tie\\second.exe".to_owned(),
            exe_name: "second.exe".to_owned(),
            is_proton: true,
            is_non_steam: false,
            launch_args: vec![],
        };
        let matched = db
            .resolve_game(&game, OsKind::Windows, &HashMap::new())
            .expect("match valid second exe");
        assert!(matches!(
            matched.strategy,
            PresenceStrategy::Stub(ref target)
                if target.relative_exe_path.as_path() == Path::new("tie/second.exe")
        ));
    }
}
