use core::fmt;
use core::str::FromStr;
use std::borrow::Cow;
use std::path::{
    Component,
    Path,
    PathBuf,
};
use std::process::Stdio;
use std::{
    env,
    fs as std_fs,
};

use anyhow::{
    Context,
    Result,
    anyhow,
    bail,
};
use deck_discord_protocol::fs::is_file_async;
use deck_discord_protocol::{
    DiscordAppId,
    GameInfo,
};
use tokio::fs;
use tokio::process::{
    Child,
    Command,
};
use tracing::{
    info,
    warn,
};

use crate::config::StubMode;
use crate::detectable::StubTarget;

/// Validated, sanitized relative executable path safe to join beneath a stub root directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelativeExePath(PathBuf);

impl RelativeExePath {
    /// Parses and sanitizes a relative executable path, rejecting traversal, absolute paths,
    /// Windows drive prefixes, empty paths, and NUL bytes.
    pub fn parse(raw: &str) -> Result<Self> {
        let normalized: Cow<'_, str> = if raw.contains('\\') {
            Cow::Owned(raw.replace('\\', "/"))
        } else {
            Cow::Borrowed(raw)
        };
        Self::parse_normalized(&normalized)
    }

    pub(crate) fn parse_normalized(normalized: &str) -> Result<Self> {
        if normalized.contains('\0') {
            bail!("relative path contains NUL byte");
        }
        let trimmed = normalized.trim();
        if trimmed.is_empty() {
            bail!("relative path is empty");
        }
        if trimmed.starts_with('/') {
            bail!("absolute paths are not allowed: {normalized}");
        }
        // Reject Windows drive prefixes like `C:/...` on all platforms.
        let bytes = trimmed.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            bail!("drive-prefixed paths are not allowed: {normalized}");
        }

        let mut clean = PathBuf::new();
        for component in Path::new(trimmed).components() {
            match component {
                Component::Normal(seg) => clean.push(seg),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    bail!("unsafe path component in `{normalized}`");
                }
            }
        }
        if clean.as_os_str().is_empty() {
            bail!("relative path resolved to empty: {normalized}");
        }
        Ok(Self(clean))
    }

    /// Borrows the sanitized relative [`Path`].
    #[must_use]
    pub fn as_path(&self) -> &Path {
        &self.0
    }

    /// Consumes this wrapper and returns the inner [`PathBuf`].
    #[must_use]
    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }
}

impl AsRef<Path> for RelativeExePath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl FromStr for RelativeExePath {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl fmt::Display for RelativeExePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

/// Manages the lifecycle of the single active idle stub process.
#[derive(Debug)]
pub struct StubManager {
    isolated_root: PathBuf,
    stub_mode: StubMode,
    stub_binary_override: Option<PathBuf>,
    active: Option<ActiveStub>,
}

#[derive(Debug)]
struct ActiveStub {
    child: Child,
    exe_path: PathBuf,
    stop_root: PathBuf,
    created_manifest: Option<PathBuf>,
    game_name: String,
    discord_app_id: Option<DiscordAppId>,
    relative_exe_path: RelativeExePath,
    arguments: Option<String>,
}

impl StubManager {
    /// Creates a new stub manager using `isolated_root` (e.g., `<data_dir>/stubs`).
    #[must_use]
    pub const fn new(
        isolated_root: PathBuf,
        stub_mode: StubMode,
        stub_binary_override: Option<PathBuf>,
    ) -> Self {
        Self {
            isolated_root,
            stub_mode,
            stub_binary_override,
            active: None,
        }
    }

    /// Returns whether an active stub child process is currently alive.
    pub fn is_active_alive(&mut self) -> bool {
        self.active
            .as_mut()
            .is_some_and(|active| matches!(active.child.try_wait(), Ok(None)))
    }

    /// Returns whether a stub child process is currently alive.
    #[cfg(test)]
    pub async fn is_running(&mut self) -> bool {
        let Some(active) = self.active.as_mut() else {
            return false;
        };
        if let Ok(None) = active.child.try_wait() {
            true
        } else {
            self.stop_stub().await;
            false
        }
    }

    /// Spawns (or replaces) the idle stub process at the target relative path.
    pub async fn start_stub(
        &mut self,
        game_name: &str,
        target: &StubTarget,
        game: &GameInfo,
    ) -> Result<&Path> {
        if self.active.as_mut().is_some_and(|active| {
            active.game_name == game_name
                && active.discord_app_id == target.discord_app_id
                && active.relative_exe_path == target.relative_exe_path
                && active.arguments == target.arguments
                && matches!(active.child.try_wait(), Ok(None))
        }) {
            return Ok(self
                .active
                .as_ref()
                .ok_or_else(|| anyhow!("active stub missing"))?
                .exe_path
                .as_path());
        }

        self.stop_stub().await;

        let stub_src = self.locate_stub_binary().await?;
        let (target_path, stop_root, created_manifest) = self
            .prepare_target(target.relative_exe_path.as_path(), game)
            .await?;

        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent)
                .await
                .with_context(|| format!("failed to create stub directory {}", parent.display()))?;
        }

        if fs::try_exists(&target_path).await.unwrap_or(false) {
            fs::remove_file(&target_path).await.with_context(|| {
                format!("failed to replace stale stub at {}", target_path.display())
            })?;
        }

        place_stub_binary(&stub_src, &target_path).await?;

        let mut cmd = Command::new(&target_path);
        if let Some(ref raw_args) = target.arguments {
            for arg in raw_args.split_whitespace() {
                cmd.arg(arg);
            }
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.as_std_mut().inherit_handles(false);
        }

        let child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                cleanup_stub_files(&target_path, created_manifest.as_deref(), &stop_root).await;
                return Err(err).with_context(|| {
                    format!("failed to spawn stub process at {}", target_path.display())
                });
            }
        };

        info!(
            game = %game_name,
            pid = ?child.id(),
            stub = %target_path.display(),
            "started stub process"
        );

        let active = self.active.insert(ActiveStub {
            child,
            exe_path: target_path,
            stop_root,
            created_manifest,
            game_name: game_name.to_owned(),
            discord_app_id: target.discord_app_id.clone(),
            relative_exe_path: target.relative_exe_path.clone(),
            arguments: target.arguments.clone(),
        });
        Ok(active.exe_path.as_path())
    }

    /// Terminates any running stub process and cleans up files we created.
    pub async fn stop_stub(&mut self) {
        let Some(mut active) = self.active.take() else {
            return;
        };
        let pid = active.child.id();
        let _ = active.child.kill().await;

        cleanup_stub_files(
            &active.exe_path,
            active.created_manifest.as_deref(),
            &active.stop_root,
        )
        .await;
        info!(game = %active.game_name, pid = ?pid, "stopped stub process");
    }

    async fn locate_stub_binary(&self) -> Result<PathBuf> {
        if let Some(ref override_path) = self.stub_binary_override {
            if is_file_async(override_path).await {
                return Ok(override_path.clone());
            }
            bail!(
                "configured stub binary override does not exist: {}",
                override_path.display()
            );
        }
        let bin_name = cfg_select! {
            windows => "deck-discord-stub.exe",
            _ => "deck-discord-stub",
        };
        let current_exe =
            env::current_exe().context("failed to determine current executable path")?;
        if let Some(dir) = current_exe.parent() {
            let candidate = dir.join(bin_name);
            if is_file_async(&candidate).await {
                return Ok(candidate);
            }
        }
        bail!(
            "could not locate `{bin_name}` next to {}; place it in the same directory or set `stub_binary_override` in config.toml",
            current_exe.display()
        )
    }

    async fn prepare_target(
        &self,
        rel_path: &Path,
        game: &GameInfo,
    ) -> Result<(PathBuf, PathBuf, Option<PathBuf>)> {
        if let StubMode::SteamLibrary { ref path } = self.stub_mode
            && let (Some(app_id), Some(install_dir)) = (game.app_id, game.install_dir.as_deref())
        {
            let safe_install_dir = sanitize_relative_path(install_dir)?;
            let steamapps = path.join("steamapps");
            let common = steamapps.join("common");
            let target_root = common.join(&safe_install_dir);
            let target_path = target_root.join(rel_path);
            let manifest_path = steamapps.join(format!("appmanifest_{app_id}.acf"));

            if fs::try_exists(&target_root).await.unwrap_or(false) {
                warn!(
                    path = %target_root.display(),
                    "real Steam game directory already exists; falling back to isolated stub mode"
                );
            } else {
                fs::create_dir_all(&steamapps).await?;
                let created_manifest = if fs::try_exists(&manifest_path).await.unwrap_or(false) {
                    None
                } else {
                    let manifest = format!(
                        "\"AppState\"\n{{\n\t\"appid\"\t\"{app_id}\"\n\t\"universe\"\t\"1\"\n\t\"name\"\t\"{}\"\n\t\"installdir\"\t\"{}\"\n\t\"StateFlags\"\t\"4\"\n}}\n",
                        escape_vdf(&game.name),
                        escape_vdf(install_dir),
                    );
                    fs::write(&manifest_path, manifest).await?;
                    Some(manifest_path)
                };
                return Ok((target_path, common, created_manifest));
            }
        }

        let target_path = self.isolated_root.join(rel_path);
        Ok((target_path, self.isolated_root.clone(), None))
    }
}

impl Drop for StubManager {
    fn drop(&mut self) {
        if let Some(active) = self.active.take() {
            drop(active.child);
            cleanup_stub_files_sync(
                &active.exe_path,
                active.created_manifest.as_deref(),
                &active.stop_root,
            );
        }
    }
}

/// Validates and sanitizes a relative executable path received from matching logic.
///
/// Rejects empty paths, absolute paths, drive prefixes, parent directory (`..`)
/// traversal, and NUL bytes.
pub fn sanitize_relative_path(raw: &str) -> Result<PathBuf> {
    RelativeExePath::parse(raw).map(RelativeExePath::into_path_buf)
}

async fn place_stub_binary(src: &Path, dst: &Path) -> Result<()> {
    if fs::hard_link(src, dst).await.is_ok() {
        return Ok(());
    }
    fs::copy(src, dst)
        .await
        .with_context(|| format!("failed to copy stub binary to {}", dst.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = std_fs::Permissions::from_mode(0o755);
        fs::set_permissions(dst, perms).await?;
    }
    Ok(())
}

async fn cleanup_stub_files(exe_path: &Path, created_manifest: Option<&Path>, stop_root: &Path) {
    if fs::try_exists(exe_path).await.unwrap_or(false)
        && let Err(err) = fs::remove_file(exe_path).await
    {
        warn!(error = %err, path = %exe_path.display(), "failed to remove stub binary");
    }
    if let Some(manifest) = created_manifest
        && fs::try_exists(manifest).await.unwrap_or(false)
        && let Err(err) = fs::remove_file(manifest).await
    {
        warn!(error = %err, path = %manifest.display(), "failed to remove temporary appmanifest");
    }
    prune_empty_parents(exe_path, stop_root).await;
}

async fn prune_empty_parents(file_path: &Path, stop_root: &Path) {
    let mut current = file_path.parent();
    while let Some(dir) = current {
        if dir == stop_root || !dir.starts_with(stop_root) {
            break;
        }
        if fs::remove_dir(dir).await.is_err() {
            break;
        }
        current = dir.parent();
    }
}

fn cleanup_stub_files_sync(exe_path: &Path, created_manifest: Option<&Path>, stop_root: &Path) {
    if exe_path.exists()
        && let Err(err) = std_fs::remove_file(exe_path)
    {
        warn!(error = %err, path = %exe_path.display(), "failed to remove stub binary");
    }
    if let Some(manifest) = created_manifest
        && manifest.exists()
        && let Err(err) = std_fs::remove_file(manifest)
    {
        warn!(error = %err, path = %manifest.display(), "failed to remove temporary appmanifest");
    }
    let mut current = exe_path.parent();
    while let Some(dir) = current {
        if dir == stop_root || !dir.starts_with(stop_root) {
            break;
        }
        if std_fs::remove_dir(dir).is_err() {
            break;
        }
        current = dir.parent();
    }
}

fn escape_vdf(raw: &str) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| {
        let mut rest = raw;
        while let Some(idx) = rest.find(['\\', '"']) {
            f.write_str(&rest[..idx])?;
            let escaped = if rest.as_bytes()[idx] == b'\\' {
                "\\\\"
            } else {
                "\\\""
            };
            f.write_str(escaped)?;
            rest = &rest[idx + 1..];
        }
        f.write_str(rest)
    })
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use core::time::Duration;

    use super::*;

    #[test]
    fn rejects_path_traversal_and_absolute_paths() {
        assert!(sanitize_relative_path("../evil.exe").is_err());
        assert!(sanitize_relative_path("foo/../../evil.exe").is_err());
        assert!(sanitize_relative_path("/etc/passwd").is_err());
        assert!(sanitize_relative_path("C:\\Windows\\System32\\cmd.exe").is_err());
        assert!(sanitize_relative_path("bad\0path.exe").is_err());
        assert!(sanitize_relative_path("").is_err());

        let ok = sanitize_relative_path("GameDir\\Bin\\Game.exe").expect("valid path");
        assert_eq!(ok, PathBuf::from("GameDir").join("Bin").join("Game.exe"));
    }

    #[test]
    fn escapes_vdf_backslashes_and_quotes() {
        assert_eq!(escape_vdf("Portal 2").to_string(), "Portal 2");
        assert_eq!(
            escape_vdf(r#"Game "A"\B\C"#).to_string(),
            r#"Game \"A\"\\B\\C"#
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawns_and_cleans_up_real_stub_binary() {
        let dir = tempfile::tempdir().expect("tempdir");
        let stub_bin = dir.path().join("fake-stub");
        tokio::fs::write(&stub_bin, "#!/bin/sh\nsleep 2\n")
            .await
            .expect("write stub script");
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&stub_bin, std::fs::Permissions::from_mode(0o755))
                .await
                .expect("chmod");
        }

        let stubs_root = dir.path().join("stubs");
        let mut manager = StubManager::new(stubs_root, StubMode::Isolated, Some(stub_bin));
        let target = StubTarget {
            relative_exe_path: RelativeExePath::parse("testdir/testgame.exe").expect("valid path"),
            arguments: Some("--mode=stub".to_owned()),
            discord_app_id: None,
        };
        let game = GameInfo {
            app_id: None,
            name: "Test Game".to_owned(),
            install_dir: None,
            exe_path: "testdir/testgame.exe".to_owned(),
            exe_name: "testgame.exe".to_owned(),
            is_proton: false,
            is_non_steam: true,
            launch_args: vec![],
        };

        let spawned_path = manager
            .start_stub("Test Game", &target, &game)
            .await
            .expect("spawn stub")
            .to_path_buf();
        assert!(
            tokio::fs::try_exists(&spawned_path)
                .await
                .expect("exists check")
        );
        assert!(spawned_path.ends_with("testdir/testgame.exe"));
        assert!(manager.is_running().await);

        let pid = manager
            .active
            .as_ref()
            .expect("active")
            .child
            .id()
            .expect("pid");
        let mut cmdline = Vec::new();
        for _ in 0..50 {
            cmdline = tokio::fs::read(format!("/proc/{pid}/cmdline"))
                .await
                .expect("read cmdline");
            if !cmdline.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let cmdline_str = String::from_utf8_lossy(&cmdline);
        assert!(cmdline_str.contains("testdir/testgame.exe"));
        assert!(cmdline_str.contains("--mode=stub"));

        manager.stop_stub().await;
        assert!(
            !tokio::fs::try_exists(&spawned_path)
                .await
                .expect("exists check")
        );
        assert!(!manager.is_running().await);
    }
}
