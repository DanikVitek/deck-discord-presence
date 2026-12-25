use std::io;
use std::path::Path;

use tokio::io::AsyncWriteExt;

use crate::auth;

/// Atomically writes `content` to `path` via a sibling temporary file and rename.
///
/// When `owner_only` is `true`, the temporary file is created with `0o600` permissions on Unix.
pub async fn write_atomic_file(path: &Path, content: &[u8], owner_only: bool) -> io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let nonce = auth::generate_nonce_hex();
    let tmp_path = parent.join(format!(".{file_name}.{}.tmp", &nonce[..12]));

    let write_res = async {
        let mut options = tokio::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if owner_only {
            options.mode(0o600);
        }
        let mut file = options.open(&tmp_path).await?;
        #[cfg(unix)]
        if owner_only {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .await?;
        }
        #[cfg(not(unix))]
        let _ = owner_only;

        file.write_all(content).await?;
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&tmp_path, path).await?;
        Ok(())
    }
    .await;

    if write_res.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    write_res
}

/// Atomically writes `content` to `path` with owner-only (`0o600`) permissions on Unix.
pub async fn write_private_file(path: &Path, content: &[u8]) -> io::Result<()> {
    write_atomic_file(path, content, true).await
}

/// Returns `true` if `path` exists and its metadata reports a regular file.
pub async fn is_file_async(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|meta| meta.is_file())
}

/// Reads and trims `/etc/hostname`, returning `None` if absent or empty.
pub async fn read_etc_hostname() -> Option<String> {
    tokio::fs::read_to_string("/etc/hostname")
        .await
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn atomic_and_private_writes_replace_target_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = dir.path().join("settings.json");

        write_private_file(&target, b"first")
            .await
            .expect("private write");
        assert!(is_file_async(&target).await);
        assert_eq!(tokio::fs::read(&target).await.expect("read"), b"first");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = tokio::fs::metadata(&target)
                .await
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        write_atomic_file(&target, b"second", false)
            .await
            .expect("atomic overwrite");
        assert_eq!(tokio::fs::read(&target).await.expect("read"), b"second");
        assert!(!is_file_async(&dir.path().join("missing")).await);
    }
}
