use std::path::Path;

use anyhow::{
    Result,
    bail,
};
use tokio::io::{
    AsyncRead,
    AsyncWrite,
};

/// Platform-native connection to the PC Discord client's local IPC endpoint.
#[derive(Debug)]
pub struct LocalDiscordIpc {
    stream: IpcStream,
}

cfg_select! {
    unix => {
        #[derive(Debug)]
        struct IpcStream(tokio::net::UnixStream);
    }
    windows => {
        #[derive(Debug)]
        struct IpcStream(tokio::net::windows::named_pipe::NamedPipeClient);
    }
}

impl LocalDiscordIpc {
    /// Connects asynchronously to the local Discord Unix domain socket.
    #[cfg(unix)]
    pub async fn connect_unix(override_path: Option<&Path>) -> Result<Self> {
        let mut candidates = Vec::new();
        if let Some(custom) = override_path {
            candidates.push(custom.to_path_buf());
        } else {
            let mut bases = Vec::new();
            if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR")
                && !runtime.is_empty()
            {
                bases.push(std::path::PathBuf::from(runtime));
            }
            for var in ["TMPDIR", "TMP", "TEMP"] {
                if let Ok(val) = std::env::var(var)
                    && !val.is_empty()
                {
                    bases.push(std::path::PathBuf::from(val));
                }
            }
            bases.push(std::path::PathBuf::from("/tmp"));

            for base in &bases {
                for subdir in [
                    None,
                    Some("app/com.discordapp.Discord"),
                    Some("snap.discord"),
                ] {
                    let dir = match subdir {
                        Some(rel) => base.join(rel),
                        None => base.clone(),
                    };
                    for idx in 0..10 {
                        candidates.push(dir.join(format!("discord-ipc-{idx}")));
                    }
                }
            }
        }

        for path in candidates {
            if let Ok(stream) = tokio::net::UnixStream::connect(&path).await {
                return Ok(Self {
                    stream: IpcStream(stream),
                });
            }
        }
        bail!("could not connect to local Discord IPC socket (is Discord running on this PC?)")
    }

    /// Connects synchronously to the local Discord Windows named pipe.
    #[cfg(windows)]
    pub fn connect_windows(override_path: Option<&Path>) -> Result<Self> {
        let mut candidates = Vec::new();
        if let Some(custom) = override_path {
            candidates.push(custom.to_string_lossy().into_owned());
        } else {
            for idx in 0..10 {
                candidates.push(format!(r"\\.\pipe\discord-ipc-{idx}"));
            }
        }

        for name in candidates {
            match tokio::net::windows::named_pipe::ClientOptions::new().open(&name) {
                Ok(client) => {
                    return Ok(Self {
                        stream: IpcStream(client),
                    });
                }
                Err(err) => {
                    tracing::debug!(pipe = %name, error = %err, "Discord pipe candidate unavailable");
                }
            }
        }
        bail!(
            "could not connect to local Discord named pipe \\\\.\\pipe\\discord-ipc-0..9 (is Discord running on this PC?)"
        )
    }

    /// Splits the IPC connection into owned read and write halves.
    #[must_use]
    pub fn into_split(
        self,
    ) -> (
        impl AsyncRead + Unpin + Send + 'static,
        impl AsyncWrite + Unpin + Send + 'static,
    ) {
        tokio::io::split(self.stream.0)
    }
}
