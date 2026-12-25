#[cfg(unix)]
use core::fmt::NumBuffer;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;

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

#[cfg(unix)]
type IpcStream = tokio::net::UnixStream;
#[cfg(windows)]
type IpcStream = tokio::net::windows::named_pipe::NamedPipeClient;

#[cfg(windows)]
const WINDOWS_PIPE_NAMES: [&str; 10] = [
    r"\\.\pipe\discord-ipc-0",
    r"\\.\pipe\discord-ipc-1",
    r"\\.\pipe\discord-ipc-2",
    r"\\.\pipe\discord-ipc-3",
    r"\\.\pipe\discord-ipc-4",
    r"\\.\pipe\discord-ipc-5",
    r"\\.\pipe\discord-ipc-6",
    r"\\.\pipe\discord-ipc-7",
    r"\\.\pipe\discord-ipc-8",
    r"\\.\pipe\discord-ipc-9",
];

impl LocalDiscordIpc {
    /// Connects asynchronously to the local Discord Unix domain socket.
    #[cfg(unix)]
    pub async fn connect_unix(override_path: Option<&Path>) -> Result<Self> {
        if let Some(custom) = override_path {
            if let Ok(stream) = tokio::net::UnixStream::connect(custom).await {
                return Ok(Self { stream });
            }
            bail!("could not connect to local Discord IPC socket (is Discord running on this PC?)")
        }

        let mut bases = Vec::with_capacity(5);
        if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR")
            && !runtime.is_empty()
        {
            bases.push(PathBuf::from(runtime));
        }
        for var in ["TMPDIR", "TMP", "TEMP"] {
            if let Ok(val) = std::env::var(var)
                && !val.is_empty()
            {
                bases.push(PathBuf::from(val));
            }
        }
        bases.push(PathBuf::from("/tmp"));

        let mut candidate = PathBuf::new();
        let mut num_buf = NumBuffer::new();
        for base in &bases {
            for subdir in [
                None,
                Some("app/com.discordapp.Discord"),
                Some("snap.discord"),
            ] {
                for idx in 0_u8..10 {
                    candidate.clear();
                    candidate.push(base);
                    if let Some(rel) = subdir {
                        candidate.push(rel);
                    }
                    candidate.push("discord-ipc-");
                    let mut os = candidate.into_os_string();
                    os.push(idx.format_into(&mut num_buf));
                    candidate = PathBuf::from(os);
                    if let Ok(stream) = tokio::net::UnixStream::connect(&candidate).await {
                        return Ok(Self { stream });
                    }
                }
            }
        }
        bail!("could not connect to local Discord IPC socket (is Discord running on this PC?)")
    }

    /// Connects synchronously to the local Discord Windows named pipe.
    #[cfg(windows)]
    pub fn connect_windows(override_path: Option<&Path>) -> Result<Self> {
        use tokio::net::windows::named_pipe::ClientOptions;

        if let Some(custom) = override_path {
            match ClientOptions::new().open(custom) {
                Ok(client) => return Ok(Self { stream: client }),
                Err(err) => {
                    tracing::debug!(
                        pipe = %custom.display(),
                        error = %err,
                        "Discord pipe candidate unavailable"
                    );
                }
            }
        } else {
            for name in WINDOWS_PIPE_NAMES {
                match ClientOptions::new().open(name) {
                    Ok(client) => return Ok(Self { stream: client }),
                    Err(err) => {
                        tracing::debug!(pipe = %name, error = %err, "Discord pipe candidate unavailable");
                    }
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
        tokio::io::split(self.stream)
    }
}
