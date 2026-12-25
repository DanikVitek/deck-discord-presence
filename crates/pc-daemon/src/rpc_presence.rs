use core::sync::atomic::{
    AtomicBool,
    AtomicU64,
    Ordering,
};
use core::time::Duration;
use std::path::Path;
use std::sync::Arc;
use std::time::{
    SystemTime,
    UNIX_EPOCH,
};

use anyhow::{
    Context,
    Result,
    bail,
};
use deck_discord_protocol::DiscordAppId;
use serde_json::{
    Value,
    json,
};
use tokio::io::{
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
};

use crate::discord_ipc::LocalDiscordIpc;

const OP_HANDSHAKE: u32 = 0;
const OP_FRAME: u32 = 1;
const OP_CLOSE: u32 = 2;
const OP_PING: u32 = 3;
const OP_PONG: u32 = 4;

const MAX_RPC_FRAME_LEN: usize = 1024 * 1024;
const RPC_IO_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Debug)]
struct ActiveRpcPresence {
    discord_app_id: DiscordAppId,
    game_name: String,
    started_at: u64,
    alive: Arc<AtomicBool>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

#[derive(Debug, Default)]
enum RpcState {
    #[default]
    Idle,
    Paused {
        discord_app_id: DiscordAppId,
        started_at: u64,
    },
    Active(ActiveRpcPresence),
}

/// Manages a fallback Discord local IPC `SET_ACTIVITY` connection for detectable games
/// that have no executable entries in Discord's catalog.
#[derive(Debug, Default)]
pub struct RpcPresenceManager {
    state: RpcState,
    nonce_counter: AtomicU64,
}

impl RpcPresenceManager {
    /// Creates a new idle [`RpcPresenceManager`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: RpcState::Idle,
            nonce_counter: AtomicU64::new(1),
        }
    }

    /// Ensures fallback Rich Presence is active on local Discord IPC for `app_id`.
    ///
    /// Reuses the live connection when `app_id` matches and preserves the original
    /// elapsed start timestamp across heartbeats, SDK pauses, and Discord restarts.
    pub async fn ensure_active(
        &mut self,
        app_id: &DiscordAppId,
        game_name: &str,
        discord_ipc_override: Option<&Path>,
    ) -> Result<()> {
        if let RpcState::Active(ref active) = self.state
            && active.discord_app_id == *app_id
            && active.alive.load(Ordering::Acquire)
        {
            return Ok(());
        }

        let started_at = self.pause_and_reuse_start(app_id).await;

        let ipc = LocalDiscordIpc::connect(discord_ipc_override).await?;
        let (mut reader, mut writer) = ipc.into_split();

        let handshake_payload = serde_json::to_vec(&json!({
            "v": 1,
            "client_id": app_id.as_str(),
        }))
        .context("failed to encode Discord IPC handshake")?;
        tokio::time::timeout(
            RPC_IO_TIMEOUT,
            write_ipc_packet(&mut writer, OP_HANDSHAKE, &handshake_payload),
        )
        .await
        .context("timed out sending Discord IPC handshake")??;

        await_handshake_ready(&mut reader, &mut writer).await?;

        let set_nonce = self.next_nonce();
        let set_payload = serde_json::to_vec(&json!({
            "cmd": "SET_ACTIVITY",
            "args": {
                "pid": std::process::id(),
                "activity": {
                    "timestamps": {
                        "start": started_at,
                    },
                },
            },
            "nonce": set_nonce,
        }))
        .context("failed to encode Discord IPC SET_ACTIVITY")?;
        tokio::time::timeout(
            RPC_IO_TIMEOUT,
            write_ipc_packet(&mut writer, OP_FRAME, &set_payload),
        )
        .await
        .context("timed out sending Discord IPC SET_ACTIVITY")??;

        await_nonce_reply(&mut reader, &mut writer, &set_nonce).await?;

        let alive = Arc::new(AtomicBool::new(true));
        let task_alive = Arc::clone(&alive);
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let clear_nonce = self.next_nonce();
        let task = tokio::spawn(async move {
            run_rpc_loop(reader, writer, task_cancel, clear_nonce).await;
            task_alive.store(false, Ordering::Release);
        });

        info!(
            game = %game_name,
            discord_app_id = %app_id,
            "started fallback Discord IPC activity"
        );
        self.state = RpcState::Active(ActiveRpcPresence {
            discord_app_id: app_id.clone(),
            game_name: game_name.to_owned(),
            started_at,
            alive,
            cancel,
            task,
        });
        Ok(())
    }

    /// Pauses the fallback RPC activity because the game opened its own Discord SDK IPC channel.
    ///
    /// Keeps the original start timestamp intact so elapsed time stays continuous if fallback
    /// resumes.
    pub async fn pause_for_sdk_ipc(&mut self) {
        if let RpcState::Active(active) = core::mem::take(&mut self.state) {
            let discord_app_id = active.discord_app_id.clone();
            let started_at = active.started_at;
            stop_task(active).await;
            self.state = RpcState::Paused {
                discord_app_id,
                started_at,
            };
        }
    }

    /// Stops any active fallback RPC connection and forgets the tracked game start timestamp.
    pub async fn stop(&mut self) {
        if let RpcState::Active(active) = core::mem::take(&mut self.state) {
            stop_task(active).await;
        }
    }

    async fn pause_and_reuse_start(&mut self, app_id: &DiscordAppId) -> u64 {
        let prev = core::mem::take(&mut self.state);
        let started_at = match prev {
            RpcState::Active(active) => {
                let ts = if active.discord_app_id == *app_id {
                    active.started_at
                } else {
                    now_unix_secs()
                };
                stop_task(active).await;
                ts
            }
            RpcState::Paused {
                discord_app_id,
                started_at,
            } if discord_app_id == *app_id => started_at,
            RpcState::Idle | RpcState::Paused { .. } => now_unix_secs(),
        };
        self.state = RpcState::Paused {
            discord_app_id: app_id.clone(),
            started_at,
        };
        started_at
    }

    fn next_nonce(&self) -> String {
        let seq = self.nonce_counter.fetch_add(1, Ordering::Relaxed);
        format!("deck-discord-{seq}")
    }
}

async fn stop_task(active: ActiveRpcPresence) {
    active.cancel.cancel();
    let _ = tokio::time::timeout(STOP_TIMEOUT, active.task).await;
    info!(
        game = %active.game_name,
        discord_app_id = %active.discord_app_id,
        "stopped fallback Discord IPC activity"
    );
}

async fn await_handshake_ready<R, W>(reader: &mut R, writer: &mut W) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    tokio::time::timeout(RPC_IO_TIMEOUT, async {
        loop {
            let (opcode, payload) = read_ipc_packet(reader).await?;
            match opcode {
                OP_PING => write_ipc_packet(writer, OP_PONG, &payload).await?,
                OP_CLOSE => bail!(
                    "Discord IPC closed during handshake: {}",
                    format_close_payload(&payload)
                ),
                OP_FRAME => {
                    if let Some(err_msg) = extract_error_message(&payload) {
                        bail!("Discord IPC handshake rejected: {err_msg}");
                    }
                    return Ok(());
                }
                OP_PONG => {}
                other => debug!(opcode = other, "ignoring unexpected Discord IPC opcode"),
            }
        }
    })
    .await
    .context("timed out waiting for Discord IPC handshake reply")?
}

async fn await_nonce_reply<R, W>(reader: &mut R, writer: &mut W, nonce: &str) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    tokio::time::timeout(RPC_IO_TIMEOUT, async {
        loop {
            let (opcode, payload) = read_ipc_packet(reader).await?;
            match opcode {
                OP_PING => write_ipc_packet(writer, OP_PONG, &payload).await?,
                OP_CLOSE => bail!(
                    "Discord IPC closed during SET_ACTIVITY: {}",
                    format_close_payload(&payload)
                ),
                OP_FRAME => {
                    let Ok(value) = serde_json::from_slice::<Value>(&payload) else {
                        continue;
                    };
                    if value.get("nonce").and_then(Value::as_str) == Some(nonce) {
                        if let Some(err_msg) = extract_error_from_value(&value) {
                            bail!("Discord IPC SET_ACTIVITY rejected: {err_msg}");
                        }
                        return Ok(());
                    }
                }
                OP_PONG => {}
                other => debug!(opcode = other, "ignoring unexpected Discord IPC opcode"),
            }
        }
    })
    .await
    .context("timed out waiting for Discord IPC SET_ACTIVITY reply")?
}

async fn run_rpc_loop<R, W>(
    mut reader: R,
    mut writer: W,
    cancel: CancellationToken,
    clear_nonce: String,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                if let Ok(payload) = serde_json::to_vec(&json!({
                    "cmd": "SET_ACTIVITY",
                    "args": {
                        "pid": std::process::id(),
                    },
                    "nonce": clear_nonce,
                })) {
                    let _ = tokio::time::timeout(
                        STOP_TIMEOUT,
                        write_ipc_packet(&mut writer, OP_FRAME, &payload),
                    )
                    .await;
                }
                break;
            },
            pkt = read_ipc_packet(&mut reader) => {
                match pkt {
                    Ok((OP_PING, payload)) => {
                        if write_ipc_packet(&mut writer, OP_PONG, &payload).await.is_err() {
                            break;
                        }
                    },
                    Ok((OP_CLOSE, payload)) => {
                        debug!(
                            reason = %format_close_payload(&payload),
                            "Discord IPC closed fallback RPC connection"
                        );
                        break;
                    },
                    Ok(_) => {},
                    Err(err) => {
                        debug!(error = %err, "Discord IPC fallback RPC reader exited");
                        break;
                    },
                }
            },
        }
    }
}

async fn write_ipc_packet<W>(writer: &mut W, opcode: u32, payload: &[u8]) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let len = u32::try_from(payload.len()).context("Discord IPC payload exceeds u32 length")?;
    let mut header = [0_u8; 8];
    header[..4].copy_from_slice(&opcode.to_le_bytes());
    header[4..].copy_from_slice(&len.to_le_bytes());
    writer.write_all(&header).await?;
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_ipc_packet<R>(reader: &mut R) -> Result<(u32, Vec<u8>)>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0_u8; 8];
    reader.read_exact(&mut header).await?;
    let opcode = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let raw_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
    let len = usize::try_from(raw_len).context("Discord IPC frame length overflows usize")?;
    if len > MAX_RPC_FRAME_LEN {
        bail!("Discord IPC frame exceeds maximum size ({len} > {MAX_RPC_FRAME_LEN})");
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload).await?;
    Ok((opcode, payload))
}

fn extract_error_message(payload: &[u8]) -> Option<String> {
    let value = serde_json::from_slice::<Value>(payload).ok()?;
    extract_error_from_value(&value)
}

fn extract_error_from_value(value: &Value) -> Option<String> {
    if value.get("evt").and_then(Value::as_str) != Some("ERROR") {
        return None;
    }
    let msg = value
        .get("data")
        .and_then(|d| d.get("message"))
        .and_then(Value::as_str)
        .map_or_else(|| value.to_string(), str::to_owned);
    Some(msg)
}

fn format_close_payload(payload: &[u8]) -> String {
    if payload.is_empty() {
        return "empty close payload".to_owned();
    }
    String::from_utf8_lossy(payload).into_owned()
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or_default(|d| d.as_secs())
}

#[cfg(all(test, unix))]
mod tests {
    use core::sync::atomic::AtomicUsize;

    use tokio::net::UnixListener;

    use super::*;

    #[tokio::test]
    async fn sets_reuses_pongs_and_clears_activity() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sock_path = tmp.path().join("discord-ipc-0");
        let listener = UnixListener::bind(&sock_path).expect("bind mock discord ipc");

        let accept_count = Arc::new(AtomicUsize::new(0));
        let accept_count_srv = Arc::clone(&accept_count);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept client");
            accept_count_srv.fetch_add(1, Ordering::Relaxed);
            let (mut reader, mut writer) = tokio::io::split(stream);

            let (op, payload) = read_ipc_packet(&mut reader).await.expect("read handshake");
            assert_eq!(op, OP_HANDSHAKE);
            let hs: Value = serde_json::from_slice(&payload).expect("parse handshake");
            assert_eq!(hs["v"], 1);
            assert_eq!(hs["client_id"], "1428172026623037490");

            let ready = serde_json::to_vec(&json!({ "cmd": "DISPATCH", "evt": "READY" }))
                .expect("encode ready");
            write_ipc_packet(&mut writer, OP_FRAME, &ready)
                .await
                .expect("send ready");

            let (op, payload) = read_ipc_packet(&mut reader)
                .await
                .expect("read SET_ACTIVITY");
            assert_eq!(op, OP_FRAME);
            let set_cmd: Value = serde_json::from_slice(&payload).expect("parse set cmd");
            assert_eq!(set_cmd["cmd"], "SET_ACTIVITY");
            assert!(set_cmd["args"]["activity"]["timestamps"]["start"].is_u64());
            let nonce = set_cmd["nonce"].as_str().expect("nonce").to_owned();

            let ack = serde_json::to_vec(&json!({ "cmd": "SET_ACTIVITY", "nonce": nonce }))
                .expect("encode ack");
            write_ipc_packet(&mut writer, OP_FRAME, &ack)
                .await
                .expect("send ack");

            write_ipc_packet(&mut writer, OP_PING, b"ping-1")
                .await
                .expect("send ping");
            let (pong_op, pong_payload) = read_ipc_packet(&mut reader).await.expect("read pong");
            assert_eq!(pong_op, OP_PONG);
            assert_eq!(pong_payload, b"ping-1");

            let (clear_op, clear_payload) = read_ipc_packet(&mut reader).await.expect("read clear");
            assert_eq!(clear_op, OP_FRAME);
            let clear_cmd: Value = serde_json::from_slice(&clear_payload).expect("parse clear");
            assert_eq!(clear_cmd["cmd"], "SET_ACTIVITY");
            assert!(clear_cmd["args"].get("activity").is_none());
        });

        let app_id = DiscordAppId("1428172026623037490".to_owned());
        let mut mgr = RpcPresenceManager::new();
        mgr.ensure_active(&app_id, "Esoteric Ebb", Some(&sock_path))
            .await
            .expect("first ensure_active");
        // Second call with same active app ID should reuse the existing connection.
        mgr.ensure_active(&app_id, "Esoteric Ebb", Some(&sock_path))
            .await
            .expect("second ensure_active");
        // Yield briefly so the mock server's ping/pong exchanges cleanly before stop.
        tokio::time::sleep(Duration::from_millis(30)).await;
        mgr.stop().await;

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server timed out")
            .expect("server panicked");
        assert_eq!(accept_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handshake_close_returns_error() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sock_path = tmp.path().join("discord-ipc-0");
        let listener = UnixListener::bind(&sock_path).expect("bind mock discord ipc");

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept client");
            let (mut reader, mut writer) = tokio::io::split(stream);
            let _ = read_ipc_packet(&mut reader).await.expect("read handshake");
            let close =
                serde_json::to_vec(&json!({ "code": 4000, "message": "Invalid Client ID" }))
                    .expect("encode close");
            write_ipc_packet(&mut writer, OP_CLOSE, &close)
                .await
                .expect("send close");
        });

        let app_id = DiscordAppId("999999".to_owned());
        let mut mgr = RpcPresenceManager::new();
        let err = mgr
            .ensure_active(&app_id, "Bad Game", Some(&sock_path))
            .await
            .expect_err("handshake close must fail");
        assert!(err.to_string().contains("Invalid Client ID"));

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server timed out")
            .expect("server panicked");
    }
}
