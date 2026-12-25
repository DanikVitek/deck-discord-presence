use core::time::Duration;
use core::{
    fmt,
    mem,
};
use std::path::Path;
use std::process;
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
use serde::Serialize;
use serde_json::Value;
use tokio::io::{
    AsyncRead,
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time;
use tokio_util::sync::CancellationToken;
use tracing::{
    debug,
    info,
};

use crate::discord_ipc::LocalDiscordIpc;
use crate::err_chain;

const OP_HANDSHAKE: u32 = 0;
const OP_FRAME: u32 = 1;
const OP_CLOSE: u32 = 2;
const OP_PING: u32 = 3;
const OP_PONG: u32 = 4;

const MAX_RPC_FRAME_LEN: usize = 1024 * 1024;
const RPC_IO_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_TIMEOUT: Duration = Duration::from_millis(250);

/// Lifecycle events emitted by background fallback RPC tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcEvent {
    Active {
        generation: u64,
        game_name: String,
        discord_app_id: DiscordAppId,
    },
    Failed {
        generation: u64,
        game_name: String,
        discord_app_id: DiscordAppId,
        error: String,
    },
    Closed {
        generation: u64,
        game_name: String,
        discord_app_id: DiscordAppId,
    },
}

/// Immediate result of calling [`RpcPresenceManager::ensure_active`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnsureOutcome {
    AlreadyActive,
    Connecting,
}

#[derive(Debug)]
struct RpcTask {
    generation: u64,
    discord_app_id: DiscordAppId,
    game_name: Arc<str>,
    started_at: u64,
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
    Connecting(RpcTask),
    Active(RpcTask),
}

/// Manages a fallback Discord local IPC `SET_ACTIVITY` connection for detectable games
/// that have no executable entries in Discord's catalog.
#[derive(Debug)]
pub struct RpcPresenceManager {
    state: RpcState,
    events_tx: mpsc::Sender<RpcEvent>,
    next_generation: u64,
    next_nonce_seq: u64,
}

impl RpcPresenceManager {
    /// Creates a new idle [`RpcPresenceManager`] and its lifecycle event receiver.
    #[must_use]
    pub fn new() -> (Self, mpsc::Receiver<RpcEvent>) {
        let (events_tx, events_rx) = mpsc::channel(16);
        let manager = Self {
            state: RpcState::Idle,
            events_tx,
            next_generation: 1,
            next_nonce_seq: 1,
        };
        (manager, events_rx)
    }

    /// Ensures fallback Rich Presence is connecting or active on local Discord IPC for `app_id`.
    ///
    /// Never blocks the caller on Discord IPC I/O; completion and failures are reported via
    /// [`RpcEvent`] messages and applied with [`Self::handle_event`].
    pub async fn ensure_active(
        &mut self,
        app_id: &DiscordAppId,
        game_name: &str,
        discord_ipc_override: Option<&Path>,
    ) -> EnsureOutcome {
        match self.state {
            RpcState::Active(ref task)
                if task.discord_app_id == *app_id && !task.task.is_finished() =>
            {
                return EnsureOutcome::AlreadyActive;
            }
            RpcState::Connecting(ref task)
                if task.discord_app_id == *app_id && !task.task.is_finished() =>
            {
                return EnsureOutcome::Connecting;
            }
            _ => {}
        }

        let started_at = self.pause_and_reuse_start(app_id).await;
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);

        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let events_tx = self.events_tx.clone();
        let task_app_id = app_id.clone();
        let task_game_name: Arc<str> = Arc::from(game_name);
        let stored_game_name = Arc::clone(&task_game_name);
        let override_path = discord_ipc_override.map(Path::to_path_buf);
        let set_nonce = format_nonce(self.alloc_nonce_seq());
        let clear_seq = self.alloc_nonce_seq();

        let task = tokio::spawn(async move {
            let connect_res = tokio::select! {
                () = task_cancel.cancelled() => return,
                res = connect_and_set_activity(
                    &task_app_id,
                    started_at,
                    override_path.as_deref(),
                    &set_nonce,
                ) => res,
            };

            let (reader, writer) = match connect_res {
                Ok(pair) => pair,
                Err(err) => {
                    if !task_cancel.is_cancelled() {
                        let _ = events_tx
                            .send(RpcEvent::Failed {
                                generation,
                                game_name: task_game_name.to_string(),
                                discord_app_id: task_app_id,
                                error: format!("{err:#}"),
                            })
                            .await;
                    }
                    return;
                }
            };

            if task_cancel.is_cancelled() {
                return;
            }

            let _ = events_tx
                .send(RpcEvent::Active {
                    generation,
                    game_name: task_game_name.to_string(),
                    discord_app_id: task_app_id.clone(),
                })
                .await;

            info!(
                game = %task_game_name,
                discord_app_id = %task_app_id,
                "started fallback Discord IPC activity"
            );

            run_rpc_loop(reader, writer, task_cancel.clone(), clear_seq).await;

            if !task_cancel.is_cancelled() {
                let _ = events_tx
                    .send(RpcEvent::Closed {
                        generation,
                        game_name: task_game_name.to_string(),
                        discord_app_id: task_app_id,
                    })
                    .await;
            }
        });

        self.state = RpcState::Connecting(RpcTask {
            generation,
            discord_app_id: app_id.clone(),
            game_name: stored_game_name,
            started_at,
            cancel,
            task,
        });
        EnsureOutcome::Connecting
    }

    /// Applies an [`RpcEvent`] from a background RPC task.
    ///
    /// Returns `true` when the event matches the current active generation and mutated state.
    pub fn handle_event(&mut self, event: &RpcEvent) -> bool {
        match event {
            RpcEvent::Active { generation, .. } => {
                if matches!(self.state, RpcState::Connecting(ref t) if t.generation == *generation)
                    && let RpcState::Connecting(task) = mem::take(&mut self.state)
                {
                    self.state = RpcState::Active(task);
                    return true;
                }
                false
            }
            RpcEvent::Failed { generation, .. } | RpcEvent::Closed { generation, .. } => {
                let matches = match self.state {
                    RpcState::Connecting(ref t) | RpcState::Active(ref t) => {
                        t.generation == *generation
                    }
                    RpcState::Idle | RpcState::Paused { .. } => false,
                };
                if !matches {
                    return false;
                }
                let prev = mem::take(&mut self.state);
                if let RpcState::Connecting(task) | RpcState::Active(task) = prev {
                    self.state = RpcState::Paused {
                        discord_app_id: task.discord_app_id,
                        started_at: task.started_at,
                    };
                }
                true
            }
        }
    }

    /// Pauses the fallback RPC activity because the game opened its own Discord SDK IPC channel.
    ///
    /// Keeps the original start timestamp intact so elapsed time stays continuous if fallback
    /// resumes.
    pub async fn pause_for_sdk_ipc(&mut self) {
        match mem::take(&mut self.state) {
            RpcState::Connecting(task) | RpcState::Active(task) => {
                let started_at = task.started_at;
                let discord_app_id = stop_task(task).await;
                self.state = RpcState::Paused {
                    discord_app_id,
                    started_at,
                };
            }
            other => self.state = other,
        }
    }

    /// Returns whether a fallback RPC task is currently connecting or active.
    #[must_use]
    pub fn is_active_or_connecting(&self) -> bool {
        matches!(
            self.state,
            RpcState::Active(ref task) | RpcState::Connecting(ref task) if !task.task.is_finished()
        )
    }

    /// Returns whether fallback RPC is currently paused for an open SDK IPC channel.
    #[must_use]
    pub const fn is_paused(&self) -> bool {
        matches!(self.state, RpcState::Paused { .. })
    }

    /// Stops any active or connecting fallback RPC task and forgets the start timestamp.
    pub async fn stop(&mut self) {
        if let RpcState::Connecting(task) | RpcState::Active(task) = mem::take(&mut self.state) {
            stop_task(task).await;
        }
    }

    const fn alloc_nonce_seq(&mut self) -> u64 {
        let seq = self.next_nonce_seq;
        self.next_nonce_seq = self.next_nonce_seq.wrapping_add(1);
        seq
    }

    async fn pause_and_reuse_start(&mut self, app_id: &DiscordAppId) -> u64 {
        match mem::take(&mut self.state) {
            RpcState::Connecting(task) | RpcState::Active(task) => {
                let ts = if task.discord_app_id == *app_id {
                    task.started_at
                } else {
                    now_unix_secs()
                };
                let _ = stop_task(task).await;
                ts
            }
            RpcState::Paused {
                discord_app_id,
                started_at,
            } if discord_app_id == *app_id => started_at,
            RpcState::Idle | RpcState::Paused { .. } => now_unix_secs(),
        }
    }
}

#[derive(Serialize)]
struct HandshakePayload<'a> {
    v: u32,
    client_id: &'a str,
}

#[derive(Serialize)]
struct ActivityTimestamps {
    start: u64,
}

#[derive(Serialize)]
struct ActivityPayload {
    timestamps: ActivityTimestamps,
}

#[derive(Serialize)]
struct SetActivityArgs {
    pid: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    activity: Option<ActivityPayload>,
}

#[derive(Serialize)]
struct SetActivityRequest<'a> {
    cmd: &'static str,
    args: SetActivityArgs,
    nonce: &'a str,
}

fn format_nonce(seq: u64) -> String {
    format!("deck-discord-{seq}")
}

async fn stop_task(task: RpcTask) -> DiscordAppId {
    task.cancel.cancel();
    let _ = time::timeout(STOP_TIMEOUT, task.task).await;
    info!(
        game = %task.game_name,
        discord_app_id = %task.discord_app_id,
        "stopped fallback Discord IPC activity"
    );
    task.discord_app_id
}

async fn connect_and_set_activity(
    app_id: &DiscordAppId,
    started_at: u64,
    discord_ipc_override: Option<&Path>,
    set_nonce: &str,
) -> Result<(
    impl AsyncRead + Unpin + Send + 'static,
    impl AsyncWrite + Unpin + Send + 'static,
)> {
    let ipc = LocalDiscordIpc::connect(discord_ipc_override).await?;
    let (mut reader, mut writer) = ipc.into_split();

    let handshake_payload = serde_json::to_vec(&HandshakePayload {
        v: 1,
        client_id: app_id.as_str(),
    })
    .context("failed to encode Discord IPC handshake")?;
    time::timeout(
        RPC_IO_TIMEOUT,
        write_ipc_packet(&mut writer, OP_HANDSHAKE, &handshake_payload),
    )
    .await
    .context("timed out sending Discord IPC handshake")??;

    await_handshake_ready(&mut reader, &mut writer).await?;

    let set_payload = serde_json::to_vec(&SetActivityRequest {
        cmd: "SET_ACTIVITY",
        args: SetActivityArgs {
            pid: process::id(),
            activity: Some(ActivityPayload {
                timestamps: ActivityTimestamps { start: started_at },
            }),
        },
        nonce: set_nonce,
    })
    .context("failed to encode Discord IPC SET_ACTIVITY")?;
    time::timeout(
        RPC_IO_TIMEOUT,
        write_ipc_packet(&mut writer, OP_FRAME, &set_payload),
    )
    .await
    .context("timed out sending Discord IPC SET_ACTIVITY")??;

    await_nonce_reply(&mut reader, &mut writer, set_nonce).await?;
    Ok((reader, writer))
}

async fn await_handshake_ready<R, W>(reader: &mut R, writer: &mut W) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    time::timeout(RPC_IO_TIMEOUT, async {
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
    time::timeout(RPC_IO_TIMEOUT, async {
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

async fn run_rpc_loop<R, W>(mut reader: R, mut writer: W, cancel: CancellationToken, clear_seq: u64)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                let clear_nonce = format_nonce(clear_seq);
                if let Ok(payload) = serde_json::to_vec(&SetActivityRequest {
                    cmd: "SET_ACTIVITY",
                    args: SetActivityArgs {
                        pid: process::id(),
                        activity: None,
                    },
                    nonce: &clear_nonce,
                }) {
                    let _ = time::timeout(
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
                        debug!(error = %err_chain(&err), "Discord IPC fallback RPC reader exited");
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
    let [opcode_bytes, len_bytes] = header.as_chunks::<4>().0 else {
        unreachable!("8-byte array always splits into two 4-byte chunks");
    };
    let opcode = u32::from_le_bytes(*opcode_bytes);
    let raw_len = u32::from_le_bytes(*len_bytes);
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

fn format_close_payload(payload: &[u8]) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| {
        if payload.is_empty() {
            return f.write_str("empty close payload");
        }
        for chunk in payload.utf8_chunks() {
            f.write_str(chunk.valid())?;
            if !chunk.invalid().is_empty() {
                f.write_str("\u{FFFD}")?;
            }
        }
        Ok(())
    })
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or_default(|d| d.as_secs())
}

#[cfg(all(test, unix))]
mod tests {
    use core::sync::atomic::{
        AtomicUsize,
        Ordering,
    };

    use serde_json::json;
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
        let (mut mgr, mut events_rx) = RpcPresenceManager::new();
        assert_eq!(
            mgr.ensure_active(&app_id, "Esoteric Ebb", Some(&sock_path))
                .await,
            EnsureOutcome::Connecting
        );
        let ev = tokio::time::timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .expect("rpc event timeout")
            .expect("rpc event");
        assert!(matches!(ev, RpcEvent::Active { .. }));
        assert!(mgr.handle_event(&ev));

        // Second call with same active app ID should reuse the existing connection.
        assert_eq!(
            mgr.ensure_active(&app_id, "Esoteric Ebb", Some(&sock_path))
                .await,
            EnsureOutcome::AlreadyActive
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        mgr.stop().await;

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server timed out")
            .expect("server panicked");
        assert_eq!(accept_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handshake_close_reports_failed_event() {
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
        let (mut mgr, mut events_rx) = RpcPresenceManager::new();
        assert_eq!(
            mgr.ensure_active(&app_id, "Bad Game", Some(&sock_path))
                .await,
            EnsureOutcome::Connecting
        );
        let ev = tokio::time::timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .expect("failed event timeout")
            .expect("failed event");
        assert!(
            matches!(ev, RpcEvent::Failed { error, .. } if error.contains("Invalid Client ID"))
        );

        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server timed out")
            .expect("server panicked");
    }

    #[tokio::test]
    async fn cancels_in_flight_connect_promptly() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let sock_path = tmp.path().join("discord-ipc-0");
        let listener = UnixListener::bind(&sock_path).expect("bind hanging mock discord ipc");
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.expect("accept");
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let app_id = DiscordAppId("555".to_owned());
        let (mut mgr, _events_rx) = RpcPresenceManager::new();
        assert_eq!(
            mgr.ensure_active(&app_id, "Hanging Game", Some(&sock_path))
                .await,
            EnsureOutcome::Connecting
        );
        tokio::time::timeout(Duration::from_millis(500), mgr.stop())
            .await
            .expect("stop should cancel hung connect promptly");
        server.abort();
    }

    #[test]
    fn formats_close_payload_for_empty_valid_and_invalid_utf8() {
        assert_eq!(format_close_payload(b"").to_string(), "empty close payload");
        assert_eq!(format_close_payload(b"bye").to_string(), "bye");
        assert_eq!(format_close_payload(b"hi\xff!").to_string(), "hi\u{FFFD}!");
    }
}
