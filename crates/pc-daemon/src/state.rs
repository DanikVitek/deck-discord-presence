use std::sync::Arc;
use std::time::{
    Duration,
    Instant,
};

use deck_discord_protocol::{
    DiscordAppId,
    OsKind,
    ServerMessage,
    auth,
};
use parking_lot::RwLock;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::sync::watch;

/// Maximum consecutive failed PIN attempts before closing a pairing window.
pub const MAX_PAIRING_ATTEMPTS: u32 = 5;

/// Snapshot of daemon state shared with the system tray, control socket, and Deck.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub pc_hostname: String,
    pub deck_connected: bool,
    pub deck_name: Option<String>,
    pub deck_game_name: Option<String>,
    pub matched_game: Option<String>,
    pub discord_app_id: Option<DiscordAppId>,
    pub stub_path: Option<String>,
    pub stub_running: bool,
    pub ipc_active_channels: u32,
    pub detectable_db_count: usize,
    pub pairing_pin: Option<String>,
    pub pairing_secs_left: u64,
    pub autostart_enabled: bool,
}

impl StatusSnapshot {
    /// Converts this PC snapshot into the wire [`ServerMessage::PcStatus`] payload.
    #[must_use]
    pub fn to_server_status(&self) -> ServerMessage {
        ServerMessage::PcStatus {
            matched_game: self.matched_game.clone(),
            discord_app_id: self.discord_app_id.clone(),
            stub_path: self.stub_path.clone(),
            stub_running: self.stub_running,
            ipc_active_channels: self.ipc_active_channels,
            detectable_db_count: self.detectable_db_count,
        }
    }
}

#[derive(Debug)]
struct PairingWindow {
    pin: String,
    expires_at: Instant,
    failed_attempts: u32,
}

#[derive(Debug)]
struct InnerState {
    snapshot: StatusSnapshot,
    pairing: Option<PairingWindow>,
    auth_token: String,
    pc_id: String,
    pc_os: OsKind,
    tcp_port: u16,
}

/// Thread-safe shared state coordinating the TCP server, discovery, control socket, and tray.
#[derive(Debug)]
pub struct DaemonState {
    inner: RwLock<InnerState>,
    tx: watch::Sender<StatusSnapshot>,
}

impl DaemonState {
    /// Creates a new shared daemon state and initial status watch channel.
    #[must_use]
    pub fn new(
        pc_id: String,
        pc_hostname: String,
        tcp_port: u16,
        auth_token: String,
        detectable_db_count: usize,
        autostart_enabled: bool,
    ) -> Arc<Self> {
        let snapshot = StatusSnapshot {
            pc_hostname,
            detectable_db_count,
            autostart_enabled,
            ..StatusSnapshot::default()
        };
        let (tx, _rx) = watch::channel(snapshot.clone());
        Arc::new(Self {
            inner: RwLock::new(InnerState {
                snapshot,
                pairing: None,
                auth_token,
                pc_id,
                pc_os: OsKind::current(),
                tcp_port,
            }),
            tx,
        })
    }

    /// Subscribes to live [`StatusSnapshot`] updates.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<StatusSnapshot> {
        self.tx.subscribe()
    }

    /// Returns a cloned snapshot with refreshed pairing timer info.
    #[must_use]
    pub fn snapshot(&self) -> StatusSnapshot {
        let mut inner = self.inner.write();
        Self::sync_pairing_fields(&mut inner);
        inner.snapshot.clone()
    }

    /// Returns `(pc_id, hostname, os, tcp_port, pairing_open)` for discovery/handshake.
    #[must_use]
    pub fn identity_and_pairing(&self) -> (String, String, OsKind, u16, bool) {
        let mut inner = self.inner.write();
        Self::sync_pairing_fields(&mut inner);
        (
            inner.pc_id.clone(),
            inner.snapshot.pc_hostname.clone(),
            inner.pc_os,
            inner.tcp_port,
            inner.pairing.is_some(),
        )
    }

    /// Returns the currently configured shared auth token.
    #[must_use]
    pub fn auth_token(&self) -> String {
        self.inner.read().auth_token.clone()
    }

    /// Opens a time-bounded 6-digit pairing window and returns the generated PIN.
    pub fn open_pairing_window(&self, duration: Duration) -> String {
        let pin = auth::generate_pairing_pin();
        let snapshot = {
            let mut inner = self.inner.write();
            inner.pairing = Some(PairingWindow {
                pin: pin.clone(),
                expires_at: Instant::now() + duration,
                failed_attempts: 0,
            });
            Self::sync_pairing_fields(&mut inner);
            inner.snapshot.clone()
        };
        let _ = self.tx.send(snapshot);
        pin
    }

    /// Verifies a pairing PIN against the active window, enforcing rate limits.
    pub fn verify_pairing_pin(&self, candidate: &str) -> Result<String, &'static str> {
        let (result, snapshot) = {
            let mut inner = self.inner.write();
            Self::sync_pairing_fields(&mut inner);
            let Some(ref mut window) = inner.pairing else {
                return Err("pairing window is not open on the PC");
            };
            if auth::verify_pin(&window.pin, candidate) {
                let token = inner.auth_token.clone();
                inner.pairing = None;
                Self::sync_pairing_fields(&mut inner);
                (Ok(token), inner.snapshot.clone())
            } else {
                window.failed_attempts += 1;
                if window.failed_attempts >= MAX_PAIRING_ATTEMPTS {
                    inner.pairing = None;
                    Self::sync_pairing_fields(&mut inner);
                    (
                        Err("too many failed PIN attempts; pairing window closed"),
                        inner.snapshot.clone(),
                    )
                } else {
                    (Err("invalid pairing PIN"), inner.snapshot.clone())
                }
            }
        };
        let _ = self.tx.send(snapshot);
        result
    }

    /// Applies a mutation to the status snapshot and notifies all watchers.
    pub fn update_snapshot(&self, f: impl FnOnce(&mut StatusSnapshot)) {
        let snapshot = {
            let mut inner = self.inner.write();
            f(&mut inner.snapshot);
            Self::sync_pairing_fields(&mut inner);
            inner.snapshot.clone()
        };
        let _ = self.tx.send(snapshot);
    }

    fn sync_pairing_fields(inner: &mut InnerState) {
        if let Some(ref window) = inner.pairing {
            if let Some(remaining) = window.expires_at.checked_duration_since(Instant::now()) {
                inner.snapshot.pairing_pin = Some(window.pin.clone());
                inner.snapshot.pairing_secs_left = remaining.as_secs();
                return;
            }
            inner.pairing = None;
        }
        inner.snapshot.pairing_pin = None;
        inner.snapshot.pairing_secs_left = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairing_window_verifies_and_rate_limits() {
        let state = DaemonState::new(
            "pc-1".to_owned(),
            "host".to_owned(),
            48721,
            "tok".to_owned(),
            10,
            false,
        );
        assert!(state.verify_pairing_pin("123456").is_err());

        let pin = state.open_pairing_window(Duration::from_secs(60));
        let wrong = if pin == "000000" { "111111" } else { "000000" };
        for _ in 0..(MAX_PAIRING_ATTEMPTS - 1) {
            assert_eq!(state.verify_pairing_pin(wrong), Err("invalid pairing PIN"));
        }
        assert!(state.verify_pairing_pin(wrong).is_err());
        // Window should now be closed even with the right PIN.
        assert!(state.verify_pairing_pin(&pin).is_err());

        let pin2 = state.open_pairing_window(Duration::from_secs(60));
        assert_eq!(state.verify_pairing_pin(&pin2), Ok("tok".to_owned()));
        assert!(state.snapshot().pairing_pin.is_none());
    }
}
