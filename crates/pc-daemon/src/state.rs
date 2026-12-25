use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use deck_discord_protocol::{
    OsKind,
    PcPresenceState,
    PcStatusSnapshot,
    ServerMessage,
    auth,
};
use parking_lot::Mutex;
use serde::{
    Deserialize,
    Serialize,
};
use tokio::sync::watch;

/// Maximum consecutive failed PIN attempts before closing a pairing window.
pub const MAX_PAIRING_ATTEMPTS: u32 = 5;

/// PC daemon identity and current pairing window status for discovery and handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonIdentity {
    pub pc_id: String,
    pub hostname: String,
    pub os: OsKind,
    pub tcp_port: u16,
    pub pairing_open: bool,
}

/// Active temporary pairing window information surfaced in status snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingStatus {
    pub pin: String,
    pub secs_left: u64,
}

/// Connected Steam Deck session state surfaced in [`StatusSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeckSessionSnapshot {
    pub deck_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deck_game_name: Option<String>,
    pub presence: PcPresenceState,
    pub ipc_active_channels: u32,
}

/// Snapshot of daemon state shared with the system tray, control socket, and Deck.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub pc_hostname: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deck_session: Option<DeckSessionSnapshot>,
    pub detectable_db_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pairing: Option<PairingStatus>,
    pub autostart_enabled: bool,
}

impl StatusSnapshot {
    /// Converts this PC snapshot into the wire [`PcStatusSnapshot`] payload.
    #[must_use]
    pub fn to_pc_status(&self) -> PcStatusSnapshot {
        let (presence, ipc_active_channels) = match self.deck_session {
            Some(ref session) => (session.presence.clone(), session.ipc_active_channels),
            None => (PcPresenceState::Idle, 0),
        };
        PcStatusSnapshot {
            presence,
            ipc_active_channels,
            detectable_db_count: self.detectable_db_count,
        }
    }

    /// Converts this PC snapshot into the wire [`ServerMessage::PcStatus`] payload.
    #[must_use]
    pub fn to_server_status(&self) -> ServerMessage {
        ServerMessage::PcStatus(self.to_pc_status())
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
}

/// Thread-safe shared state coordinating the TCP server, discovery, control socket, and tray.
#[derive(Debug)]
pub struct DaemonState {
    pc_id: String,
    pc_hostname: String,
    pc_os: OsKind,
    tcp_port: u16,
    auth_token: String,
    inner: Mutex<InnerState>,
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
            pc_hostname: pc_hostname.clone(),
            detectable_db_count,
            autostart_enabled,
            ..StatusSnapshot::default()
        };
        let (tx, _rx) = watch::channel(snapshot.clone());
        Arc::new(Self {
            pc_id,
            pc_hostname,
            pc_os: OsKind::current(),
            tcp_port,
            auth_token,
            inner: Mutex::new(InnerState {
                snapshot,
                pairing: None,
            }),
            tx,
        })
    }

    /// Subscribes to live [`StatusSnapshot`] updates.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<StatusSnapshot> {
        self.tx.subscribe()
    }

    /// Returns a cloned snapshot without acquiring the state mutex.
    #[must_use]
    pub fn snapshot(&self) -> StatusSnapshot {
        self.tx.borrow().clone()
    }

    /// Returns identity and live pairing-window status for discovery and handshake.
    #[must_use]
    pub fn identity_and_pairing(&self) -> DaemonIdentity {
        let (pairing_open, changed_snapshot) = {
            let mut inner = self.inner.lock();
            let before = inner.snapshot.pairing.clone();
            Self::sync_pairing_fields(&mut inner);
            let changed = (inner.snapshot.pairing != before).then(|| inner.snapshot.clone());
            (inner.pairing.is_some(), changed)
        };
        if let Some(snapshot) = changed_snapshot {
            self.publish(snapshot);
        }
        DaemonIdentity {
            pc_id: self.pc_id.clone(),
            hostname: self.pc_hostname.clone(),
            os: self.pc_os,
            tcp_port: self.tcp_port,
            pairing_open,
        }
    }

    /// Marks the single active Steam Deck session as connected.
    ///
    /// Preserves any warm `deck_game_name` and `presence` carried over across a reconnect while
    /// resetting `ipc_active_channels` to `0`.
    pub fn set_deck_connected(&self, deck_name: String) {
        self.update_snapshot(|s| match s.deck_session {
            Some(ref mut session) => {
                session.deck_name = deck_name;
                session.ipc_active_channels = 0;
            }
            None => {
                s.deck_session = Some(DeckSessionSnapshot {
                    deck_name,
                    deck_game_name: None,
                    presence: PcPresenceState::Idle,
                    ipc_active_channels: 0,
                });
            }
        });
    }

    /// Clears the active Steam Deck session snapshot.
    pub fn clear_deck_session(&self) {
        self.update_snapshot(|s| {
            s.deck_session = None;
        });
    }

    /// Mutates the active [`DeckSessionSnapshot`] if connected, publishing only on change.
    pub fn update_deck_session(&self, f: impl FnOnce(&mut DeckSessionSnapshot)) {
        self.update_snapshot(|s| {
            if let Some(ref mut session) = s.deck_session {
                f(session);
            }
        });
    }

    /// Refreshes pairing countdown fields and notifies subscribers only when changed.
    pub fn refresh_pairing_countdown(&self) {
        let maybe_snapshot = {
            let mut inner = self.inner.lock();
            let had_pairing = inner.pairing.is_some() || inner.snapshot.pairing.is_some();
            Self::sync_pairing_fields(&mut inner);
            had_pairing.then(|| inner.snapshot.clone())
        };
        if let Some(snapshot) = maybe_snapshot {
            self.publish(snapshot);
        }
    }

    /// Returns the currently configured shared auth token without locking.
    #[must_use]
    pub fn auth_token(&self) -> &str {
        &self.auth_token
    }

    /// Opens a time-bounded 6-digit pairing window and returns the generated PIN.
    pub fn open_pairing_window(&self, duration: Duration) -> String {
        let pin = auth::generate_pairing_pin();
        let snapshot = {
            let mut inner = self.inner.lock();
            inner.pairing = Some(PairingWindow {
                pin: pin.clone(),
                expires_at: Instant::now() + duration,
                failed_attempts: 0,
            });
            Self::sync_pairing_fields(&mut inner);
            inner.snapshot.clone()
        };
        self.publish(snapshot);
        pin
    }

    /// Verifies a pairing PIN against the active window, enforcing rate limits.
    pub fn verify_pairing_pin(&self, candidate: &str) -> Result<String, &'static str> {
        let (result, snapshot) = {
            let mut inner = self.inner.lock();
            let had_pairing = inner.snapshot.pairing.is_some();
            Self::sync_pairing_fields(&mut inner);
            let Some(ref mut window) = inner.pairing else {
                let expired = had_pairing.then(|| inner.snapshot.clone());
                drop(inner);
                if let Some(snap) = expired {
                    self.publish(snap);
                }
                return Err("pairing window is not open on the PC");
            };
            if auth::verify_pin(&window.pin, candidate) {
                inner.pairing = None;
                Self::sync_pairing_fields(&mut inner);
                (Ok(self.auth_token.clone()), inner.snapshot.clone())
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
        self.publish(snapshot);
        result
    }

    /// Applies a mutation to the status snapshot and notifies watchers only if it changed.
    pub fn update_snapshot(&self, f: impl FnOnce(&mut StatusSnapshot)) {
        let snapshot = {
            let mut inner = self.inner.lock();
            f(&mut inner.snapshot);
            Self::sync_pairing_fields(&mut inner);
            inner.snapshot.clone()
        };
        self.publish(snapshot);
    }

    fn publish(&self, snapshot: StatusSnapshot) {
        self.tx.send_if_modified(|current| {
            if *current == snapshot {
                false
            } else {
                *current = snapshot;
                true
            }
        });
    }

    fn sync_pairing_fields(inner: &mut InnerState) {
        if let Some(ref window) = inner.pairing {
            if let Some(remaining) = window.expires_at.checked_duration_since(Instant::now()) {
                inner.snapshot.pairing = Some(PairingStatus {
                    pin: window.pin.clone(),
                    secs_left: remaining.as_secs(),
                });
                return;
            }
            inner.pairing = None;
        }
        inner.snapshot.pairing = None;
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
        assert!(state.snapshot().pairing.is_none());
    }

    #[test]
    fn refresh_pairing_countdown_broadcasts_expiry() {
        let state = DaemonState::new(
            "pc-1".to_owned(),
            "host".to_owned(),
            48721,
            "tok".to_owned(),
            10,
            false,
        );
        let mut rx = state.subscribe();
        let _ = state.open_pairing_window(Duration::from_millis(40));
        assert!(rx.borrow_and_update().pairing.is_some());

        std::thread::sleep(Duration::from_millis(60));
        state.refresh_pairing_countdown();
        assert!(rx.has_changed().expect("watch open"));
        let expired = rx.borrow_and_update().clone();
        assert!(expired.pairing.is_none());
    }

    #[test]
    fn update_snapshot_suppresses_unchanged_notifications() {
        let state = DaemonState::new(
            "pc-1".to_owned(),
            "host".to_owned(),
            48721,
            "tok".to_owned(),
            10,
            false,
        );
        let mut rx = state.subscribe();
        state.set_deck_connected("Deck A".to_owned());
        assert!(rx.has_changed().expect("watch open"));
        let _ = rx.borrow_and_update();

        state.update_deck_session(|session| {
            session.ipc_active_channels = 0;
        });
        assert!(!rx.has_changed().expect("watch open"));

        state.set_deck_connected("Deck B".to_owned());
        assert!(rx.has_changed().expect("watch open"));
        assert_eq!(
            rx.borrow_and_update()
                .deck_session
                .as_ref()
                .map(|s| s.deck_name.as_str()),
            Some("Deck B")
        );

        state.clear_deck_session();
        assert!(state.snapshot().deck_session.is_none());
    }
}
