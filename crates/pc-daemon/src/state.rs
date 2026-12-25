use core::fmt;
use core::sync::atomic::{
    AtomicU64,
    Ordering,
};
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use deck_discord_protocol::{
    AuthToken,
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
use thiserror::Error;
use tokio::sync::watch;

/// Maximum consecutive failed PIN attempts before closing a pairing window.
pub const MAX_PAIRING_ATTEMPTS: u32 = 5;

/// Errors returned by [`DaemonState::verify_pairing_pin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PairingError {
    /// No active pairing window is open or the previous window expired.
    #[error("pairing window is not open on the PC")]
    NotOpen,
    /// Submitted PIN did not match the active pairing PIN.
    #[error("invalid pairing PIN")]
    InvalidPin,
    /// Pairing window was closed after reaching [`MAX_PAIRING_ATTEMPTS`].
    #[error("too many failed PIN attempts; pairing window closed")]
    TooManyAttempts,
}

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

struct PairingWindow {
    pin: String,
    expires_at: Instant,
    failed_attempts: u32,
}

impl fmt::Debug for PairingWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PairingWindow")
            .field("pin", &"[redacted]")
            .field("expires_at", &self.expires_at)
            .field("failed_attempts", &self.failed_attempts)
            .finish()
    }
}

/// Thread-safe shared state coordinating the TCP server, discovery, control socket, and tray.
#[derive(Debug)]
pub struct DaemonState {
    pc_id: String,
    pc_hostname: String,
    pc_os: OsKind,
    tcp_port: u16,
    auth_token: AuthToken,
    pairing: Mutex<Option<PairingWindow>>,
    db_generation: AtomicU64,
    tx: watch::Sender<StatusSnapshot>,
}

impl DaemonState {
    /// Creates a new shared daemon state and initial status watch channel.
    #[must_use]
    pub fn new(
        pc_id: String,
        pc_hostname: String,
        tcp_port: u16,
        auth_token: AuthToken,
        detectable_db_count: usize,
        autostart_enabled: bool,
    ) -> Arc<Self> {
        let snapshot = StatusSnapshot {
            pc_hostname: pc_hostname.clone(),
            detectable_db_count,
            autostart_enabled,
            ..StatusSnapshot::default()
        };
        let (tx, _rx) = watch::channel(snapshot);
        Arc::new(Self {
            pc_id,
            pc_hostname,
            pc_os: OsKind::current(),
            tcp_port,
            auth_token,
            pairing: Mutex::new(None),
            db_generation: AtomicU64::new(0),
            tx,
        })
    }

    /// Subscribes to live [`StatusSnapshot`] updates.
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<StatusSnapshot> {
        self.tx.subscribe()
    }

    /// Borrows the current [`StatusSnapshot`] without cloning it.
    ///
    /// Callers must drop the returned [`watch::Ref`] before mutating [`DaemonState`] or locking
    /// internal state.
    #[must_use]
    pub fn borrow_snapshot(&self) -> watch::Ref<'_, StatusSnapshot> {
        self.tx.borrow()
    }

    /// Returns a cloned snapshot without acquiring the pairing mutex.
    #[must_use]
    pub fn snapshot(&self) -> StatusSnapshot {
        self.tx.borrow().clone()
    }

    /// Returns the wire [`PcStatusSnapshot`] without cloning the full [`StatusSnapshot`].
    #[must_use]
    pub fn pc_status(&self) -> PcStatusSnapshot {
        self.tx.borrow().to_pc_status()
    }

    /// Returns the monotonic generation bumped whenever the detectable DB count is refreshed.
    #[must_use]
    pub fn db_generation(&self) -> u64 {
        self.db_generation.load(Ordering::Acquire)
    }

    /// Records the refreshed detectable DB entry count and advances [`Self::db_generation`].
    pub fn set_detectable_db_count(&self, count: usize) {
        self.db_generation.fetch_add(1, Ordering::Release);
        self.update_snapshot(|s| {
            if s.detectable_db_count == count {
                false
            } else {
                s.detectable_db_count = count;
                true
            }
        });
    }

    /// Returns identity and live pairing-window status for discovery and handshake.
    #[must_use]
    pub fn identity_and_pairing(&self) -> DaemonIdentity {
        let mut pairing = self.pairing.lock();
        self.tx
            .send_if_modified(|snap| sync_pairing_fields(&mut pairing, &mut snap.pairing));
        let pairing_open = pairing.is_some();
        drop(pairing);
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
    /// Preserves any warm [`DeckSessionSnapshot::deck_game_name`] and
    /// [`DeckSessionSnapshot::presence`] carried over across a reconnect while resetting
    /// [`DeckSessionSnapshot::ipc_active_channels`] to `0`.
    pub fn set_deck_connected(&self, deck_name: String) {
        self.update_snapshot(|s| {
            if let Some(ref mut session) = s.deck_session {
                let changed = session.deck_name != deck_name || session.ipc_active_channels != 0;
                if changed {
                    session.deck_name = deck_name;
                    session.ipc_active_channels = 0;
                }
                changed
            } else {
                s.deck_session = Some(DeckSessionSnapshot {
                    deck_name,
                    deck_game_name: None,
                    presence: PcPresenceState::Idle,
                    ipc_active_channels: 0,
                });
                true
            }
        });
    }

    /// Clears the active Steam Deck session snapshot.
    pub fn clear_deck_session(&self) {
        self.update_snapshot(|s| s.deck_session.take().is_some());
    }

    /// Mutates the active [`DeckSessionSnapshot`] if connected, publishing only when `f` returns
    /// `true`.
    pub fn update_deck_session(&self, f: impl FnOnce(&mut DeckSessionSnapshot) -> bool) {
        self.update_snapshot(|s| s.deck_session.as_mut().is_some_and(f));
    }

    /// Refreshes pairing countdown fields and notifies subscribers only when changed.
    pub fn refresh_pairing_countdown(&self) {
        let mut pairing = self.pairing.lock();
        self.tx
            .send_if_modified(|snap| sync_pairing_fields(&mut pairing, &mut snap.pairing));
    }

    /// Returns the currently configured shared auth token without locking.
    #[must_use]
    pub const fn auth_token(&self) -> &AuthToken {
        &self.auth_token
    }

    /// Opens a time-bounded 6-digit pairing window and returns the generated PIN.
    pub fn open_pairing_window(&self, duration: Duration) -> String {
        let pin = auth::generate_pairing_pin();
        let mut pairing = self.pairing.lock();
        *pairing = Some(PairingWindow {
            pin: pin.clone(),
            expires_at: Instant::now() + duration,
            failed_attempts: 0,
        });
        self.tx
            .send_if_modified(|snap| sync_pairing_fields(&mut pairing, &mut snap.pairing));
        drop(pairing);
        pin
    }

    /// Verifies a pairing PIN against the active window, enforcing rate limits.
    pub fn verify_pairing_pin(&self, candidate: &str) -> Result<AuthToken, PairingError> {
        let mut pairing = self.pairing.lock();
        let mut result = Err(PairingError::NotOpen);
        self.tx.send_if_modified(|snap| {
            let mut changed = sync_pairing_fields(&mut pairing, &mut snap.pairing);
            let Some(ref mut window) = *pairing else {
                return changed;
            };
            if auth::verify_pin(&window.pin, candidate) {
                *pairing = None;
                result = Ok(self.auth_token.clone());
                changed |= sync_pairing_fields(&mut pairing, &mut snap.pairing);
            } else {
                window.failed_attempts += 1;
                if window.failed_attempts >= MAX_PAIRING_ATTEMPTS {
                    *pairing = None;
                    result = Err(PairingError::TooManyAttempts);
                    changed |= sync_pairing_fields(&mut pairing, &mut snap.pairing);
                } else {
                    result = Err(PairingError::InvalidPin);
                }
            }
            changed
        });
        drop(pairing);
        result
    }

    /// Applies a mutation to the status snapshot and notifies watchers only when `f` or pairing
    /// state changed.
    pub fn update_snapshot(&self, f: impl FnOnce(&mut StatusSnapshot) -> bool) {
        let mut pairing = self.pairing.lock();
        self.tx.send_if_modified(|snap| {
            let mutated = f(snap);
            let pairing_changed = sync_pairing_fields(&mut pairing, &mut snap.pairing);
            mutated || pairing_changed
        });
    }
}

fn sync_pairing_fields(
    pairing: &mut Option<PairingWindow>,
    snap_pairing: &mut Option<PairingStatus>,
) -> bool {
    if let Some(ref window) = *pairing {
        if let Some(remaining) = window.expires_at.checked_duration_since(Instant::now()) {
            let secs_left = remaining.as_secs();
            if let Some(ref mut current) = *snap_pairing
                && current.pin == window.pin
            {
                if current.secs_left == secs_left {
                    return false;
                }
                current.secs_left = secs_left;
                return true;
            }
            *snap_pairing = Some(PairingStatus {
                pin: window.pin.clone(),
                secs_left,
            });
            return true;
        }
        *pairing = None;
    }
    snap_pairing.take().is_some()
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
            AuthToken::from("tok"),
            10,
            false,
        );
        assert_eq!(
            state.verify_pairing_pin("123456"),
            Err(PairingError::NotOpen)
        );

        let pin = state.open_pairing_window(Duration::from_secs(60));
        let wrong = if pin == "000000" { "111111" } else { "000000" };
        for _ in 0..(MAX_PAIRING_ATTEMPTS - 1) {
            assert_eq!(
                state.verify_pairing_pin(wrong),
                Err(PairingError::InvalidPin)
            );
        }
        assert_eq!(
            state.verify_pairing_pin(wrong),
            Err(PairingError::TooManyAttempts)
        );
        // Window should now be closed even with the right PIN.
        assert_eq!(state.verify_pairing_pin(&pin), Err(PairingError::NotOpen));

        let pin2 = state.open_pairing_window(Duration::from_secs(60));
        assert_eq!(state.verify_pairing_pin(&pin2), Ok(AuthToken::from("tok")));
        assert!(state.snapshot().pairing.is_none());
    }

    #[test]
    fn refresh_pairing_countdown_broadcasts_expiry() {
        let state = DaemonState::new(
            "pc-1".to_owned(),
            "host".to_owned(),
            48721,
            AuthToken::from("tok"),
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
            AuthToken::from("tok"),
            10,
            false,
        );
        let mut rx = state.subscribe();
        state.set_deck_connected("Deck A".to_owned());
        assert!(rx.has_changed().expect("watch open"));
        let _ = rx.borrow_and_update();

        state.update_deck_session(|session| {
            if session.ipc_active_channels == 0 {
                false
            } else {
                session.ipc_active_channels = 0;
                true
            }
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
