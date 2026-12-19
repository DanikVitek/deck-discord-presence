//! Cross-platform system tray integration and desktop PIN notifications.

pub mod icon;
cfg_select! {
    target_os = "linux" => {
        mod linux;
    }
    target_os = "windows" => {
        mod windows;
    }
    _ => {}
}

use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::state::{
    DaemonState,
    StatusSnapshot,
};
use crate::tray::icon::TrayIconKind;

/// Actions emitted by the system tray menu to the daemon main loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayAction {
    OpenPairing,
    RefreshDb,
    ToggleAutostart,
    Quit,
}

/// Picks the tray icon color reflecting the current [`StatusSnapshot`].
#[must_use]
pub const fn icon_kind_for(snapshot: &StatusSnapshot) -> TrayIconKind {
    if snapshot.pairing_pin.is_some() {
        TrayIconKind::PairingOpen
    } else if snapshot.stub_running || snapshot.deck_game_name.is_some() {
        TrayIconKind::GameActive
    } else if snapshot.deck_connected {
        TrayIconKind::Connected
    } else {
        TrayIconKind::Idle
    }
}

/// Formats the primary status label displayed at the top of the tray menu.
#[must_use]
pub fn format_status_line(snapshot: &StatusSnapshot) -> String {
    if let Some(ref game) = snapshot.matched_game {
        format!("Deck: Connected — {game}")
    } else if let Some(ref game) = snapshot.deck_game_name {
        format!("Deck: Playing {game} (unmatched)")
    } else if snapshot.deck_connected {
        "Deck: Connected (Idle)".to_owned()
    } else {
        "Deck: Waiting for connection".to_owned()
    }
}

/// Formats the secondary detail line describing active stub and SDK IPC channels.
#[must_use]
pub fn format_detail_line(snapshot: &StatusSnapshot) -> String {
    let stub = if snapshot.stub_running {
        "active"
    } else {
        "idle"
    };
    format!(
        "Stub: {stub} | SDK IPC: {} | DB: {}",
        snapshot.ipc_active_channels, snapshot.detectable_db_count
    )
}

/// Formats a 6-digit PIN as `XXX-XXX` for easy reading in notifications and menus.
#[must_use]
pub fn format_pin(pin: &str) -> String {
    if pin.len() == 6 {
        format!("{}-{}", &pin[..3], &pin[3..])
    } else {
        pin.to_owned()
    }
}

/// Formats the pairing menu item label showing either the active countdown PIN or open prompt.
#[must_use]
pub fn format_pairing_label(snapshot: &StatusSnapshot) -> String {
    if let Some(ref pin) = snapshot.pairing_pin {
        format!(
            "Pairing PIN: {} ({}s left)",
            format_pin(pin),
            snapshot.pairing_secs_left
        )
    } else {
        "Open Pairing Window (5 min)".to_owned()
    }
}

/// Best-effort desktop notification showing the newly opened pairing PIN.
pub fn send_pin_notification(pin: &str, minutes: u64) {
    let body = format!(
        "Enter PIN {} on your Steam Deck (expires in {minutes} min).",
        format_pin(pin)
    );
    if let Err(err) = notify_rust::Notification::new()
        .summary("Steam Deck Discord Relay — Pairing Open")
        .body(&body)
        .show()
    {
        warn!(error = %err, "failed to show desktop pairing notification");
    }
}

/// Spawns the platform system tray icon if supported and a desktop session is available.
///
/// Failures (e.g., running headless over SSH) are logged as warnings and never abort the daemon.
#[cfg_attr(
    not(target_os = "linux"),
    expect(
        clippy::unused_async,
        reason = "Linux tray backend requires async D-Bus initialization"
    )
)]
pub async fn spawn_tray(
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) {
    cfg_select! {
        target_os = "linux" => {
            if let Err(err) = linux::spawn(state, actions_tx, shutdown).await {
                warn!(error = %err, "system tray unavailable; continuing headless");
            }
        }
        target_os = "windows" => {
            if let Err(err) = windows::spawn(&state, actions_tx, shutdown) {
                warn!(error = %err, "system tray unavailable; continuing headless");
            }
        }
        _ => {
            let _ = (state, actions_tx, shutdown);
        }
    }
}
