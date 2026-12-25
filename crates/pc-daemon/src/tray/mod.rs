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

#[cfg(all(unix, not(target_os = "macos")))]
use core::time::Duration;
use std::sync::Arc;

use deck_discord_protocol::PcPresenceState;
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
    if snapshot.pairing.is_some() {
        TrayIconKind::PairingOpen
    } else if let Some(ref session) = snapshot.deck_session {
        if session.presence.is_active() || session.deck_game_name.is_some() {
            TrayIconKind::GameActive
        } else {
            TrayIconKind::Connected
        }
    } else {
        TrayIconKind::Idle
    }
}

/// Formats the primary status label displayed at the top of the tray menu.
#[must_use]
pub fn format_status_line(snapshot: &StatusSnapshot) -> String {
    let Some(ref session) = snapshot.deck_session else {
        return "Deck: Waiting for connection".to_owned();
    };
    if let Some(game) = session.presence.matched_game_name() {
        format!("Deck: Connected — {game}")
    } else if let Some(ref game) = session.deck_game_name {
        format!("Deck: Playing {game} (unmatched)")
    } else {
        "Deck: Connected (Idle)".to_owned()
    }
}

/// Formats the secondary detail line describing active game relay and SDK IPC channels.
#[must_use]
pub fn format_detail_line(snapshot: &StatusSnapshot) -> String {
    let (activity, ipc_channels) = match snapshot.deck_session {
        Some(ref session) => {
            let label = match session.presence {
                PcPresenceState::Stub { .. } => "stub",
                PcPresenceState::RpcFallback { .. } => "RPC",
                PcPresenceState::PausedForSdkIpc { .. } => "SDK IPC",
                PcPresenceState::LaunchFailed { .. } => "failed",
                PcPresenceState::Unmatched => "unmatched",
                PcPresenceState::Idle => "idle",
            };
            (label, session.ipc_active_channels)
        }
        None => ("idle", 0),
    };
    format!(
        "Activity: {activity} | SDK IPC: {ipc_channels} | DB: {}",
        snapshot.detectable_db_count
    )
}

/// Formats a 6-digit ASCII PIN as `XXX-XXX` for easy reading in notifications and menus.
#[must_use]
pub fn format_pin(pin: &str) -> String {
    if pin.is_ascii() && pin.len() == 6 {
        format!("{}-{}", &pin[..3], &pin[3..])
    } else {
        pin.to_owned()
    }
}

/// Formats the pairing menu item label showing either the active countdown PIN or open prompt.
#[must_use]
pub fn format_pairing_label(snapshot: &StatusSnapshot) -> String {
    if let Some(ref pairing) = snapshot.pairing {
        format!(
            "Pairing PIN: {} ({}s left)",
            format_pin(&pairing.pin),
            pairing.secs_left
        )
    } else {
        "Open Pairing Window (5 min)".to_owned()
    }
}

fn build_pin_notification(pin: &str, minutes: u64) -> notify_rust::Notification {
    let body = format!(
        "Enter PIN {} on your Steam Deck (expires in {minutes} min).",
        format_pin(pin)
    );
    let mut notification = notify_rust::Notification::new();
    notification
        .appname("Deck Discord Presence")
        .summary("Steam Deck Discord Relay — Pairing Open")
        .body(&body);
    notification
}

/// Best-effort desktop notification showing the newly opened pairing PIN.
pub async fn send_pin_notification(pin: &str, minutes: u64) {
    let notification = build_pin_notification(pin, minutes);
    cfg_select! {
        all(unix, not(target_os = "macos")) => {
            match tokio::time::timeout(Duration::from_secs(5), notification.show_async()).await {
                Ok(Ok(_handle)) => {}
                Ok(Err(err)) => {
                    warn!(error = %err, "failed to show desktop pairing notification");
                }
                Err(_) => {
                    warn!("timed out showing desktop pairing notification");
                }
            }
        }
        _ => match tokio::task::spawn_blocking(move || notification.show()).await {
            Ok(Ok(_handle)) => {}
            Ok(Err(err)) => {
                warn!(error = %err, "failed to show desktop pairing notification");
            }
            Err(err) => {
                warn!(error = %err, "desktop notification task failed");
            }
        },
    }
}

/// Spawns the platform system tray icon if supported and a desktop session is available.
///
/// Failures (e.g., running headless over SSH) are logged as warnings and never abort the daemon.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_pin_notification_contents() {
        let notification = build_pin_notification("045065", 5);
        assert_eq!(notification.appname, "Deck Discord Presence");
        assert_eq!(
            notification.summary,
            "Steam Deck Discord Relay — Pairing Open"
        );
        assert_eq!(
            notification.body,
            "Enter PIN 045-065 on your Steam Deck (expires in 5 min)."
        );
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[tokio::test]
    async fn show_async_does_not_panic_inside_tokio_runtime() {
        let notification = build_pin_notification("045065", 5);
        let res = tokio::time::timeout(
            Duration::from_secs(5),
            notification.show_async_at_bus("deck_discord_test_nonexistent"),
        )
        .await;
        assert!(matches!(res, Ok(Err(_))));
    }
}
