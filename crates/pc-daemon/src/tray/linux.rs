use std::sync::Arc;

use anyhow::{
    Result,
    anyhow,
};
use ksni::TrayMethods;
use ksni::menu::{
    CheckmarkItem,
    MenuItem,
    StandardItem,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::state::{
    DaemonState,
    StatusSnapshot,
};
use crate::tray::icon::argb_icon;
use crate::tray::{
    TrayAction,
    format_detail_line,
    format_pin,
    format_status_line,
    icon_kind_for,
};

#[derive(Debug)]
struct RelayTray {
    snapshot: StatusSnapshot,
    actions_tx: mpsc::Sender<TrayAction>,
}

impl ksni::Tray for RelayTray {
    fn id(&self) -> String {
        "deck-discord-pc".to_owned()
    }

    fn title(&self) -> String {
        "Deck Discord Presence".to_owned()
    }

    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        vec![ksni::Icon {
            width: 32,
            height: 32,
            data: argb_icon(icon_kind_for(&self.snapshot)),
        }]
    }

    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip {
            title: format_status_line(&self.snapshot),
            description: format_detail_line(&self.snapshot),
            ..Default::default()
        }
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let pairing_label = if let Some(ref pin) = self.snapshot.pairing_pin {
            format!(
                "Pairing PIN: {} ({}s left)",
                format_pin(pin),
                self.snapshot.pairing_secs_left
            )
        } else {
            "Open Pairing Window (5 min)".to_owned()
        };

        let tx_pair = self.actions_tx.clone();
        let tx_refresh = self.actions_tx.clone();
        let tx_autostart = self.actions_tx.clone();
        let tx_quit = self.actions_tx.clone();

        vec![
            StandardItem {
                label: format_status_line(&self.snapshot),
                enabled: false,
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: format_detail_line(&self.snapshot),
                enabled: false,
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: pairing_label,
                activate: Box::new(move |_| {
                    let _ = tx_pair.try_send(TrayAction::OpenPairing);
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: "Refresh Discord Games DB".to_owned(),
                activate: Box::new(move |_| {
                    let _ = tx_refresh.try_send(TrayAction::RefreshDb);
                }),
                ..Default::default()
            }
            .into(),
            CheckmarkItem {
                label: "Auto-Start on Login".to_owned(),
                checked: self.snapshot.autostart_enabled,
                activate: Box::new(move |_| {
                    let _ = tx_autostart.try_send(TrayAction::ToggleAutostart);
                }),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: "Quit".to_owned(),
                activate: Box::new(move |_| {
                    let _ = tx_quit.try_send(TrayAction::Quit);
                }),
                ..Default::default()
            }
            .into(),
        ]
    }
}

pub async fn spawn(
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    let tray = RelayTray {
        snapshot: state.snapshot(),
        actions_tx,
    };
    let handle = tray
        .spawn()
        .await
        .map_err(|err| anyhow!("failed to register StatusNotifierItem tray: {err}"))?;

    let mut rx = state.subscribe();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    handle.shutdown().await;
                    break;
                },
                changed = rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let next = rx.borrow().clone();
                    handle.update(|t| {
                        t.snapshot = next;
                    }).await;
                },
            }
        }
    });
    Ok(())
}
