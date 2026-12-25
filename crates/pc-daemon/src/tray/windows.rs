use core::ptr;
use core::time::Duration;
use std::thread;

use anyhow::{
    Result,
    anyhow,
};
use tokio::sync::{
    mpsc,
    oneshot,
};
use tokio_util::sync::CancellationToken;
use tray_icon::menu::{
    CheckMenuItem,
    Menu,
    MenuEvent,
    MenuItem,
    PredefinedMenuItem,
};
use tray_icon::{
    Icon,
    TrayIcon,
    TrayIconBuilder,
};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    DispatchMessageW,
    MSG,
    PM_REMOVE,
    PeekMessageW,
    TranslateMessage,
};

use crate::state::{
    DaemonState,
    StatusSnapshot,
};
use crate::tray::icon::{
    ICON_SIZE,
    rgba_icon,
};
use crate::tray::{
    TrayAction,
    format_detail_line,
    format_pairing_label,
    format_status_line,
    icon_kind_for,
};

struct Win32Tray {
    tray: TrayIcon,
    status_item: MenuItem,
    detail_item: MenuItem,
    pair_item: MenuItem,
    refresh_item: MenuItem,
    autostart_item: CheckMenuItem,
    quit_item: MenuItem,
}

fn build_win32_tray(initial: &StatusSnapshot) -> Result<Win32Tray> {
    let menu = Menu::new();
    let status_item = MenuItem::new(format_status_line(initial), false, None);
    let detail_item = MenuItem::new(format_detail_line(initial), false, None);
    let pair_item = MenuItem::new(format_pairing_label(initial), true, None);
    let refresh_item = MenuItem::new("Refresh Discord Games DB", true, None);
    let autostart_item =
        CheckMenuItem::new("Auto-Start on Login", true, initial.autostart_enabled, None);
    let quit_item = MenuItem::new("Quit", true, None);

    menu.append(&status_item)?;
    menu.append(&detail_item)?;
    menu.append(&PredefinedMenuItem::separator())?;
    menu.append(&pair_item)?;
    menu.append(&refresh_item)?;
    menu.append(&autostart_item)?;
    menu.append(&PredefinedMenuItem::separator())?;
    menu.append(&quit_item)?;

    let icon = Icon::from_rgba(
        rgba_icon(icon_kind_for(initial)).to_vec(),
        u32::from(ICON_SIZE),
        u32::from(ICON_SIZE),
    )
    .map_err(|err| anyhow!("failed creating tray icon: {err}"))?;
    let tray = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip(format_status_line(initial))
        .with_icon(icon)
        .build()
        .map_err(|err| anyhow!("failed creating Windows tray icon: {err}"))?;

    Ok(Win32Tray {
        tray,
        status_item,
        detail_item,
        pair_item,
        refresh_item,
        autostart_item,
        quit_item,
    })
}

pub async fn spawn(
    state: &DaemonState,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    let initial = state.snapshot();
    let mut rx = state.subscribe();
    let (init_tx, init_rx) = oneshot::channel::<Result<()>>();

    thread::Builder::new()
        .name("tray-win32".to_owned())
        .spawn(move || {
            let win32_tray = match build_win32_tray(&initial) {
                Ok(win32_tray) => {
                    let _ = init_tx.send(Ok(()));
                    win32_tray
                }
                Err(err) => {
                    let _ = init_tx.send(Err(err));
                    return;
                }
            };

            let menu_rx = MenuEvent::receiver();
            let mut msg = MSG::default();

            while !shutdown.is_cancelled() {
                pump_win32_messages(&mut msg);

                while let Ok(event) = menu_rx.try_recv() {
                    if event.id == win32_tray.pair_item.id() {
                        let _ = actions_tx.try_send(TrayAction::OpenPairing);
                    } else if event.id == win32_tray.refresh_item.id() {
                        let _ = actions_tx.try_send(TrayAction::RefreshDb);
                    } else if event.id == win32_tray.autostart_item.id() {
                        let _ = actions_tx.try_send(TrayAction::ToggleAutostart);
                    } else if event.id == win32_tray.quit_item.id() {
                        let _ = actions_tx.try_send(TrayAction::Quit);
                    }
                }

                if rx.has_changed().unwrap_or(false) {
                    let snap = rx.borrow_and_update();
                    let status_line = format_status_line(&snap);
                    let detail_line = format_detail_line(&snap);
                    let pairing_label = format_pairing_label(&snap);
                    let autostart_enabled = snap.autostart_enabled;
                    let icon_kind = icon_kind_for(&snap);
                    drop(snap);

                    win32_tray.status_item.set_text(&status_line);
                    win32_tray.detail_item.set_text(detail_line);
                    win32_tray.pair_item.set_text(pairing_label);
                    win32_tray.autostart_item.set_checked(autostart_enabled);
                    let _ = win32_tray.tray.set_tooltip(Some(status_line));
                    if let Ok(next_icon) = Icon::from_rgba(
                        rgba_icon(icon_kind).to_vec(),
                        u32::from(ICON_SIZE),
                        u32::from(ICON_SIZE),
                    ) {
                        let _ = win32_tray.tray.set_icon(Some(next_icon));
                    }
                }

                thread::sleep(Duration::from_millis(50));
            }
        })
        .map_err(|err| anyhow!("failed spawning Windows tray thread: {err}"))?;

    init_rx
        .await
        .map_err(|_| anyhow!("Windows tray thread exited before tray initialization finished"))??;

    Ok(())
}

#[expect(
    unsafe_code,
    reason = "Win32 PeekMessageW/TranslateMessage/DispatchMessageW FFI message pump"
)]
fn pump_win32_messages(msg: &mut MSG) {
    // SAFETY: `msg` is a valid, aligned `MSG` struct and null `HWND` pumps all
    // queued messages for the current tray thread's message loop.
    unsafe {
        while PeekMessageW(msg, ptr::null_mut(), 0, 0, PM_REMOVE) != 0 {
            TranslateMessage(msg);
            DispatchMessageW(msg);
        }
    }
}
