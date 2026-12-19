use std::sync::Arc;
use std::thread;

use anyhow::{
    Result,
    anyhow,
};
use tokio::sync::mpsc;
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
    TrayIconBuilder,
};
use windows_sys::Win32::Foundation::HWND;
use windows_sys::Win32::UI::WindowsAndMessaging::{
    DispatchMessageW,
    MSG,
    PM_REMOVE,
    PeekMessageW,
    TranslateMessage,
};

use crate::state::DaemonState;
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

pub fn spawn(
    state: Arc<DaemonState>,
    actions_tx: mpsc::Sender<TrayAction>,
    shutdown: CancellationToken,
) -> Result<()> {
    let initial = state.snapshot();
    let mut rx = state.subscribe();

    thread::Builder::new()
        .name("tray-win32".to_owned())
        .spawn(move || -> Result<()> {
            let menu = Menu::new();
            let status_item = MenuItem::new(format_status_line(&initial), false, None);
            let detail_item = MenuItem::new(format_detail_line(&initial), false, None);
            let pair_item = MenuItem::new(format_pairing_label(&initial), true, None);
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
                rgba_icon(icon_kind_for(&initial)),
                u32::from(ICON_SIZE),
                u32::from(ICON_SIZE),
            )
            .map_err(|err| anyhow!("failed creating tray icon: {err}"))?;
            let tray = TrayIconBuilder::new()
                .with_menu(Box::new(menu))
                .with_tooltip(format_status_line(&initial))
                .with_icon(icon)
                .build()
                .map_err(|err| anyhow!("failed creating Windows tray icon: {err}"))?;

            let menu_rx = MenuEvent::receiver();
            let mut msg = MSG::default();

            while !shutdown.is_cancelled() {
                pump_win32_messages(&mut msg);

                while let Ok(event) = menu_rx.try_recv() {
                    if event.id == pair_item.id() {
                        let _ = actions_tx.try_send(TrayAction::OpenPairing);
                    } else if event.id == refresh_item.id() {
                        let _ = actions_tx.try_send(TrayAction::RefreshDb);
                    } else if event.id == autostart_item.id() {
                        let _ = actions_tx.try_send(TrayAction::ToggleAutostart);
                    } else if event.id == quit_item.id() {
                        let _ = actions_tx.try_send(TrayAction::Quit);
                    }
                }

                if rx.has_changed().unwrap_or(false) {
                    let snap = rx.borrow_and_update().clone();
                    status_item.set_text(format_status_line(&snap));
                    detail_item.set_text(format_detail_line(&snap));
                    pair_item.set_text(format_pairing_label(&snap));
                    autostart_item.set_checked(snap.autostart_enabled);
                    let _ = tray.set_tooltip(Some(format_status_line(&snap)));
                    if let Ok(next_icon) = Icon::from_rgba(
                        rgba_icon(icon_kind_for(&snap)),
                        u32::from(ICON_SIZE),
                        u32::from(ICON_SIZE),
                    ) {
                        let _ = tray.set_icon(Some(next_icon));
                    }
                }

                thread::sleep(core::time::Duration::from_millis(50));
            }
            Ok(())
        })
        .map_err(|err| anyhow!("failed spawning Windows tray thread: {err}"))?;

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
        while PeekMessageW(
            msg,
            core::ptr::null_mut::<core::ffi::c_void>() as HWND,
            0,
            0,
            PM_REMOVE,
        ) != 0
        {
            TranslateMessage(msg);
            DispatchMessageW(msg);
        }
    }
}
