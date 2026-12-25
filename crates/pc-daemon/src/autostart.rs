use std::env;

use anyhow::{
    Context,
    Result,
    anyhow,
};
use auto_launch::{
    AutoLaunch,
    AutoLaunchBuilder,
};
use clap::ValueEnum;

const APP_NAME: &str = "deck-discord-pc";

/// Linux login auto-start mechanism.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum AutostartMode {
    /// Generates and enables a `systemd --user` service.
    #[default]
    Systemd,
    /// Creates an XDG `~/.config/autostart/*.desktop` entry.
    Xdg,
}

fn build_launcher(mode: AutostartMode) -> Result<AutoLaunch> {
    let exe = env::current_exe().context("failed to determine current executable path")?;
    let exe_str = exe
        .to_str()
        .context("executable path contains invalid UTF-8")?;

    let mut builder = AutoLaunchBuilder::new();
    builder
        .set_app_name(APP_NAME)
        .set_app_path(exe_str)
        .set_args(&["run"]);

    cfg_select! {
        target_os = "linux" => {
            let linux_mode = match mode {
                AutostartMode::Systemd => auto_launch::LinuxLaunchMode::Systemd,
                AutostartMode::Xdg => auto_launch::LinuxLaunchMode::XdgAutostart,
            };
            builder.set_linux_launch_mode(linux_mode);
        }
        _ => {
            let _ = mode;
        }
    }

    builder
        .build()
        .map_err(|err| anyhow!("failed to build auto-launch handle: {err}"))
}

/// Enables OS login auto-start for `deck-discord-pc run`.
pub fn enable(mode: AutostartMode) -> Result<()> {
    let launcher = build_launcher(mode)?;
    launcher
        .enable()
        .map_err(|err| anyhow!("failed to enable auto-start: {err}"))
}

/// Disables OS login auto-start.
pub fn disable(mode: AutostartMode) -> Result<()> {
    let launcher = build_launcher(mode)?;
    launcher
        .disable()
        .map_err(|err| anyhow!("failed to disable auto-start: {err}"))
}

/// Returns whether OS login auto-start is currently enabled for the requested mode.
#[must_use]
pub fn is_enabled(mode: AutostartMode) -> bool {
    build_launcher(mode).is_ok_and(|launcher| launcher.is_enabled().unwrap_or(false))
}

/// Returns whether OS login auto-start is enabled via any supported mode.
#[must_use]
pub fn is_any_enabled() -> bool {
    cfg_select! {
        target_os = "linux" => is_enabled(AutostartMode::Systemd) || is_enabled(AutostartMode::Xdg),
        _ => is_enabled(AutostartMode::Systemd),
    }
}

/// Disables all enabled OS login auto-start entries.
pub fn disable_all() -> Result<()> {
    cfg_select! {
        target_os = "linux" => {
            let mut first_err = None;
            for mode in [AutostartMode::Systemd, AutostartMode::Xdg] {
                if is_enabled(mode)
                    && let Err(err) = disable(mode)
                    && first_err.is_none()
                {
                    first_err = Some(err);
                }
            }
            if let Some(err) = first_err {
                return Err(err);
            }
            Ok(())
        }
        _ => disable(AutostartMode::Systemd),
    }
}
