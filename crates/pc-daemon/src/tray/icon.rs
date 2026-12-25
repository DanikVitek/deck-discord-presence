//! Procedural 32×32 tray icons reflecting daemon connection and activity state.

/// Side length (in pixels) of the generated square tray icon.
pub const ICON_SIZE: u16 = 32;

#[cfg(any(target_os = "linux", target_os = "windows"))]
const ICON_BYTES: usize = (ICON_SIZE as usize) * (ICON_SIZE as usize) * 4;

/// Visual state represented by the system tray icon color.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayIconKind {
    Idle,
    Connected,
    GameActive,
    PairingOpen,
}

impl TrayIconKind {
    /// Returns the `(R, G, B)` accent color for this state.
    #[must_use]
    pub const fn color(self) -> (u8, u8, u8) {
        match self {
            Self::Idle => (116, 127, 141),       // muted slate
            Self::Connected => (67, 181, 129),   // green
            Self::GameActive => (88, 101, 242),  // Discord blurple
            Self::PairingOpen => (250, 166, 26), // amber
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
const fn build_rgba_icon(kind: TrayIconKind) -> [u8; ICON_BYTES] {
    let size = ICON_SIZE as i32;
    let half = size / 2;
    let (red, green, blue) = kind.color();
    let mut pixels = [0_u8; ICON_BYTES];
    let mut row = 0_i32;
    let mut offset = 0_usize;
    while row < size {
        let mut col = 0_i32;
        while col < size {
            let dx = col - half;
            let dy = row - half;
            let dist_sq = dx * dx + dy * dy;
            let px = if dist_sq <= 196 {
                let left = col - (half - 4);
                let right = col - (half + 4);
                let inner = left * left + dy * dy <= 9 || right * right + dy * dy <= 9;
                if inner {
                    [255, 255, 255, 255]
                } else {
                    [red, green, blue, 255]
                }
            } else if dist_sq <= 225 {
                [35, 39, 42, 220]
            } else {
                [0, 0, 0, 0]
            };
            pixels[offset] = px[0];
            pixels[offset + 1] = px[1];
            pixels[offset + 2] = px[2];
            pixels[offset + 3] = px[3];
            offset += 4;
            col += 1;
        }
        row += 1;
    }
    pixels
}

#[cfg(target_os = "linux")]
const fn rgba_to_argb(rgba: &[u8; ICON_BYTES]) -> [u8; ICON_BYTES] {
    let mut argb = [0_u8; ICON_BYTES];
    let mut idx = 0_usize;
    while idx < ICON_BYTES {
        argb[idx] = rgba[idx + 3];
        argb[idx + 1] = rgba[idx];
        argb[idx + 2] = rgba[idx + 1];
        argb[idx + 3] = rgba[idx + 2];
        idx += 4;
    }
    argb
}

#[cfg(any(target_os = "linux", target_os = "windows"))]
const RGBA_IDLE: [u8; ICON_BYTES] = build_rgba_icon(TrayIconKind::Idle);
#[cfg(any(target_os = "linux", target_os = "windows"))]
const RGBA_CONNECTED: [u8; ICON_BYTES] = build_rgba_icon(TrayIconKind::Connected);
#[cfg(any(target_os = "linux", target_os = "windows"))]
const RGBA_GAME_ACTIVE: [u8; ICON_BYTES] = build_rgba_icon(TrayIconKind::GameActive);
#[cfg(any(target_os = "linux", target_os = "windows"))]
const RGBA_PAIRING_OPEN: [u8; ICON_BYTES] = build_rgba_icon(TrayIconKind::PairingOpen);

#[cfg(target_os = "linux")]
const ARGB_IDLE: [u8; ICON_BYTES] = rgba_to_argb(&RGBA_IDLE);
#[cfg(target_os = "linux")]
const ARGB_CONNECTED: [u8; ICON_BYTES] = rgba_to_argb(&RGBA_CONNECTED);
#[cfg(target_os = "linux")]
const ARGB_GAME_ACTIVE: [u8; ICON_BYTES] = rgba_to_argb(&RGBA_GAME_ACTIVE);
#[cfg(target_os = "linux")]
const ARGB_PAIRING_OPEN: [u8; ICON_BYTES] = rgba_to_argb(&RGBA_PAIRING_OPEN);

/// Returns a precomputed 32×32 circular badge icon in RGBA byte order (used on Windows).
#[cfg(any(target_os = "linux", target_os = "windows"))]
#[must_use]
pub const fn rgba_icon(kind: TrayIconKind) -> &'static [u8] {
    match kind {
        TrayIconKind::Idle => &RGBA_IDLE,
        TrayIconKind::Connected => &RGBA_CONNECTED,
        TrayIconKind::GameActive => &RGBA_GAME_ACTIVE,
        TrayIconKind::PairingOpen => &RGBA_PAIRING_OPEN,
    }
}

/// Returns a precomputed 32×32 circular badge icon in ARGB32 network byte order (used on Linux).
#[cfg(target_os = "linux")]
#[must_use]
pub const fn argb_icon(kind: TrayIconKind) -> &'static [u8] {
    match kind {
        TrayIconKind::Idle => &ARGB_IDLE,
        TrayIconKind::Connected => &ARGB_CONNECTED,
        TrayIconKind::GameActive => &ARGB_GAME_ACTIVE,
        TrayIconKind::PairingOpen => &ARGB_PAIRING_OPEN,
    }
}
