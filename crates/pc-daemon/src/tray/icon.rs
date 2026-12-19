//! Procedural 32×32 tray icons reflecting daemon connection and activity state.

/// Side length (in pixels) of the generated square tray icon.
pub const ICON_SIZE: u16 = 32;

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

/// Generates a square circular badge icon in RGBA byte order (used on Windows).
#[cfg(any(target_os = "linux", target_os = "windows"))]
#[must_use]
pub fn rgba_icon(kind: TrayIconKind) -> Vec<u8> {
    let size = i32::from(ICON_SIZE);
    let half = size / 2;
    let dim = usize::from(ICON_SIZE);
    let (r, g, b) = kind.color();
    let mut pixels = Vec::with_capacity(dim * dim * 4);
    for y in 0..size {
        for x in 0..size {
            let dx = x - half;
            let dy = y - half;
            let dist_sq = dx * dx + dy * dy;
            if dist_sq <= 196 {
                // Inner white controller dot emblem
                let inner = (x - (half - 4)).pow(2) + (y - half).pow(2) <= 9
                    || (x - (half + 4)).pow(2) + (y - half).pow(2) <= 9;
                if inner {
                    pixels.extend_from_slice(&[255, 255, 255, 255]);
                } else {
                    pixels.extend_from_slice(&[r, g, b, 255]);
                }
            } else if dist_sq <= 225 {
                pixels.extend_from_slice(&[35, 39, 42, 220]);
            } else {
                pixels.extend_from_slice(&[0, 0, 0, 0]);
            }
        }
    }
    pixels
}

/// Generates a 32×32 circular badge icon in ARGB32 network byte order (used by Linux SNI tray).
#[cfg(target_os = "linux")]
#[must_use]
pub fn argb_icon(kind: TrayIconKind) -> Vec<u8> {
    let rgba = rgba_icon(kind);
    let mut argb = Vec::with_capacity(rgba.len());
    for chunk in rgba.as_chunks::<4>().0 {
        argb.push(chunk[3]); // A
        argb.push(chunk[0]); // R
        argb.push(chunk[1]); // G
        argb.push(chunk[2]); // B
    }
    argb
}
