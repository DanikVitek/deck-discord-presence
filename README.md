# Steam Deck Discord Activity Relay

Relay your active **Steam Deck** game sessions and live **Discord SDK Rich Presence** to your **PC's Discord client over LAN** — without running Discord on the Steam Deck or manually setting up SSH/socat/npiperelay, with **Game Mode configuration via Decky Loader** and a **cross-platform PC daemon with a system tray & OS auto-start**.

## How It Works

This project combines two complementary mechanisms over a single authenticated LAN connection:

- **PC Stub Process (OS Process Detection):** The Steam Deck daemon watches `/proc` and Steam library metadata (`libraryfolders.vdf`, `appmanifest_*.acf`, `shortcuts.vdf`) to detect running native, Proton, and non-Steam games and streams heartbeats to the PC daemon over LAN. The PC daemon matches the game against Discord's `applications/detectable` database and launches a tiny 0%-CPU idle executable (`deck-discord-stub`) at the game's expected relative path so your PC's Discord client detects it natively — providing official game badges, activity history, Discord Quests support, offline Steam sessions, and non-Steam games.
- **Discord SDK IPC Tunnel (`discord-ipc-0` + Proton Bridge):** The Steam Deck daemon listens on `/run/user/<uid>/discord-ipc-0` (for native Linux games and existing `wine-discord-ipc-bridge` / SteamTinkerLaunch setups) plus `127.0.0.1:48722` (fed from `\\.\pipe\discord-ipc-0` inside Proton/Wine prefixes by `deck-discord-pipe-bridge.exe`). Raw Discord GameSDK/Social SDK frames are multiplexed over the same authenticated LAN TCP connection straight to your PC's local Discord IPC endpoint — relaying live map, party size, timer, and Ask-to-Join Rich Presence.

| Capability | PC Stub Process | SDK IPC Tunnel | Combined |
| --- | --- | --- | --- |
| Official Discord Game ID & Activity History | Yes | SDK games only | **Yes (all games)** |
| Live In-Game SDK Data (Map / Party / Join) | No | Yes | **Yes** |
| Discord Quests & Native Process Detection | Yes | No | **Yes** |
| Non-Steam Games & Offline Steam Sessions | Yes | SDK games only | **Yes** |

---

## Architecture

- **`crates/protocol`** (`deck-discord-protocol`): Shared wire protocol (length-prefixed binary framing, UDP LAN discovery on port `48720`, TCP relay on port `48721`, 6-digit PIN pairing, constant-time HMAC-SHA256 challenge-response authentication).
- **`crates/stub`** (`deck-discord-stub`): Tiny zero-dependency, 0%-CPU idle executable hardlinked/copied into the game's expected relative executable path on the PC (unlike symlinks to `/usr/bin/sleep`, real binaries preserve `/proc/<pid>/exe` and `/proc/<pid>/cmdline`).
- **`crates/pc-daemon`** (`deck-discord-pc`): Cross-platform PC daemon (Linux & Windows) with CLI, cached `applications/detectable` DB matcher, path-sanitized `StubManager` (`isolated` default + opt-in `steam_library` Quest mode), native Discord IPC Unix socket / named-pipe forwarding, OS auto-start (`auto-launch`), and pure-Rust system tray (native `zbus` 6 StatusNotifierItem + DBusMenu on Linux / KDE Plasma, `tray-icon` on Windows, `notify-rust` PIN notifications).
- **`crates/deck-daemon`** (`deck-discord-deck`): Steam Deck daemon (runs as user `deck`, no root needed) that polls `/proc`, parses Steam `libraryfolders.vdf`, `appmanifest_*.acf`, and `shortcuts.vdf`, serves `/run/user/1000/discord-ipc-0` (native games & existing `wine-discord-ipc-bridge` / SteamTinkerLaunch setups) plus `127.0.0.1:48722` (for Proton containers), and auto-launches the Proton pipe bridge.
- **`crates/proton-pipe-bridge`** (`deck-discord-pipe-bridge.exe`): Lightweight Windows binary that bridges `\\.\pipe\discord-ipc-0` inside Proton/Wine prefixes to `127.0.0.1:48722` (loopback is always shared across `pressure-vessel` containers).
- **`decky-plugin/`**: **Decky Loader 4.0** plugin (`api_version: 1`, `@decky/api`, `@decky/ui`, Rollup 5, TypeScript 6) providing a Game Mode Quick Access Menu (QAM) UI to discover PCs, pair with a 6-digit PIN, toggle the PC stub relay and SDK IPC tunnel, configure Proton bridging, and monitor live status.

---

## Building From Source

### Build Prerequisites

- **Rust** (stable toolchain)
- **Node.js + pnpm** (for building the Decky Loader 4.0 frontend)
- **Cross-compilation targets (recommended before packaging for Steam Deck):**
  - SteamOS glibc portability (avoids glibc version mismatches when building on newer distros like Fedora):
    ```bash
    rustup target add x86_64-unknown-linux-musl
    ```
  - Proton named-pipe bridge `.exe` (optional, enables automatic Proton Discord SDK IPC bridging):
    ```bash
    rustup target add x86_64-pc-windows-gnu
    # On Fedora:
    sudo dnf install mingw64-gcc
    ```

### 1. Build the PC binaries

#### Linux (Fedora / Arch / Ubuntu)

```bash
cargo build --release -p deck-discord-pc -p deck-discord-stub
```

Outputs:
- `target/release/deck-discord-pc`
- `target/release/deck-discord-stub`

#### Windows

Build natively on Windows (recommended):

```powershell
cargo build --release -p deck-discord-pc -p deck-discord-stub
```

Outputs:
- `target\release\deck-discord-pc.exe`
- `target\release\deck-discord-stub.exe`

*(Always keep `deck-discord-stub` in the same directory as `deck-discord-pc`, or set `stub_binary_override` in `config.toml`.)*

### 2. Build & Package the Decky Loader 4.0 Plugin

```bash
./scripts/package-decky-plugin.sh
```

This builds `deck-discord-deck` (preferring `x86_64-unknown-linux-musl` when installed), `deck-discord-pipe-bridge.exe` (when `mingw64-gcc` is available), and the Decky 4.0 frontend bundle (`decky-plugin/dist/index.js`), and outputs:

```text
dist-packages/deck-discord-presence-decky.zip
```

Optional flags:
- `--gnu`: force building `deck-discord-deck` against `x86_64-unknown-linux-gnu`
- `--skip-win`: skip building `deck-discord-pipe-bridge.exe`

---

## PC Setup — Linux

### 1. Install the binaries

```bash
install -Dm755 target/release/deck-discord-pc ~/.local/bin/deck-discord-pc
install -Dm755 target/release/deck-discord-stub ~/.local/bin/deck-discord-stub
```

Ensure `~/.local/bin` is in your `PATH`.

### 2. Open LAN firewall ports (if blocked by your firewall)

**Fedora Workstation** uses the `FedoraWorkstation` zone by default, which already allows unprivileged ports `1025–65535` (TCP and UDP) — no manual rule is needed.

You only need to open these ports on stricter firewall setups (such as `firewalld`'s `public` zone, Fedora Server, or `ufw` with default-deny incoming):

```bash
# Example for firewalld:
sudo firewall-cmd --permanent --add-port=48720/udp
sudo firewall-cmd --permanent --add-port=48721/tcp
sudo firewall-cmd --reload
```

- **UDP `48720`**: LAN auto-discovery probes/announcements *(optional if using manual IP setup)*
- **TCP `48721`**: Authenticated relay control + multiplexed `discord-ipc-0` tunnel

### 3. Discord package caveat on Linux

- **PC Stub Process (OS process detection & Discord Quests):** Discord must be installed as a **native package** (RPM / `.tar.gz` / distro package), **not Flatpak**. Flatpak sandboxing isolates `/proc` and blocks native process detection.
- **SDK IPC Tunnel (`discord-ipc-0` Rich Presence):** Works with both native and Flatpak/Snap Discord — `deck-discord-pc` automatically probes:
  - `$XDG_RUNTIME_DIR/discord-ipc-0..9`
  - `$XDG_RUNTIME_DIR/app/com.discordapp.Discord/discord-ipc-0..9`
  - `$XDG_RUNTIME_DIR/snap.discord/discord-ipc-0..9`
  - `/tmp/discord-ipc-0..9`

### 4. Start the daemon & enable login auto-start

Run once interactively to generate `config.toml` and download Discord's detectable games DB:

```bash
deck-discord-pc run
```

A system tray icon appears in KDE Plasma / Wayland (via native `zbus` 6 StatusNotifierItem + DBusMenu, no GTK/AppIndicator C library required). Use `--no-tray` when running headless over SSH.

Enable automatic start on login (default `systemd --user`, or pass `--mode xdg` for `~/.config/autostart/`):

```bash
deck-discord-pc autostart enable
# Or toggle "Auto-Start on Login" directly from the system tray menu!
```

To inspect or disable:

```bash
deck-discord-pc autostart status
deck-discord-pc autostart disable
```

### 5. Open a pairing window

Either click **Open Pairing Window (5 min)** in the system tray menu (shows a desktop notification with the 6-digit PIN), or run:

```bash
deck-discord-pc pair
```

---

## PC Setup — Windows

### 1. Install the binaries

Copy both `deck-discord-pc.exe` and `deck-discord-stub.exe` into a permanent folder (e.g., `%LOCALAPPDATA%\Programs\deck-discord-presence\`).

### 2. Allow LAN access in Windows Defender Firewall

On first launch, Windows automatically prompts you to allow `deck-discord-pc.exe` through the firewall — click **Allow** on **Private networks** and you're done.

Only if you run headless or previously dismissed the prompt, add the rules manually in an elevated PowerShell:

```powershell
New-NetFirewallRule -DisplayName "Deck Discord Relay Discovery (UDP 48720)" -Direction Inbound -Protocol UDP -LocalPort 48720 -Action Allow
New-NetFirewallRule -DisplayName "Deck Discord Relay Tunnel (TCP 48721)" -Direction Inbound -Protocol TCP -LocalPort 48721 -Action Allow
```

### 3. Enable login auto-start & pair

```powershell
.\deck-discord-pc.exe autostart enable
.\deck-discord-pc.exe run --pair
```

This adds a startup entry under `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`, shows a minimal system tray icon, and displays a Windows toast notification with the 6-digit pairing PIN.

---

## Steam Deck Setup (Decky Loader 4.0)

Requires **Decky Loader 4.0** installed on the Steam Deck (Game Mode).

### 1. Install the plugin `.zip`

Copy `dist-packages/deck-discord-presence-decky.zip` to your Steam Deck:

1. Open **Decky Loader** settings in Game Mode → **Developer** → **Install Plugin from ZIP**.
2. Select `deck-discord-presence-decky.zip` and confirm.

*(Manual alternative over SCP/SSH: unzip `deck-discord-presence/` into `~/homebrew/plugins/` and restart `plugin_loader.service`.)*

### 2. Pair from Game Mode (Quick Access Menu)

1. Ensure `deck-discord-pc` is running on your PC with a pairing window open (`Open Pairing Window` in tray or `deck-discord-pc pair`).
2. On the Steam Deck, press the **QAM (`...`)** button → **Decky** → **Discord Presence Relay**.
3. Tap **Scan LAN for PCs**, select your PC, enter the **6-digit PIN**, and tap **Pair**.
4. Connection status changes to **Connected** and stays paired across reboots.

*(For routed subnets, VLANs, or Tailscale where UDP broadcast doesn't cross, expand **Manual IP & Token Setup** and paste the output of `deck-discord-pc config show-token`.)*

### 3. Proton Discord SDK IPC Bridging

- **Automatic mode (default):** With **Proton Auto-Bridge** enabled, `deck-discord-deck` automatically spawns `deck-discord-pipe-bridge.exe` into running Proton prefixes (`steam-runtime-launch-client` when available, falling back to `proton runinprefix`).
- **Games that connect to Discord SDK immediately on startup:** Copy the optional launch command shown in the plugin's **Proton Launch Helper** section into that game's Steam Properties → **Launch Options**:
  ```bash
  ~/.local/share/deck-discord-presence/proton-bridge.sh %command%
  ```
- **Existing `wine-discord-ipc-bridge` / SteamTinkerLaunch users:** `deck-discord-deck` also listens directly on `/run/user/1000/discord-ipc-0`, so `USE_WDIB` works seamlessly alongside this plugin.

---

## Configuration Reference

Find your PC config file path with:

```bash
deck-discord-pc config path
```

Default locations:
- **Linux:** `~/.config/deck-discord-presence/config.toml`
- **Windows:** `%APPDATA%\deck-discord-presence\deck-discord-presence\config\config.toml`

### Opt-in Strict Discord Quest Mode (`steam_library`)

By default, the PC stub relay uses `isolated` mode (places stubs under `~/.local/share/deck-discord-presence/stubs/` and never touches Steam). For strict Discord Quests that verify Steam install paths and `appmanifest_<appid>.acf` manifests, switch to `steam_library` mode:

```toml
[stub_mode]
mode = "steam_library"
path = "/path/to/your/SteamLibrary" # contains steamapps/
```

The daemon refuses to overwrite any real game directory that already exists at `steamapps/common/<installdir>` (falling back safely to `isolated` mode) and deletes any temporary stub binary and manifest it created when the game exits.

### Custom Mappings for Non-Steam Games

Add entries keyed by Steam AppID, executable name, or game title:

```toml
[custom_mappings."mygame.exe"]
discord_app_id = "123456789012345678"
display_name = "My Non-Steam Game"
executable_path = "MyGame/Bin/MyGame.exe"
# arguments = "--optional-flag"
```

### Rotating the Auth Token

```bash
deck-discord-pc config reset-token
```

Then unpair and re-pair from the Decky QAM panel.

---

## Verification Checklist

1. **PC daemon & DB:** Run `deck-discord-pc status` — confirm `detectable_db_count > 0` and tray icon is visible.
2. **PC Stub Process (native process detection):** Launch a game on Steam Deck → open PC Discord **Settings → Registered Games** → confirm the game appears automatically with its verified badge and clears when you exit.
3. **SDK IPC Tunnel (`discord-ipc-0`):** On Steam Deck, verify the forwarded socket exists:
   ```bash
   ls -l /run/user/1000/discord-ipc-0
   ```
   Launch a game with native Discord GameSDK/Social SDK integration and confirm live details (map, party size, Ask to Join) update on PC Discord.
4. **Auto-Start:** Log out and back in (or reboot) on the PC and confirm `deck-discord-pc` starts automatically in the system tray.

---

## Troubleshooting

- **Deck finds no PCs on LAN scan:** Verify firewall rules for UDP `48720` and TCP `48721`, confirm both devices share the same subnet, or use **Manual IP & Token Setup**.
- **PC Discord doesn't show the stub game (Linux):** Confirm Discord is installed natively (not Flatpak) and that `deck-discord-stub` sits right next to `deck-discord-pc` (or set `stub_binary_override` in `config.toml`).
- **Stub game unmatched:** Run `deck-discord-pc refresh-db` (or tap **Refresh PC Discord DB** in Decky), or add a `[custom_mappings."..."]` entry.
- **No live Discord SDK details for a Proton game:** Confirm `deck-discord-pipe-bridge.exe` was bundled into `bin/` (requires `mingw64-gcc` when packaging), or add the optional `proton-bridge.sh %command%` Steam launch option for games that initialize Discord SDK immediately on launch.
- **Logs:**
  - PC: stdout/journal (`journalctl --user -u deck-discord-pc -f`)
  - Deck: Decky plugin logs (`~/homebrew/logs/deck-discord-presence/`)
  - Override verbosity with `RUST_LOG=debug`.

---

## Development

Additional contributor tools:
- **Nightly `rustfmt`** (`rustfmt.toml` with `edition = "2024"`, vertical module-grouped imports)
- **`uv`** (manages the Python 3.11 venv with `ruff` and `basedpyright` for `decky-plugin/main.py`)

Key Clippy lints enabled in `Cargo.toml` / `clippy.toml`:
- `disallowed_types` (prefer `hashbrown` and `parking_lot` over `std` equivalents)
- `std_instead_of_core` and `non_std_lazy_statics`
- `allow_attributes` and `allow_attributes_without_reason` (prefer `#[expect(..., reason = "...")]`)

```bash
cargo +nightly fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo clippy -p deck-discord-pipe-bridge -p deck-discord-pc -p deck-discord-stub --target x86_64-pc-windows-gnu -- -D warnings
cd decky-plugin && pnpm run typecheck && pnpm run build
cd decky-plugin && uv sync && uv run ruff check && uv run basedpyright
```
