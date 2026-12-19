# Steam Deck Discord activity relay

Relay active Steam Deck game sessions and live Discord SDK Rich Presence to your PC's Discord client over LAN. You do not need Discord on the Steam Deck or manual SSH, socat, or npiperelay setup. You can configure the Deck side in Game Mode with Decky Loader, and the PC daemon runs on Linux and Windows with a system tray and OS auto-start.

## How it works

This project uses two mechanisms over one authenticated LAN connection:

- PC stub process (OS process detection). The Steam Deck daemon watches `/proc` and Steam library metadata (`libraryfolders.vdf`, `appmanifest_*.acf`, `shortcuts.vdf`) to detect native, Proton, and non-Steam games. It sends heartbeats to the PC daemon over LAN. The PC daemon matches the game against Discord's `applications/detectable` database and starts a 0%-CPU idle executable (`deck-discord-stub`) at the game's expected relative path. Your PC's Discord client detects this stub natively. This gives you official game badges, activity history, Discord Quests support, offline Steam sessions, and non-Steam games.
- Discord SDK IPC tunnel (`discord-ipc-0` and Proton bridge). The Steam Deck daemon listens on `/run/user/<uid>/discord-ipc-0` for native Linux games and existing `wine-discord-ipc-bridge` or SteamTinkerLaunch setups. It also listens on `127.0.0.1:48722`, where `deck-discord-pipe-bridge.exe` forwards `\\.\pipe\discord-ipc-0` from inside Proton and Wine prefixes. The daemon multiplexes raw Discord GameSDK and Social SDK frames over the same authenticated LAN TCP connection to your PC's local Discord IPC endpoint. This relays live map, party size, timer, and Ask-to-Join Rich Presence.

| Capability | PC stub process | SDK IPC tunnel | Combined |
| --- | --- | --- | --- |
| Official Discord game ID and activity history | Yes | SDK games only | Yes (all games) |
| Live in-game SDK data (map, party, join) | No | Yes | Yes |
| Discord Quests and native process detection | Yes | No | Yes |
| Non-Steam games and offline Steam sessions | Yes | SDK games only | Yes |

---

## Architecture

- `crates/protocol` (`deck-discord-protocol`): Shared wire protocol with length-prefixed binary framing, UDP LAN discovery on port `48720`, and a TCP relay on port `48721`. It also handles 6-digit PIN pairing and constant-time HMAC-SHA256 challenge-response authentication.
- `crates/stub` (`deck-discord-stub`): Zero-dependency, 0%-CPU idle executable hardlinked or copied to the game's expected relative executable path on the PC. Unlike symlinks to `/usr/bin/sleep`, real binaries keep `/proc/<pid>/exe` and `/proc/<pid>/cmdline` intact.
- `crates/pc-daemon` (`deck-discord-pc`): Cross-platform PC daemon for Linux and Windows. It includes a CLI, a cached `applications/detectable` DB matcher, a path-sanitized `StubManager` (`isolated` default and opt-in `steam_library` Quest mode), native Discord IPC Unix socket and named-pipe forwarding, and OS auto-start (`auto-launch`). It also provides a pure-Rust system tray using native `zbus` 6 StatusNotifierItem and DBusMenu on Linux and KDE Plasma, `tray-icon` on Windows, and `notify-rust` PIN notifications.
- `crates/deck-daemon` (`deck-discord-deck`): Steam Deck daemon that runs as user `deck` with no root privileges. It polls `/proc`, parses Steam `libraryfolders.vdf`, `appmanifest_*.acf`, and `shortcuts.vdf`, serves `/run/user/1000/discord-ipc-0` and `127.0.0.1:48722`, and launches the Proton pipe bridge automatically. The Unix socket supports native games as well as existing `wine-discord-ipc-bridge` and SteamTinkerLaunch setups, while `127.0.0.1:48722` serves Proton containers.
- `crates/proton-pipe-bridge` (`deck-discord-pipe-bridge.exe`): Lightweight Windows binary that bridges `\\.\pipe\discord-ipc-0` inside Proton and Wine prefixes to `127.0.0.1:48722`. Loopback is always shared across `pressure-vessel` containers.
- `decky-plugin/`: Decky Loader 4.0 plugin (`api_version: 1`, `@decky/api`, `@decky/ui`, Rollup 5, TypeScript 6). It adds a Game Mode Quick Access Menu (QAM) UI to discover PCs and pair with a 6-digit PIN. From the same panel, you can toggle the PC stub relay and SDK IPC tunnel, configure Proton bridging, and monitor live status.

---

## Building from source

### Build prerequisites

- Rust (stable toolchain)
- Node.js and pnpm (to build the Decky Loader 4.0 frontend)
- Cross-compilation targets (recommended before you package for Steam Deck):
  - SteamOS glibc portability (prevents glibc version mismatches when you build on newer distros such as Fedora):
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

Always keep `deck-discord-stub` in the same directory as `deck-discord-pc`, or set `stub_binary_override` in `config.toml`.

### 2. Build and package the Decky Loader 4.0 plugin

```bash
./scripts/package-decky-plugin.sh
```

This script builds `deck-discord-deck` (it uses `x86_64-unknown-linux-musl` when installed), `deck-discord-pipe-bridge.exe` (when `mingw64-gcc` is available), and the Decky 4.0 frontend bundle (`decky-plugin/dist/index.js`). It outputs:

```text
dist-packages/deck-discord-presence-decky.zip
```

Optional flags:
- `--gnu`: force a build of `deck-discord-deck` against `x86_64-unknown-linux-gnu`
- `--skip-win`: skip the build of `deck-discord-pipe-bridge.exe`

---

## PC setup on Linux

### 1. Install the binaries

```bash
install -Dm755 target/release/deck-discord-pc ~/.local/bin/deck-discord-pc
install -Dm755 target/release/deck-discord-stub ~/.local/bin/deck-discord-stub
```

Make sure `~/.local/bin` is in your `PATH`.

### 2. Open LAN firewall ports (if your firewall blocks them)

Fedora Workstation uses the `FedoraWorkstation` zone by default. That zone already allows unprivileged ports `1025–65535` (TCP and UDP), so you need no manual rule.

If you use a stricter firewall setup (such as `firewalld`'s `public` zone, Fedora Server, or `ufw` with default-deny incoming), open these ports:

```bash
# Example for firewalld:
sudo firewall-cmd --permanent --add-port=48720/udp
sudo firewall-cmd --permanent --add-port=48721/tcp
sudo firewall-cmd --reload
```

- UDP `48720`: LAN auto-discovery probes and announcements (optional if you use manual IP setup)
- TCP `48721`: Authenticated relay control and multiplexed `discord-ipc-0` tunnel

### 3. Discord package caveat on Linux

- PC stub process (OS process detection and Discord Quests): Install Discord as a native package (RPM, `.tar.gz`, or distro package), not Flatpak. Flatpak sandboxing isolates `/proc` and blocks native process detection.
- SDK IPC tunnel (`discord-ipc-0` Rich Presence): This works with native, Flatpak, and Snap Discord. `deck-discord-pc` automatically probes these paths:
  - `$XDG_RUNTIME_DIR/discord-ipc-0..9`
  - `$XDG_RUNTIME_DIR/app/com.discordapp.Discord/discord-ipc-0..9`
  - `$XDG_RUNTIME_DIR/snap.discord/discord-ipc-0..9`
  - `/tmp/discord-ipc-0..9`

### 4. Start the daemon and enable login auto-start

Run the daemon once interactively to generate `config.toml` and download Discord's detectable games DB:

```bash
deck-discord-pc run
```

A system tray icon appears in KDE Plasma and Wayland. It uses native `zbus` 6 StatusNotifierItem and DBusMenu and needs no GTK or AppIndicator C library. If you run headless over SSH, pass `--no-tray`.

Enable automatic start on login (`systemd --user` by default, or pass `--mode xdg` for `~/.config/autostart/`):

```bash
deck-discord-pc autostart enable
# Or toggle "Auto-Start on Login" directly from the system tray menu
```

To check or disable auto-start:

```bash
deck-discord-pc autostart status
deck-discord-pc autostart disable
```

### 5. Open a pairing window

Click **Open Pairing Window (5 min)** in the system tray menu to show a desktop notification with the 6-digit PIN, or run:

```bash
deck-discord-pc pair
```

---

## PC setup on Windows

### 1. Install the binaries

Copy both `deck-discord-pc.exe` and `deck-discord-stub.exe` into a permanent folder, such as `%LOCALAPPDATA%\Programs\deck-discord-presence\`.

### 2. Allow LAN access in Windows Defender Firewall

On first launch, Windows prompts you to allow `deck-discord-pc.exe` through the firewall. Click **Allow** on **Private networks**.

If you run headless or dismissed the prompt before, add the rules manually in an elevated PowerShell:

```powershell
New-NetFirewallRule -DisplayName "Deck Discord Relay Discovery (UDP 48720)" -Direction Inbound -Protocol UDP -LocalPort 48720 -Action Allow
New-NetFirewallRule -DisplayName "Deck Discord Relay Tunnel (TCP 48721)" -Direction Inbound -Protocol TCP -LocalPort 48721 -Action Allow
```

### 3. Enable login auto-start and pair

```powershell
.\deck-discord-pc.exe autostart enable
.\deck-discord-pc.exe run --pair
```

This adds a startup entry under `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`, shows a minimal system tray icon, and displays a Windows toast notification with the 6-digit pairing PIN.

---

## Steam Deck setup (Decky Loader 4.0)

This setup needs Decky Loader 4.0 on the Steam Deck (Game Mode).

### 1. Install the plugin `.zip`

Copy `dist-packages/deck-discord-presence-decky.zip` to your Steam Deck, then follow these steps:

1. In Game Mode, open **Decky Loader** settings, go to **Developer**, and select **Install Plugin from ZIP**.
2. Select `deck-discord-presence-decky.zip` and confirm.

Manual alternative over SCP or SSH: unzip `deck-discord-presence/` into `~/homebrew/plugins/` and restart `plugin_loader.service`.

### 2. Pair from Game Mode (Quick Access Menu)

1. Make sure `deck-discord-pc` runs on your PC with a pairing window open (use `Open Pairing Window` in the tray or run `deck-discord-pc pair`).
2. On the Steam Deck, press the **QAM (`...`)** button, then select **Decky** and **Discord Presence Relay**.
3. Tap **Scan LAN for PCs**, select your PC, enter the 6-digit PIN, and tap **Pair**.
4. Connection status changes to **Connected** and stays paired across reboots.

On routed subnets, VLANs, or Tailscale where UDP broadcast does not cross, open **Manual IP & Token Setup** and paste the output of `deck-discord-pc config show-token`.

### 3. Proton Discord SDK IPC bridging

- Automatic mode (default): When **Proton Auto-Bridge** is on, `deck-discord-deck` launches `deck-discord-pipe-bridge.exe` into active Proton prefixes automatically. It uses `steam-runtime-launch-client` when available and falls back to `proton runinprefix`.
- Games that connect to Discord SDK immediately at startup: Copy the optional launch command from the plugin's **Proton Launch Helper** section into that game's Steam Properties > **Launch Options**:
  ```bash
  ~/.local/share/deck-discord-presence/proton-bridge.sh %command%
  ```
- Existing `wine-discord-ipc-bridge` or SteamTinkerLaunch users: `deck-discord-deck` also listens directly on `/run/user/1000/discord-ipc-0`, so `USE_WDIB` works alongside this plugin.

---

## Configuration reference

Find your PC config file path:

```bash
deck-discord-pc config path
```

Default locations:
- Linux: `~/.config/deck-discord-presence/config.toml`
- Windows: `%APPDATA%\deck-discord-presence\deck-discord-presence\config\config.toml`

### Opt-in strict Discord Quest mode (`steam_library`)

By default, the PC stub relay uses `isolated` mode. It places stubs under `~/.local/share/deck-discord-presence/stubs/` and never touches Steam. For strict Discord Quests that check Steam install paths and `appmanifest_<appid>.acf` manifests, switch to `steam_library` mode:

```toml
[stub_mode]
mode = "steam_library"
path = "/path/to/your/SteamLibrary" # contains steamapps/
```

The daemon refuses to overwrite any real game directory that already exists at `steamapps/common/<installdir>`, and falls back safely to `isolated` mode instead. When the game exits, it deletes any temporary stub binary and manifest it created.

### Custom mappings for non-Steam games

Add entries keyed by Steam AppID, executable name, or game title:

```toml
[custom_mappings."mygame.exe"]
discord_app_id = "123456789012345678"
display_name = "My Non-Steam Game"
executable_path = "MyGame/Bin/MyGame.exe"
# arguments = "--optional-flag"
```

### Rotate the auth token

```bash
deck-discord-pc config reset-token
```

Then unpair and re-pair from the Decky QAM panel.

---

## Verification checklist

1. PC daemon and DB: Run `deck-discord-pc status`. Make sure `detectable_db_count > 0` and the tray icon is visible.
2. PC stub process (native process detection): Start a game on the Steam Deck, then open PC Discord **Settings > Registered Games**. Make sure the game appears automatically with its verified badge and clears when you exit.
3. SDK IPC tunnel (`discord-ipc-0`): On the Steam Deck, make sure the forwarded socket exists:
   ```bash
   ls -l /run/user/1000/discord-ipc-0
   ```
   Start a game with native Discord GameSDK or Social SDK integration. Make sure live details (map, party size, Ask to Join) update on PC Discord.
4. Auto-start: Log out and back in (or reboot) on the PC. Make sure `deck-discord-pc` starts automatically in the system tray.

---

## Common problems

- Deck finds no PCs on LAN scan: Check firewall rules for UDP `48720` and TCP `48721`. Make sure both devices share the same subnet, or use **Manual IP & Token Setup**.
- PC Discord does not show the stub game (Linux): Make sure you installed Discord natively, not through Flatpak. Also make sure `deck-discord-stub` sits next to `deck-discord-pc`, or set `stub_binary_override` in `config.toml`.
- Stub game unmatched: Run `deck-discord-pc refresh-db` (or tap **Refresh PC Discord DB** in Decky), or add a `[custom_mappings."..."]` entry.
- No live Discord SDK details for a Proton game: Make sure your plugin bundle contains `deck-discord-pipe-bridge.exe` in `bin/` (this needs `mingw64-gcc` when you package the plugin). If the game initializes Discord SDK immediately at launch, add the optional `proton-bridge.sh %command%` Steam launch option.
- Logs:
  - PC: stdout or journal (`journalctl --user -u deck-discord-pc -f`)
  - Deck: Decky plugin logs (`~/homebrew/logs/deck-discord-presence/`)
  - Override verbosity with `RUST_LOG=debug`.

---

## Development

Contributor tools:
- Nightly `rustfmt` (`rustfmt.toml` with `edition = "2024"` and vertical module-grouped imports)
- `uv` (manages the Python 3.11 venv with `ruff` and `basedpyright` for `decky-plugin/main.py`)

Key Clippy lints enabled in `Cargo.toml` and `clippy.toml`:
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
