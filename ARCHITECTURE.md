# Architecture Overview

`deck-discord-presence` relays active Steam Deck game sessions and live Discord SDK Rich Presence to a PC's Discord client over LAN. The Steam Deck runs a Decky Loader 4.0 plugin and a Rust daemon. The PC runs a cross-platform Rust daemon, an idle stub executable, and a local Discord IPC bridge. Update this document as the codebase evolves.

## 1. Project Structure

```text
deck-discord-presence/
├── crates/
│   ├── protocol/                 # Shared FrameReader framing, sum-type messages, UDP discovery, HMAC auth, fs/text helpers
│   ├── stub/                     # Zero-dependency 0%-CPU idle executable spawned on the PC
│   ├── pc-daemon/                # PC daemon: single active session loop, DB matcher, StubManager, RPC fallback, tray, CLI
│   │   └── src/tray/             # Platform tray backends (zbus 6 SNI/DBusMenu on Linux, tray-icon on Windows)
│   ├── deck-daemon/              # Steam Deck daemon: /proc watcher, Steam VDF/ACF parser, IPC listeners, LAN client
│   │   └── tests/                # End-to-end integration tests for pairing, stub, IPC tunnel, backpressure, and RPC fallback
│   └── proton-pipe-bridge/       # Windows binary that bridges \\.\pipe\discord-ipc-0 inside Proton to loopback TCP
├── decky-plugin/
│   ├── main.py                   # Decky 4.0 Python 3.11 supervisor for deck-discord-deck
│   ├── plugin.json               # Decky Loader plugin manifest (api_version: 1)
│   ├── src/                      # React + TypeScript 6 QAM UI (Rollup 5 bundle)
│   │   └── components/           # Status, Pairing, Settings, and Proton Launch Helper panels
│   └── pyproject.toml            # uv / ruff / basedpyright configuration for main.py
├── scripts/
│   └── package-decky-plugin.sh   # Cross-compiles Deck binaries, builds UI, and zips the Decky plugin
├── .github/workflows/            # GitHub Actions CI and tag-driven build-and-release pipelines
├── Cargo.toml                    # Rust workspace manifest and shared Clippy lints
├── clippy.toml                   # Disallowed std types and test-expect rules
├── rustfmt.toml                  # Nightly rustfmt configuration (edition 2024)
├── README.md                     # User setup, usage, and troubleshooting guide
└── ARCHITECTURE.md               # This document
```

## 2. High-Level System Diagram

```mermaid
flowchart LR
    subgraph Deck["Steam Deck (user deck, no root)"]
        UI["Decky 4.0 QAM UI"]
        Py["decky-plugin/main.py"]
        DeckDaemon["deck-discord-deck"]
        SteamMeta["/proc and Steam VDF/ACF"]
        NativeIPC["/run/user/$UID/discord-ipc-0"]
        ProtonGame["Proton / Wine Game"]
        PipeBridge["deck-discord-pipe-bridge.exe"]

        UI <-->|"Decky RPC"| Py
        Py <-->|"NDJSON stdio"| DeckDaemon
        SteamMeta --> DeckDaemon
        NativeIPC <--> DeckDaemon
        ProtonGame <-->|"named pipe"| PipeBridge
        PipeBridge <-->|"127.0.0.1:48722"| DeckDaemon
    end

    subgraph PC["PC (Linux or Windows)"]
        PcDaemon["deck-discord-pc"]
        TrayCli["System Tray and CLI"]
        Stub["deck-discord-stub"]
        Discord["PC Discord Client"]
        DiscordApi["Discord Detectable API"]

        TrayCli <-->|"watch / pc-control.sock"| PcDaemon
        PcDaemon -->|"HTTPS"| DiscordApi
        PcDaemon -->|"spawns"| Stub
        Stub -.->|"OS process scan"| Discord
        PcDaemon <-->|"local IPC (SDK or SET_ACTIVITY)"| Discord
    end

    DeckDaemon <-->|"LAN UDP 48720 and TCP 48721 (HMAC)"| PcDaemon
```

## 3. Core Components

### 3.1. Frontend

Name: Decky Loader 4.0 QAM UI (`decky-plugin/src/`)

Description: The Game Mode Quick Access Menu interface on the Steam Deck. Users scan the LAN for PCs and pair with a 6-digit PIN or manual IP and token. From the same panel, users toggle the PC stub relay, SDK IPC tunnel, and Proton auto-bridge, refresh the PC detectable database, and view live connection and activity status.

Technologies: TypeScript 6, React, `@decky/api`, `@decky/ui`, Rollup 5, pnpm.

Deployment: Compiled to `decky-plugin/dist/index.js`, bundled into `deck-discord-presence-decky.zip`, and loaded by Decky Loader 4.0 on SteamOS.

### 3.2. Backend Services

#### 3.2.1. Decky Python Supervisor

Name: `decky-plugin/main.py`

Description: Runs inside Decky Loader and supervises the `deck-discord-deck` child process with a serialized lifecycle lock and a 1 MiB stdout line limit. It translates Decky frontend callable requests into newline-delimited JSON on daemon stdin and pushes daemon `state_changed` events back to the frontend.

Technologies: Python 3.11, `asyncio`, `decky` runtime API, `uv`, `ruff`, `basedpyright`.

Deployment: Installed under `~/homebrew/plugins/deck-discord-presence/` and managed by Decky Loader's `plugin_loader.service`.

#### 3.2.2. Steam Deck Daemon

Name: `deck-discord-deck` (`crates/deck-daemon`)

Description: Watches `/proc` and canonicalized Steam library metadata (`libraryfolders.vdf`, `appmanifest_*.acf`, `shortcuts.vdf`) on Tokio's blocking pool using zero-map `ProcessEnv` parsing, launcher demotion, and sticky tie-breaking. It publishes game transitions and heartbeats over a bounded `mpsc` channel to `run_game_event_loop`, which owns `ProtonBridgeManager` directly by value (no `tokio::sync::Mutex`) and falls back from `steam-runtime-launch-client` to `proton runinprefix` on fast container exit. It listens on `/run/user/<uid>/discord-ipc-0` (resolved safely via `/proc/self` metadata, zero `unsafe`) and `127.0.0.1:48722` with capped `IpcRegistry` and non-blocking `try_send` demuxing. A single persistent LAN task uses `FrameReader`, a dedicated writer task, and split control/IPC channels to keep the authenticated TCP session to `deck-discord-pc` with exponential backoff and immediate reconnect presence reconciliation.

Technologies: Rust (edition 2024), `tokio`, `hashbrown`, `parking_lot`, `serde`, `serde_json`, `clap`.

Deployment: Compiled as an `x86_64-unknown-linux-musl` binary and bundled at `bin/deck-discord-deck` inside the Decky plugin zip.

#### 3.2.3. Proton Named-Pipe Bridge

Name: `deck-discord-pipe-bridge.exe` (`crates/proton-pipe-bridge`)

Description: Lightweight Windows binary that runs inside a Proton or Wine prefix. It creates `\\.\pipe\discord-ipc-0` and forwards raw Discord GameSDK and Social SDK byte streams to `deck-discord-deck` on `127.0.0.1:48722`, because loopback stays shared across `pressure-vessel` containers.

Technologies: Rust, `tokio` named pipes, `windows-sys`, `x86_64-pc-windows-gnu`.

Deployment: Bundled at `bin/deck-discord-pipe-bridge.exe` inside the Decky plugin zip. Non-Windows builds fail at compile time by design.

#### 3.2.4. PC Relay Daemon

Name: `deck-discord-pc` (`crates/pc-daemon`)

Description: Answers UDP LAN discovery probes on port `48720` and serves the single active authenticated TCP session on port `48721` inside one persistent `run_session_loop` that owns `StubManager` and `RpcPresenceManager` directly by value (zero `tokio::sync::Mutex`). It uses `tokio::fs`, atomic cache writes, and `spawn_blocking` to cache, parse, and drop old copies of Discord's detectable applications database outside the lock. Multi-candidate indices evaluate OS-aware rules at query time, prioritizing exact titles over unique basenames and skipping invalid executable paths. When an OS executable rule exists, `StubManager` launches `deck-discord-stub` with `tokio::process` at a validated `RelativeExePath`.

When Discord's catalog entry has no valid executable rules and no SDK IPC channel is open, `RpcPresenceManager` connects asynchronously in the background and sends `SET_ACTIVITY` over local Discord IPC using the game's official Discord Application ID, pausing on `IpcOpen` and resuming immediately when the last SDK IPC channel closes. Platform tray and Discord IPC backends are dispatched directly via `cfg_select!` (`tray::{linux, windows}::spawn`, `LocalDiscordIpc::{connect_unix, connect_windows}`). The daemon also multiplexes raw game SDK IPC channels with `try_send` backpressure isolation, runs a timed/bounded local CLI control endpoint (per-boot bearer-authenticated on Windows), and manages OS login auto-start and desktop PIN notifications.

Technologies: Rust, `tokio`, `reqwest`, `zbus` 6 (Linux SNI and DBusMenu tray), `tray-icon` and `windows-sys` (Windows tray), `notify-rust`, `auto-launch`, `clap`.

Deployment: Standalone native executable for Linux x86_64 and Windows x86_64, supervised by `systemd --user`, XDG autostart, or the Windows Run registry key.

#### 3.2.5. Idle Stub Executable

Name: `deck-discord-stub` (`crates/stub`)

Description: Zero-dependency, 0%-CPU idle executable hardlinked or copied to a game's expected relative executable path on the PC. Unlike symlinks to `/usr/bin/sleep`, real binaries keep `/proc/<pid>/exe` and `/proc/<pid>/cmdline` intact for Discord's process scanner.

Technologies: Rust `std` only.

Deployment: Shipped next to `deck-discord-pc` in the Linux and Windows release archives.

#### 3.2.6. Shared Wire Protocol

Name: `deck-discord-protocol` (`crates/protocol`)

Description: Defines cancel-safe `FrameReader` length-prefixed binary frames (1 MiB limit, coalesced single writes), sum-type JSON control messages (`ClientMessage`, `ServerMessage`, `PcPresenceState`, `PcStatusSnapshot`), UDP discovery packets, 6-digit PIN helpers, constant-time HMAC-SHA256 challenge-response helpers, shared atomic filesystem helpers (`fs`), and ASCII-case-insensitive map keys (`text`).

Technologies: Rust, `serde`, `serde_json`, `hmac`, `sha2`, `subtle`, `rand`.

Deployment: Shared workspace library crate linked into `deck-discord-pc` and `deck-discord-deck`.

## 4. Data Stores

### 4.1. PC Configuration and Detectable DB Cache

Name: PC Daemon Local Files

Type: Local filesystem (TOML and JSON)

Purpose: Stores PC identity, auth token, ports, stub mode, custom mappings, cached Discord detectable catalog, and isolated stub directories.

Key Schemas/Collections: `config.toml` (`~/.config/deck-discord-presence/` on Linux, `%APPDATA%\deck-discord-presence\deck-discord-presence\config\` on Windows), `detectable.json` and `detectable.meta.json` (`~/.local/share/deck-discord-presence/`), and `stubs/`.

### 4.2. Steam Deck Configuration and Runtime Files

Name: Deck Daemon Local Files

Type: Local filesystem (JSON, shell script, Unix socket)

Purpose: Stores paired PC details, auth token, feature toggles, poll interval, and the optional Proton launch wrapper.

Key Schemas/Collections: `settings.json` (Decky settings directory or `~/.config/deck-discord-presence/`), `~/.local/share/deck-discord-presence/proton-bridge.sh`, and `/run/user/<uid>/discord-ipc-0`.

### 4.3. PC Local Control Endpoint

Name: PC Daemon Control Socket / Port File

Type: Unix domain socket (Linux) or loopback TCP port file (Windows)

Purpose: Connects `deck-discord-pc` CLI subcommands (`status`, `pair`, `refresh-db`) to the active daemon process.

Key Schemas/Collections: `$XDG_RUNTIME_DIR/deck-discord-presence/pc-control.sock` on Unix, `pc-control.port` in the local runtime directory on Windows.

## 5. External Integrations / APIs

Service Name 1: Discord Detectable Applications API

Purpose: Supplies the official list of detectable games, Steam SKUs, executable rules, and Discord Application IDs.

Integration Method: HTTPS GET to `https://discord.com/api/v9/applications/detectable` through `reqwest`, cached locally with a configurable TTL.

Service Name 2: Local PC Discord Client IPC

Purpose: Relays raw Discord GameSDK and Social SDK Rich Presence frames and sends fallback `SET_ACTIVITY` updates for empty-executable games.

Integration Method: Binary little-endian framed JSON over `$XDG_RUNTIME_DIR/discord-ipc-0..9` (plus Flatpak, Snap, and `/tmp` paths) on Linux, or `\\.\pipe\discord-ipc-0..9` on Windows.

Service Name 3: Steam Client Library Metadata

Purpose: Resolves Steam AppIDs, display names, install directories, and non-Steam shortcuts on the Steam Deck.

Integration Method: Read-only local parsing of `libraryfolders.vdf`, `appmanifest_*.acf`, and binary `shortcuts.vdf`.

Service Name 4: Desktop Session Services

Purpose: Renders the PC system tray icon, menu actions, and pairing PIN notifications.

Integration Method: D-Bus `org.kde.StatusNotifierItem`, `com.canonical.dbusmenu`, and `org.freedesktop.Notifications` through `zbus` 6 on Linux. On Windows, it uses Win32 tray and WinRT toast notifications.

Service Name 5: Decky Loader 4.0

Purpose: Hosts the Game Mode settings UI and manages the Python backend lifecycle on SteamOS.

Integration Method: Decky plugin API (`api_version: 1`, `@decky/api`, `@decky/ui`).

## 6. Deployment & Infrastructure

Cloud Provider: None. All components run locally on the user's Steam Deck and PC over LAN.

Key Services Used: `systemd --user` or XDG autostart on Linux PCs, `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` on Windows PCs, and Decky Loader's `plugin_loader.service` on SteamOS.

CI/CD Pipeline: GitHub Actions. `.github/workflows/ci.yml` runs nightly `rustfmt`, Linux and Windows `cargo clippy`, `cargo test`, and `cargo doc` with `CARGO_BUILD_WARNINGS=deny`, Decky frontend typecheck and Rollup build, and Python `ruff` and `basedpyright` checks on `main` pushes and pull requests. `.github/workflows/build-and-release.yml` builds Linux x86_64 and Windows x86_64 PC archives plus `deck-discord-presence-decky.zip` and `SHA256SUMS.txt` on `v*` tags and manual `workflow_dispatch`, and publishes GitHub Releases on `v*` tags.

Logging & Observability: Structured logs through `tracing` and `tracing-subscriber` (configurable with `RUST_LOG`). PC logs write to stdout or `journalctl --user -u deck-discord-pc -f`. Deck logs write to stderr so stdout stays pure NDJSON, collected under `~/homebrew/logs/deck-discord-presence/`.

## 7. Security Considerations

Authentication: A 5-minute 6-digit PIN pairing window (capped at 5 failed attempts) or manual token entry provisions a 256-bit random hex auth token. Every TCP session authenticates with a fresh 128-bit random challenge nonce and constant-time HMAC-SHA256 check (`subtle`).

Authorization: The PC daemon enforces a single active Steam Deck session inside `run_session_loop`. A new authenticated session cancels the previous connection while keeping warm presence ready for immediate reconciliation (`GameStarted` or `GameStopped`). `config.toml`, `settings.json`, the Windows `pc-control.port` secret file, and the Unix control socket use atomic writes with `0o600` owner-only permissions on Unix; Windows local control requests additionally require a per-boot bearer secret verified in constant time (`subtle`), with read timeouts and 16 KiB line caps on both platforms.

Data Encryption: LAN TCP traffic is not encrypted with TLS. The wire protocol enforces HMAC authentication and a 1 MiB frame size limit (`MAX_FRAME_LEN`). Across untrusted networks, route traffic over a VPN such as Tailscale.

Key Security Tools/Practices: Workspace-wide `unsafe_code = "deny"` (with one scoped `#[expect(unsafe_code)]` for the Win32 message pump; zero `unsafe` in `deck-daemon`), `unwrap_used = "deny"`, `RelativeExePath` path traversal rejection, non-destructive `steam_library` Quest mode (never overwrites existing real game folders), and redacted `ConfigView` so `auth_token` never reaches the Decky frontend.

## 8. Development & Testing Environment

Local Setup Instructions: See [README.md](README.md#building-from-source) and [README.md](README.md#development) for Rust, Node.js, pnpm, `uv`, and cross-compilation target setup.

Testing Frameworks: Built-in Rust unit tests and `tokio::test` integration tests (`cargo test`). The integration suite in `crates/deck-daemon/tests/end_to_end_relay.rs` tests PIN pairing, stub launch, SDK IPC tunneling, empty-executable RPC fallback, session superseding, stalled-IPC backpressure isolation, and automatic RPC fallback resume against mock sockets.

Code Quality Tools: Nightly `rustfmt` (`rustfmt.toml`, edition 2024), `cargo clippy` (`pedantic`, `disallowed_types` preferring `hashbrown` and `parking_lot`, `std_instead_of_core`, `non_std_lazy_statics`, `allow_attributes`), Rust/Cargo/Rustdoc workspace lints (`dead_code_pub_in_binary`, `raw_borrows_via_references`, `[workspace.lints.cargo]`, `[workspace.lints.rustdoc]`), TypeScript 6 `tsc --noEmit`, Rollup 5, Python `ruff` (tabs, Python 3.11), and `basedpyright`.

## 9. Future Considerations / Roadmap

- Add optional TLS or Noise transport encryption for relayed traffic over untrusted networks.
- Add convenience CLI controls such as `deck-discord-pc autostart enable --now` or `deck-discord-pc stop`.
- Support multiple saved PC profiles in the Decky QAM UI.

## 10. Project Identification

Project Name: `deck-discord-presence` (Steam Deck Discord Activity Relay)

Repository URL: `https://github.com/DanikVitek/deck-discord-presence`

Primary Contact/Team: DanikVitek

Date of Last Update: 2026-12-25

## 11. Glossary / Acronyms

QAM: Quick Access Menu on Steam Deck, opened with the `...` button in Game Mode.

SNI: StatusNotifierItem, the D-Bus system tray protocol used by KDE Plasma and Wayland panels.

IPC: Inter-Process Communication, specifically Discord's local `discord-ipc-0..9` Unix socket or Windows named pipe.

RPC: Remote Procedure Call, used for Discord's local `SET_ACTIVITY` Rich Presence protocol and the Decky NDJSON control channel.

NDJSON: Newline-Delimited JSON, used on stdin and stdout between `decky-plugin/main.py` and `deck-discord-deck`.

VDF / ACF: Valve Data Format and App Cache File, Steam's text and binary library manifest formats.

WDIB: `wine-discord-ipc-bridge`, a Proton Discord IPC bridge compatible with `/run/user/1000/discord-ipc-0`.

SKU: Stock Keeping Unit, used in Discord's `third_party_skus` list to map Steam AppIDs to Discord Application IDs.
