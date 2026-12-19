#!/usr/bin/env bash
set -euo pipefail

# Packages the Decky Loader 4.0 plugin into dist-packages/deck-discord-presence-decky.zip
#
# Usage:
#   ./scripts/package-decky-plugin.sh           # prefers x86_64-unknown-linux-musl if installed
#   ./scripts/package-decky-plugin.sh --gnu     # force x86_64-unknown-linux-gnu
#   ./scripts/package-decky-plugin.sh --skip-win # skip building deck-discord-pipe-bridge.exe

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLUGIN_DIR="$ROOT_DIR/decky-plugin"
PLUGIN_SLUG="deck-discord-presence"
OUT_DIR="$ROOT_DIR/dist-packages"
STAGE_ROOT="$OUT_DIR/stage"
STAGE_DIR="$STAGE_ROOT/$PLUGIN_SLUG"
ZIP_PATH="$OUT_DIR/${PLUGIN_SLUG}-decky.zip"

FORCE_GNU=0
SKIP_WIN=0
for arg in "$@"; do
  case "$arg" in
    --gnu) FORCE_GNU=1 ;;
    --skip-win) SKIP_WIN=1 ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

DECK_TARGET="x86_64-unknown-linux-gnu"
if [[ "$FORCE_GNU" -eq 0 ]]; then
  if [[ -d "$(rustc --print target-libdir --target x86_64-unknown-linux-musl 2>/dev/null || true)" ]]; then
    DECK_TARGET="x86_64-unknown-linux-musl"
  else
    echo "WARNING: x86_64-unknown-linux-musl target is not installed; falling back to $DECK_TARGET." >&2
    echo "         For SteamOS glibc portability, run: rustup target add x86_64-unknown-linux-musl" >&2
  fi
fi

echo "==> Building deck-discord-deck ($DECK_TARGET, release)"
cargo build --release --manifest-path "$ROOT_DIR/Cargo.toml" -p deck-discord-deck --target "$DECK_TARGET"
DECK_BIN="$ROOT_DIR/target/$DECK_TARGET/release/deck-discord-deck"

WIN_BIN=""
if [[ "$SKIP_WIN" -eq 0 ]]; then
  if command -v x86_64-w64-mingw32-gcc >/dev/null 2>&1; then
    echo "==> Building deck-discord-pipe-bridge.exe (x86_64-pc-windows-gnu, release)"
    CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc \
      cargo build --release --manifest-path "$ROOT_DIR/Cargo.toml" \
      -p deck-discord-pipe-bridge --target x86_64-pc-windows-gnu
    WIN_BIN="$ROOT_DIR/target/x86_64-pc-windows-gnu/release/deck-discord-pipe-bridge.exe"
  else
    echo "WARNING: x86_64-w64-mingw32-gcc not found; skipping deck-discord-pipe-bridge.exe." >&2
    echo "         On Fedora: sudo dnf install mingw64-gcc" >&2
    echo "         Without it, Proton auto-bridge will be unavailable (native Linux IPC still works)." >&2
  fi
fi

echo "==> Building Decky 4.0 frontend bundle"
if [[ ! -d "$PLUGIN_DIR/node_modules" ]]; then
  pnpm --dir "$PLUGIN_DIR" install
fi
pnpm --dir "$PLUGIN_DIR" run typecheck
pnpm --dir "$PLUGIN_DIR" run build

echo "==> Staging plugin archive at $ZIP_PATH"
rm -rf "$STAGE_ROOT" "$ZIP_PATH"
mkdir -p "$STAGE_DIR/bin" "$STAGE_DIR/dist"

cp "$PLUGIN_DIR/plugin.json" "$STAGE_DIR/"
cp "$PLUGIN_DIR/package.json" "$STAGE_DIR/"
cp "$PLUGIN_DIR/main.py" "$STAGE_DIR/"
cp "$PLUGIN_DIR/dist/index.js" "$STAGE_DIR/dist/"
cp "$DECK_BIN" "$STAGE_DIR/bin/deck-discord-deck"
chmod 0755 "$STAGE_DIR/bin/deck-discord-deck"

if [[ -n "$WIN_BIN" && -f "$WIN_BIN" ]]; then
  cp "$WIN_BIN" "$STAGE_DIR/bin/deck-discord-pipe-bridge.exe"
  chmod 0755 "$STAGE_DIR/bin/deck-discord-pipe-bridge.exe"
fi

if [[ -f "$ROOT_DIR/README.md" ]]; then
  cp "$ROOT_DIR/README.md" "$STAGE_DIR/"
fi

(cd "$STAGE_ROOT" && zip -r -X "$ZIP_PATH" "$PLUGIN_SLUG")
rm -rf "$STAGE_ROOT"

echo "==> Done: $ZIP_PATH"
