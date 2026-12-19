import asyncio
import json
import os
from pathlib import Path
from typing import Any

import decky  # pyright: ignore[reportMissingModuleSource]


class Plugin:
    """Thin asyncio supervisor bridging Decky 4.0 RPC calls to the Rust daemon."""

    def __init__(self) -> None:
        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._next_id: int = 1
        self._write_lock = asyncio.Lock()

    def _binary_path(self) -> Path:
        return Path(decky.DECKY_PLUGIN_DIR) / "bin" / "deck-discord-deck"

    async def _main(self) -> None:
        decky.logger.info("Starting Discord Presence Relay backend")
        await self._start_daemon()

    async def _unload(self) -> None:
        decky.logger.info("Stopping Discord Presence Relay backend")
        await self._stop_daemon()

    async def _uninstall(self) -> None:
        await self._stop_daemon()

    async def _start_daemon(self) -> None:
        await self._stop_daemon()
        binary = self._binary_path()
        if not binary.is_file():
            decky.logger.error("Rust backend binary missing: %s", binary)
            return

        if not os.access(binary, os.X_OK):
            try:
                os.chmod(binary, 0o755)
            except OSError as exc:
                decky.logger.warning("Failed to chmod %s: %s", binary, exc)

        args = [
            str(binary),
            "--settings-dir",
            decky.DECKY_PLUGIN_SETTINGS_DIR,
            "--plugin-dir",
            decky.DECKY_PLUGIN_DIR,
            "--log-dir",
            decky.DECKY_PLUGIN_LOG_DIR,
        ]
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        if proc.stdout is None or proc.stderr is None:
            proc.terminate()
            await proc.wait()
            decky.logger.error("Failed to attach stdio pipes to %s", binary)
            return

        self._proc = proc
        self._reader_task = asyncio.create_task(self._read_stdout(proc.stdout))
        self._stderr_task = asyncio.create_task(self._read_stderr(proc.stderr))
        decky.logger.info("Spawned deck-discord-deck (pid=%s)", proc.pid)

    async def _stop_daemon(self) -> None:
        proc = self._proc
        self._proc = None

        if proc is not None and proc.returncode is None:
            try:
                if proc.stdin is not None:
                    encoded = (
                        json.dumps({"id": 0, "method": "shutdown", "params": {}}) + "\n"
                    ).encode("utf-8")
                    async with self._write_lock:
                        proc.stdin.write(encoded)
                        await proc.stdin.drain()
                await asyncio.wait_for(proc.wait(), timeout=3.0)
            except (TimeoutError, BrokenPipeError, OSError):
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()

        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        self._reader_task = None
        self._stderr_task = None

        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(RuntimeError("daemon stopped"))
        self._pending.clear()

    async def _read_stdout(self, stdout: asyncio.StreamReader) -> None:
        try:
            while True:
                line = await stdout.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    msg = json.loads(text)
                except json.JSONDecodeError as exc:
                    decky.logger.warning("Malformed NDJSON from daemon: %s", exc)
                    continue

                if not isinstance(msg, dict):
                    decky.logger.warning("Unexpected non-object NDJSON message: %r", msg)
                    continue

                if "event" in msg:
                    event_name = msg["event"]
                    payload = msg.get("payload")
                    if isinstance(event_name, str):
                        await decky.emit(event_name, payload)
                elif "id" in msg:
                    req_id = int(msg["id"])
                    fut = self._pending.pop(req_id, None)
                    if fut is not None and not fut.done():
                        if msg.get("ok"):
                            fut.set_result(msg.get("result"))
                        else:
                            fut.set_exception(RuntimeError(msg.get("error", "daemon error")))
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            decky.logger.error("stdout reader failed: %s", exc)

    async def _read_stderr(self, stderr: asyncio.StreamReader) -> None:
        try:
            while True:
                line = await stderr.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").rstrip()
                if text:
                    decky.logger.info("[deck-daemon] %s", text)
        except asyncio.CancelledError:
            pass

    async def _send_raw(self, payload: dict[str, Any]) -> None:
        if self._proc is None or self._proc.stdin is None:
            raise RuntimeError("deck-discord-deck daemon is not running")
        encoded = (json.dumps(payload) + "\n").encode("utf-8")
        async with self._write_lock:
            self._proc.stdin.write(encoded)
            await self._proc.stdin.drain()

    async def _rpc(self, method: str, params: dict[str, Any] | None = None) -> Any:
        if self._proc is None or self._proc.returncode is not None:
            await self._start_daemon()
        if self._proc is None or self._proc.returncode is not None:
            raise RuntimeError(f"Rust daemon binary missing at {self._binary_path()}")

        req_id = self._next_id
        self._next_id += 1
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending[req_id] = fut

        await self._send_raw({"id": req_id, "method": method, "params": params or {}})
        return await asyncio.wait_for(fut, timeout=15.0)

    # Exposed @decky/api RPC methods

    async def get_state(self) -> dict[str, Any]:
        return await self._rpc("get_state")

    async def update_config(self, patch: dict[str, Any]) -> dict[str, Any]:
        return await self._rpc("update_config", patch)

    async def discover_pcs(self) -> list[dict[str, Any]]:
        return await self._rpc("discover_pcs")

    async def pair_pc(self, host: str, port: int, pin: str) -> dict[str, Any]:
        return await self._rpc("pair_pc", {"host": host, "port": int(port), "pin": pin})

    async def connect_manual(self, host: str, port: int, token: str) -> dict[str, Any]:
        return await self._rpc("connect_manual", {"host": host, "port": int(port), "token": token})

    async def unpair_pc(self) -> dict[str, Any]:
        return await self._rpc("unpair_pc")

    async def refresh_pc_db(self) -> dict[str, Any]:
        return await self._rpc("refresh_pc_db")

    async def get_launch_option_cmd(self) -> dict[str, Any]:
        return await self._rpc("get_launch_option_cmd")

    async def restart_daemon(self) -> dict[str, Any]:
        await self._start_daemon()
        return await self._rpc("get_state")
