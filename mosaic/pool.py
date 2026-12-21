"""Per-instance Linux process groups with serialized stdio and out-of-band control."""

import asyncio
import json
import os
import shutil
import signal
import sys
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

from .adapters.environment import user_settings


class PoolError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass
class _Slot:
    name: str
    kind: str
    workdir: Path
    env: dict[str, str] = field(repr=False)
    instance_id: str = ""
    state: str = "CREATED"
    pid: int | None = None
    restarts: int = 0
    process: asyncio.subprocess.Process | None = None
    shutdown: int | None = None
    io: asyncio.Lock = field(default_factory=asyncio.Lock)
    crashes: deque = field(default_factory=deque)
    sampled_at: float = 0
    rss: int | None = None
    cpu: float | None = None

    def info(self):
        if self.pid is not None and time.monotonic() - self.sampled_at >= 1:
            self.sampled_at = time.monotonic()
            self.rss = self.cpu = None
            with suppress(OSError, ValueError, IndexError):
                # Fields 14, 15, 24 counting from state (3), after the comm field.
                fields = Path(f"/proc/{self.pid}/stat").read_bytes().rsplit(b")", 1)[1].split()
                self.cpu = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
                self.rss = int(fields[21]) * os.sysconf("SC_PAGE_SIZE")
        return {
            "name": self.name,
            "kind": self.kind,
            "instance_id": self.instance_id,
            "pid": self.pid,
            "state": self.state,
            "restarts": self.restarts,
            "worker_cpu_seconds": self.cpu,
            "worker_rss_bytes": self.rss,
        }


class Pool:
    def __init__(self, workdir: Path):
        self.workdir = Path(workdir).resolve()
        self.workdir.mkdir(parents=True, exist_ok=True)
        self._slots: dict[str, _Slot] = {}
        self._lifecycle = asyncio.Lock()
        self._monitors: set[asyncio.Task] = set()
        self._closed = False

    def list(self) -> list[dict]:
        return [slot.info() for slot in self._slots.values()]

    def _slot(self, name):
        if self._closed:
            raise PoolError("POOL_CLOSED", "pool closed")
        if name not in self._slots:
            raise PoolError("AGENT_NOT_FOUND", name)
        return self._slots[name]

    async def start(
        self,
        name: str,
        kind: str = "mock",
        workdir: Path | None = None,
        env: dict[str, str] | None = None,
    ) -> dict:
        async with self._lifecycle:
            if self._closed:
                raise PoolError("POOL_CLOSED", "pool closed")
            if kind not in ("mock", "cli", "codex", "dsh", "llm", "opencode", "claude") or not name:
                raise PoolError("INVALID_AGENT", "expected name and kind mock/cli/codex/dsh/llm")
            if name in self._slots and self._slots[name].state not in ("TERMINATED", "FAILED"):
                raise PoolError("ALREADY_EXISTS", name)
            root = self.workdir if workdir is None else Path(workdir).resolve()
            if not root.is_dir():
                raise PoolError("INVALID_AGENT", f"no such workdir: {root}")
            worker_env = {"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"}
            if kind != "mock":
                worker_env.update(user_settings(env or {}))
            if kind in ("codex", "dsh", "opencode", "claude"):
                keys = {"MOSAIC_TOKEN", "MOSAIC_URL", "MOSAIC_NODE_BIN"}
                if kind == "codex":
                    keys.update(
                        ("CODEX_HOME", "CODEX_API_KEY", "OPENAI_API_KEY", "MOSAIC_CODEX_MODEL")
                    )
                else:
                    keys.update(
                        (
                            "DEEPSEEK_API_KEY",
                            "MOSAIC_DSH_MODE",
                            "MOSAIC_HARNESS_KEY",
                            "MOSAIC_HARNESS_URL",
                            "MOSAIC_HARNESS_MODEL",
                        )
                    )
                binary = f"MOSAIC_{kind.upper()}_BIN"
                keys.add(binary)
                worker_env.update({k: v for k, v in (env or {}).items() if k in keys})
                worker_env["MOSAIC_AGENT"] = name
                for variable, command in ((binary, kind), ("MOSAIC_NODE_BIN", "node")):
                    if variable not in worker_env and (exe := shutil.which(command)):
                        worker_env[variable] = os.path.abspath(exe)
                    if variable in worker_env and not os.path.isabs(worker_env[variable]):
                        raise PoolError("INVALID_AGENT", f"{variable} requires an absolute path")
            elif kind == "llm":
                llm_keys = {
                    "MOSAIC_TOKEN",
                    "MOSAIC_URL",
                    "MOSAIC_LLM_BASE_URL",
                    "MOSAIC_LLM_MODEL",
                    "MOSAIC_LLM_API_KEY",
                    "MOSAIC_LLM_SYSTEM_PROMPT",
                    "MOSAIC_LLM_TIMEOUT_S",
                    "MOSAIC_LLM_TOOLS",
                }
                worker_env.update({k: v for k, v in (env or {}).items() if k in llm_keys})
                worker_env["MOSAIC_AGENT"] = name
            slot = self._slots[name] = _Slot(name, kind, root, worker_env)
            await self._launch(slot)
            return slot.info()

    async def _launch(self, slot):
        slot.state = "CREATED"
        slot.instance_id = uuid.uuid4().hex
        reader, slot.shutdown = os.pipe()
        try:
            try:
                proc = slot.process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-I",
                    "-u",
                    str(Path(__file__).with_name("worker.py")),
                    slot.kind,
                    str(reader),
                    cwd=slot.workdir,
                    start_new_session=True,
                    env=slot.env,
                    pass_fds=(reader,),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    limit=1024 * 1024,
                )
            finally:
                os.close(reader)
            ready = await asyncio.wait_for(proc.stdout.readline(), timeout=5)
            slot.pid = json.loads(ready)["pid"]
            slot.state = "RUNNING"
        except (Exception, asyncio.CancelledError) as exc:
            await self._stop(slot, "FAILED")
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise PoolError("START_FAILED", f"cannot start {slot.name}: {exc}") from exc

        monitor = asyncio.create_task(self._watch(slot, proc))
        self._monitors.add(monitor)
        monitor.add_done_callback(self._monitors.discard)

    async def _stop(self, slot, state):
        slot.state = state
        slot.pid = None
        slot.rss = slot.cpu = None
        slot.sampled_at = 0
        proc, slot.process = slot.process, None
        if slot.shutdown is not None:
            os.close(slot.shutdown)
            slot.shutdown = None
        if proc is not None:
            proc.stdin.close()
            # Some Python builds use a watcher thread. A restricted event loop
            # may deny its socketpair wakeup, so tick only during shutdown.
            if not hasattr(os, "pidfd_open"):
                while proc.returncode is None:
                    await asyncio.sleep(0.01)
            await proc.wait()

    async def _watch(self, slot, proc):
        await proc.wait()
        if slot.process is proc:
            await self._recover(slot, proc)

    async def _recover(self, slot, proc, *, cancelled=False):
        async with self._lifecycle:
            if slot.process is not proc:
                return
            await self._stop(slot, "FAILED" if not cancelled else "TERMINATED")
            if not cancelled:
                now = time.monotonic()
                while slot.crashes and slot.crashes[0] < now - 10:
                    slot.crashes.popleft()
                slot.crashes.append(now)
                if len(slot.crashes) > 3:
                    return
            slot.restarts += 1
            with suppress(PoolError):  # _launch leaves an observable FAILED state.
                await self._launch(slot)

    async def control(self, name: str, action: str) -> dict:
        async with self._lifecycle:
            slot = self._slot(name)
            if action in ("terminate", "restart"):
                await self._stop(slot, "TERMINATED")
                if action == "restart":
                    slot.crashes.clear()
                    slot.restarts += 1
                    await self._launch(slot)
            elif action in ("suspend", "resume"):
                pause = action == "suspend"
                if slot.state != ("RUNNING" if pause else "SUSPENDED"):
                    raise PoolError("INVALID_STATE", slot.state)
                try:
                    os.killpg(slot.pid, signal.SIGSTOP if pause else signal.SIGCONT)
                except ProcessLookupError as exc:
                    raise PoolError("WORKER_EXITED", name) from exc
                slot.state = "SUSPENDED" if pause else "RUNNING"
            else:
                raise PoolError("INVALID_ACTION", action)
            return slot.info()

    async def remove(self, name: str) -> dict:
        async with self._lifecycle:
            slot = self._slot(name)
            await self._stop(slot, "TERMINATED")
            self._slots.pop(name, None)
            return {"name": name, "removed": True}

    async def run(
        self,
        name: str,
        payload: dict,
        on_event: Callable[[dict], Awaitable[dict]] | None = None,
    ) -> dict:
        slot = self._slot(name)
        proc = slot.process
        if slot.state != "RUNNING":
            raise PoolError("INVALID_STATE", slot.state)
        try:
            if not isinstance(payload, dict):
                raise TypeError("expected object payload")
            data = json.dumps(payload, allow_nan=False).encode() + b"\n"
            if len(data) > 256 * 1024:
                raise ValueError("worker request exceeds 256 KiB")
        except (ValueError, TypeError) as exc:
            raise PoolError("INVALID_REQUEST", str(exc)) from exc

        # Cancellation while queued must not interrupt someone else's request.
        async with slot.io:
            if slot.process is not proc:
                raise PoolError("STALE_INSTANCE", name)
            if slot.state != "RUNNING":
                raise PoolError("INVALID_STATE", slot.state)
            try:
                while True:
                    try:
                        if data:
                            proc.stdin.write(data)
                            await proc.stdin.drain()
                            data = None
                        event = json.loads(await proc.stdout.readline())
                    except (OSError, ValueError, RuntimeError) as exc:
                        raise PoolError("WORKER_EXITED", name) from exc
                    if "error" in event:
                        break
                    response = await on_event(event) if on_event else {}
                    if event["event"] == "final":
                        result = event["result"]
                        if event.get("usage"):
                            result["usage"] = event["usage"]
                        return result
                    if event["event"] == "tool_call":
                        # No approval callback is a denial. Only this event blocks
                        # the worker, including across an asynchronous L2 wait.
                        response = response or {}
                        answer = {
                            "approved": response.get("approved") is True,
                            "error": response.get("error") or "DENIED_BY_POLICY",
                        }
                        data = json.dumps(answer).encode() + b"\n"
            except asyncio.CancelledError:
                await asyncio.shield(self._recover(slot, proc, cancelled=True))
                raise
            except Exception as exc:
                # A failed callback must not leave an unread frame, or a worker
                # waiting for a decision, in the next request's byte stream.
                crashed = isinstance(exc, PoolError) and exc.code == "WORKER_EXITED"
                await self._recover(slot, proc, cancelled=not crashed)
                raise
            raise PoolError(event["error"], event["message"])

    async def close(self):
        async with self._lifecycle:
            self._closed = True
            await asyncio.gather(*(self._stop(s, "TERMINATED") for s in self._slots.values()))
        await asyncio.gather(*self._monitors)
