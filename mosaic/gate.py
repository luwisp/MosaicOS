"""Per-daemon approval gate. All calls run on the daemon's event loop."""

import asyncio
import json
import math
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from pydantic import Field

from .protocol import Arg, Strict

# Whole argument vectors only. The CLI worker resolves them on a fixed system PATH.
_READ_ONLY = {("pwd",), ("whoami",), ("uname", "-s"), ("uname", "-a")}
_AUDITED = {("python3", "--version"), ("true",)}


class Policy(Strict):
    """Only complete argv vectors can grant permission. Denials take precedence."""

    allow: list[list[Arg]] = Field(default_factory=lambda: [list(a) for a in _READ_ONLY])
    audit: list[list[Arg]] = Field(default_factory=lambda: [list(a) for a in _AUDITED])
    deny: list[list[Arg]] = Field(default_factory=list)
    deny_executables: list[str] = Field(default_factory=list)
    deny_contains: list[str] = Field(default_factory=list)
    tools: dict[str, Literal["L0", "L1", "L2", "L3"]] = Field(
        default_factory=lambda: {
            "discover": "L0",
            "poll_task": "L0",
            "state_get": "L0",
            "memory_query": "L0",
            "create_session": "L1",
            "send_sync": "L1",
            "send_async": "L1",
            "cancel_task": "L1",
            "memory_put": "L1",
            "state_put": "L1",
        }
    )

    def classify(self, argv):
        if (
            argv in self.deny
            or Path(argv[0]).name in self.deny_executables
            or any(part in a for part in self.deny_contains for a in argv)
        ):
            return "L3"
        if argv in self.audit:
            return "L1"
        return "L0" if argv in self.allow else "L2"


class GateError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class _Approval:
    approval_id: str
    task_id: str
    source: str
    target: str
    argv: tuple[str, ...]
    expires_at: float
    deadline: float
    result: asyncio.Future[bool]

    def view(self) -> dict:
        return {
            "approval_id": self.approval_id,
            "task_id": self.task_id,
            "source": self.source,
            "target": self.target,
            "level": "L2",
            "argv": list(self.argv),
            "expires_at": self.expires_at,
        }

    def live(self) -> bool:
        return not self.result.done() and self.result.get_loop().time() < self.deadline


class Gate:
    def __init__(
        self, timeout: float, audit: Callable[[dict], None], policy_file: Path | None = None
    ):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("approval timeout must be finite and positive")
        self.policy = (
            Policy.model_validate_json(Path(policy_file).read_bytes()) if policy_file else Policy()
        )
        self.timeout = timeout
        self._audit = audit
        self._pending: dict[str, _Approval] = {}

    def pending(self) -> list[dict]:
        return [req.view() for req in self._pending.values() if req.live()]

    def decide(
        self, task_id: str, approve: bool, actor: str, approval_id: str | None = None
    ) -> dict:
        if not isinstance(approve, bool) or not isinstance(actor, str) or not actor.strip():
            raise GateError("INVALID_DECISION", "expected a boolean and an approver identity")
        req = self._pending.get(task_id)
        if req is None or not req.live() or (approval_id and req.approval_id != approval_id):
            raise GateError("APPROVAL_NOT_FOUND", "no active approval for this task")
        decision = "approved" if approve else "denied"
        event = dict(req.view(), type="approval_decided", actor=actor, decision=decision)
        self._audit(event)
        req.result.set_result(approve)
        return event

    async def authorize(self, task_id: str, source: str, target: str, payload: dict) -> str:
        """Return a policy level only on success. The daemon owns task-ID deduplication."""
        if task_id in self._pending:
            raise GateError("APPROVAL_PENDING", "task already has an approval request")
        if "argv" not in payload and isinstance(payload.get("text"), str):
            return "L0"
        args = payload.get("argv")
        if (
            not isinstance(args, list)
            or not args
            or not args[0]
            or any(not isinstance(arg, str) or "\x00" in arg for arg in args)
        ):
            raise GateError("INVALID_PAYLOAD", "expected text or a nonempty command vector")
        argv = tuple(args)
        level = self.policy.classify(args)
        await self._enforce(task_id, source, target, argv, level)
        if payload.get("argv") != list(argv):
            self._audit(
                {
                    "task_id": task_id,
                    "source": source,
                    "target": target,
                    "level": level,
                    "type": "approval_revoked",
                    "argv": list(argv),
                    "decision": "changed",
                }
            )
            raise GateError("PAYLOAD_CHANGED", "command changed during authorization")
        return level

    async def tool(self, task_id, source, target, name, args):
        if task_id in self._pending:
            raise GateError("APPROVAL_PENDING", "task already has an approval request")
        if name == "shell":
            return await self.authorize(task_id, source, target, {"argv": args.get("argv")})
        level = self.policy.tools.get(name, "L2")
        argv = ("mcp", name, json.dumps(args, ensure_ascii=False, sort_keys=True))
        await self._enforce(task_id, source, target, argv, level)
        return level

    async def _enforce(self, task_id, source, target, argv, level):
        if level == "L0":
            return
        context = {"task_id": task_id, "source": source, "target": target, "level": level}
        if level == "L3":
            self._audit(dict(context, type="policy_deny", argv=list(argv), decision="denied"))
            raise GateError("DENIED_BY_POLICY", "Action forbidden by policy")
        if level == "L1":
            self._audit(dict(context, type="policy_allow", argv=list(argv), decision="allowed"))
        else:
            await self._wait(task_id, source, target, argv)

    async def _wait(self, task_id: str, source: str, target: str, argv: tuple[str, ...]) -> None:
        loop = asyncio.get_running_loop()
        req = _Approval(
            secrets.token_hex(16),
            task_id,
            source,
            target,
            argv,
            time.time() + self.timeout,
            loop.time() + self.timeout,
            loop.create_future(),
        )
        self._pending[task_id] = req
        try:
            self._audit(dict(req.view(), type="approval_needed", decision="pending"))
            try:
                async with asyncio.timeout_at(req.deadline):
                    approved = await req.result
            except TimeoutError:
                self._audit(dict(req.view(), type="approval_decided", decision="timeout"))
                raise GateError("APPROVAL_TIMEOUT", "approval deadline elapsed") from None
            except asyncio.CancelledError:
                kind = "approval_decided" if req.result.cancelled() else "approval_revoked"
                self._audit(dict(req.view(), type=kind, decision="cancelled"))
                raise
            if not approved:
                raise GateError("DENIED", "command denied by approver")
        finally:
            self._pending.pop(task_id)
