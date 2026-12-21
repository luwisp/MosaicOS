"""One machine. The local data path never waits for a heartbeat or a Core response."""

import asyncio
import json
import logging
import math
import os
import secrets
import shutil
import time
from contextlib import suppress
from pathlib import Path
from urllib.parse import quote

import httpx
from a2a import types as a2a
from pydantic import TypeAdapter, ValidationError

from .events import Events
from .gate import Gate, GateError
from .pool import Pool, PoolError
from .protocol import (
    FINAL,
    AgentSpec,
    AgentUpdate,
    Decision,
    Payload,
    Problem,
    Send,
    Session,
    card,
    decode_send,
    name_of,
    node_of,
    read_task,
    rpc_query,
    rpc_send,
    task_wire,
)
from .router import Router
from .scheduler import ScheduleError
from .store import Store

LOG = logging.getLogger(__name__)


class Daemon:
    def __init__(
        self,
        node: str,
        specs: list[AgentSpec],
        data: Path,
        url: str,
        token: str,
        core=None,
        heartbeat=3.0,
        approval_timeout=60.0,
        policy_file=None,
        **limits,
    ):
        self.node, self.url, self.interval = node, url, heartbeat
        self.data = data
        self.specs_file = data / "agents.json"
        self.key = {"node": node, "boot": secrets.token_hex(16)}
        self.specs = {a.name: a for a in specs}
        if self.specs_file.is_file():
            try:
                saved = TypeAdapter(list[AgentSpec]).validate_json(self.specs_file.read_bytes())
                self.specs = {a.name: a for a in saved}
            except (OSError, ValidationError, ValueError) as exc:
                LOG.warning("Failed to load %s: %s", self.specs_file, exc)
        self.store = Store(data / "daemon.db")
        from .effects import Effects

        self.effects = Effects(data, self.store.db)
        from . import assets
        from .capabilities import CODE_MODEL, SANDBOX, TOOLS
        from .resources import Sampler

        assets.setup(self.store.db)
        self.light = os.getenv("MOSAIC_LIGHT") == "1"
        self.sampler = Sampler()
        self.sample = self.sampler.sample()
        self.seq = 0
        self.instances = 1 if self.light else 8
        self.active_leases = {}
        self.tool_versions = {
            k: v["version"]
            for k, v in TOOLS.items()
            if k not in CODE_MODEL | {"gate", "publish.new"}
            and (k not in SANDBOX or os.getenv("MOSAIC_JUDGE_IMAGE"))
        }
        self.tool_versions["legacy.send"] = "1"
        if os.getenv("MOSAIC_TRIAL") == "1":
            self.tool_versions.update({"trial." + k: "1" for k in "QICMJ"})
        self.pool = Pool(data / "work")
        self.events = Events(node)
        self.store.publish = self.events.emit
        self.token = token
        self.gate = Gate(approval_timeout, self.audit, policy_file)
        self.router = Router(self.store, self.dispatch, self.stop, local=True, **limits)
        self.client = (
            httpx.AsyncClient(
                base_url=core, trust_env=False, headers={"Authorization": f"Bearer {token}"}
            )
            if core
            else None
        )
        self.state = "DEGRADED_LOCAL"
        self.missed = 0
        self.epoch = None
        self.connected = asyncio.Event()
        self.runs = {}
        self.imported = set()
        self.working = {}
        self.background = set()
        self.shutting_down = False

    def spawn(self, coro):
        job = asyncio.create_task(coro)
        self.background.add(job)
        job.add_done_callback(self.background.discard)
        return job

    def _save_specs(self):
        payload = [s.model_dump(mode="json", exclude_none=True) for s in self.specs.values()]
        tmp = self.specs_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.specs_file)

    async def _start_spec(self, spec: AgentSpec):
        if os.getenv("MOSAIC_HARNESS_ONLY") == "1":
            if spec.kind not in {"dsh", "opencode", "claude"}:
                raise Problem("WRONG_ADAPTER", "本环境仅接入 DSH、OpenCode 和 Claude Code")
            if spec.model not in {"qwen4-35b-a3b", "glm-5.4", "kimi-k2.5"}:
                raise Problem("INVALID_AGENT", "请选择已验证的百炼模型")
            spec.base_url = os.environ["MOSAIC_DEMO_URL"]
            spec.api_key_env = "MOSAIC_DEMO_TICKET"
        env = {key: os.environ[key] for key in spec.env_allowlist if key in os.environ}
        if spec.kind in {"codex", "dsh", "opencode", "claude"}:
            env.update(MOSAIC_TOKEN=self.token, MOSAIC_URL=self.url, MOSAIC_AGENT=spec.name)
            key = f"MOSAIC_{spec.kind.upper()}_BIN"
            if binary := shutil.which(os.environ.get(key, spec.kind)):
                env[key] = str(Path(binary).absolute())
            if spec.kind in {"opencode", "claude"} or spec.api_key_env == "MOSAIC_DEMO_TICKET":
                if (
                    not spec.model
                    or not spec.base_url
                    or spec.base_url != os.getenv("MOSAIC_DEMO_URL")
                    or not os.getenv("MOSAIC_DEMO_TICKET")
                ):
                    raise Problem(
                        "INVALID_GATEWAY",
                        "Harness requires configured private model gateway and model",
                    )
                if key not in env:
                    raise Problem("HARNESS_NOT_FOUND", f"Missing {spec.kind} binary")
                env.update(
                    MOSAIC_HARNESS_KEY=os.environ["MOSAIC_DEMO_TICKET"],
                    MOSAIC_HARNESS_URL=spec.base_url,
                    MOSAIC_HARNESS_MODEL=spec.model,
                )
        elif spec.kind == "llm":
            env.update(MOSAIC_TOKEN=self.token, MOSAIC_URL=self.url, MOSAIC_AGENT=spec.name)
            if spec.api_key_env == "MOSAIC_DEMO_TICKET":
                if (
                    not spec.base_url
                    or spec.base_url != os.getenv("MOSAIC_DEMO_URL")
                    or not os.getenv("MOSAIC_DEMO_TICKET")
                ):
                    raise Problem("INVALID_GATEWAY", "演示凭据只能发送至本节点的临时模型网关")
                env["MOSAIC_LLM_TOOLS"] = "1"
            if spec.base_url:
                env["MOSAIC_LLM_BASE_URL"] = spec.base_url
            if spec.model:
                env["MOSAIC_LLM_MODEL"] = spec.model
            if spec.system_prompt:
                env["MOSAIC_LLM_SYSTEM_PROMPT"] = spec.system_prompt
            if spec.api_key_env and spec.api_key_env in os.environ:
                env["MOSAIC_LLM_API_KEY"] = os.environ[spec.api_key_env]
        directory = Path(spec.workdir).expanduser().resolve(strict=True) if spec.workdir else None
        if env or directory:
            await self.pool.start(spec.name, spec.kind, workdir=directory, env=env)
        else:
            await self.pool.start(spec.name, spec.kind)

    def _notify_core_sync(self):
        if self.client and self.connected.is_set():

            async def _push():
                with suppress(Problem):
                    await self.sync()

            self.spawn(_push())

    async def add_agent(self, spec: AgentSpec) -> dict:
        if spec.name in self.specs:
            raise Problem("ALREADY_EXISTS", f"Agent already exists: {spec.name}")
        spec.tags = sorted({spec.kind, *spec.tags})
        await self._start_spec(spec)
        self.specs[spec.name] = spec
        self._save_specs()
        snaps = self.refresh()
        self.store.event({"type": "agent_added", "name": spec.name, "kind": spec.kind})
        self._notify_core_sync()
        return next(a for a in snaps if a["name"] == spec.name)

    async def update_agent(self, name: str, patch_obj: AgentUpdate) -> dict:
        if name not in self.specs:
            raise Problem("AGENT_NOT_FOUND", name)
        old = self.specs[name]
        merged = old.model_dump()
        updates = patch_obj.model_dump(exclude_unset=True)
        merged.update(updates)
        merged["name"] = name
        try:
            new_spec = AgentSpec.model_validate(merged)
        except ValidationError as exc:
            raise Problem("INVALID_AGENT", str(exc)) from exc
        new_spec.tags = sorted({new_spec.kind, *new_spec.tags})
        restart_fields = (
            "kind",
            "model",
            "base_url",
            "api_key_env",
            "system_prompt",
            "workdir",
            "env_allowlist",
        )
        needs_restart = any(getattr(old, f) != getattr(new_spec, f) for f in restart_fields)
        if needs_restart:
            for tid in list(self.runs):
                if name_of(self.store.get(tid)["target"]) == name:
                    self.cancel_here(tid)
            await self.pool.remove(name)
            try:
                await self._start_spec(new_spec)
            except Exception:
                await self._start_spec(old)
                raise
        self.specs[name] = new_spec
        self._save_specs()
        snaps = self.refresh()
        self.store.event({"type": "agent_updated", "name": name, "restarted": needs_restart})
        self._notify_core_sync()
        return next(a for a in snaps if a["name"] == name)

    async def remove_agent(self, name: str) -> dict:
        if name not in self.specs:
            raise Problem("AGENT_NOT_FOUND", name)
        for tid in list(self.runs):
            if name_of(self.store.get(tid)["target"]) == name:
                self.cancel_here(tid)
        await self.pool.remove(name)
        self.specs.pop(name, None)
        self._save_specs()
        self.refresh()
        self.store.event({"type": "agent_removed", "name": name})
        self._notify_core_sync()
        return {"name": name, "removed": True}

    async def start(self):
        for spec in self.specs.values():
            await self._start_spec(spec)
        self.refresh()
        self.spawn(self.maintenance())
        if self.client:
            self.spawn(self.heartbeats())
            self.spawn(self.receive())

    async def maintenance(self):
        while True:
            await asyncio.sleep(5)
            self.router.scheduler.prune()
            self.store.prune_sessions()

    async def close(self):
        self.shutting_down = True
        self.router.close()
        jobs = list(self.background)
        for job in jobs:
            if not job.cancelling():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await self.pool.close()
        if self.client:
            await self.client.aclose()
        self.store.close()

    def refresh(self):
        snapshots = []
        waiting = {p["target"] for p in self.gate.pending()}
        for agent in self.pool.list():
            name = agent["name"]
            spec = self.specs[name]
            uri = f"mosaic://{self.node}/{name}#{agent['instance_id']}"
            if uri in waiting and agent["state"] == "RUNNING":
                agent["state"] = "WAITING_APPROVAL"
            agent_card = card(self.url, self.node, spec)
            unavailable = None
            if spec.kind == "llm" and spec.api_key_env and not os.getenv(spec.api_key_env):
                unavailable = f"未配置 {spec.api_key_env}"
            if spec.kind == "dsh" and spec.api_key_env != "MOSAIC_DEMO_TICKET":
                if not shutil.which(os.getenv("MOSAIC_DSH_BIN", "dsh")):
                    unavailable = "未安装 dsh"
                elif "DEEPSEEK_API_KEY" not in spec.env_allowlist or not os.getenv(
                    "DEEPSEEK_API_KEY"
                ):
                    unavailable = "未配置或未授权 DEEPSEEK_API_KEY"
            snapshots.append(
                dict(
                    agent,
                    unavailable_reason=unavailable,
                    uri=uri,
                    tags=spec.tags,
                    description=agent_card.get("description", ""),
                    spec=spec.model_dump(mode="json", exclude_none=True),
                    card=agent_card,
                )
            )
        self.router.scheduler.register(self.node, snapshots, math.inf)
        return snapshots

    def status(self):
        return {
            "node": self.node,
            "state": self.state,
            "missed": self.missed,
            "agents": self.refresh(),
            "active": list(self.runs),
            "outbox": self.store.db.execute("SELECT count(*) FROM outbox").fetchone()[0],
        }

    async def control(self, name, action):
        if action in ("terminate", "restart"):
            for tid in list(self.runs):
                if name_of(self.store.get(tid)["target"]) == name:
                    self.cancel_here(tid)
        info = await self.pool.control(name, action)
        self.store.event(dict(type="state_changed", action=action, **info))
        return info

    def transition(self, state):
        if state != self.state:
            self.store.event({"type": "network", "previous": self.state, "state": state})
            self.state = state
            LOG.info("%s %s", self.node, state)
        if state == "CONNECTED":
            self.connected.set()
        else:
            self.connected.clear()

    async def request(self, path, body=None, timeout=2.0, *, method=None, params=None):
        if not self.client:
            raise Problem("OFFLINE", "Core unreachable")
        try:
            resp = await self.client.request(
                method or ("GET" if body is None else "POST"),
                path,
                json=body,
                params=params,
                timeout=timeout,
            )
            obj = resp.json()
            if resp.status_code >= 400:
                raise Problem(
                    obj.get("code", "CORE_ERROR"), str(obj.get("detail", resp.status_code))
                )
            return obj
        except (httpx.HTTPError, ValueError) as exc:
            raise Problem("OFFLINE", "Core connection failed") from exc

    async def sync(self):
        timeout = min(0.9, max(0.2, self.interval))
        reconnecting = not self.connected.is_set()
        if reconnecting:
            await self.request("/health", timeout=timeout)
            self.transition("RECONCILING")
        while True:
            rows = self.store.outgoing()
            self.seq += 1
            self.sample = self.sampler.sample()
            reply = await self.request(
                "/internal/register",
                dict(
                    self.key,
                    agents=self.refresh(),
                    summaries=rows,
                    running=sorted(self.imported),
                    seq=self.seq,
                    sample=self.sample,
                    active_leases=list(self.active_leases),
                    tools=self.tool_versions,
                    instances=self.instances,
                ),
                timeout,
            )
            if self.epoch and self.epoch != reply["epoch"]:
                self.transition("RECONCILING")
                self.abort_imports()
            # If a cancel or lease termination was lost with the connection, fence
            # stale imported tasks before returning to online operation.
            for tid in reply["revoked"]:
                self.cancel_here(tid, "LEASE_EXPIRED")
            self.epoch = reply["epoch"]
            self.store.acknowledge(reply["ack"])
            if len(rows) < 128 or not reconnecting:
                break
        self.missed = 0
        self.transition("CONNECTED")

    async def heartbeats(self):
        backoff = 1
        while True:
            start = time.monotonic()
            try:
                await self.sync()
                backoff = 1
            except Problem as exc:
                self.missed += 1
                if self.missed == 1:
                    self.store.event({"type": "heartbeat_lost", "error": exc.code})
                if self.missed >= 3 or self.state == "RECONCILING":
                    self.transition("DEGRADED_LOCAL")
                    self.abort_imports()
            if self.connected.is_set():
                await asyncio.sleep(max(0, self.interval - (time.monotonic() - start)))
            else:
                await asyncio.sleep(backoff)
                backoff = min(30, backoff * 2)

    def abort_imports(self):
        for tid in list(self.imported):
            self.cancel_here(tid, "LEASE_EXPIRED")

    async def receive(self):
        while True:
            await self.connected.wait()
            try:
                item = await self.request("/internal/pull", self.key, 3)
                if not self.connected.is_set():
                    continue
                match item["op"]:
                    case "execute":
                        row = item["row"]
                        tid = row["task_id"]
                        existing = self.store.get(tid)
                        if existing and row["attempt"] <= existing.get("attempt", 1):
                            if existing["state"] in FINAL:
                                self.spawn(self.report(existing))
                            continue
                        if existing:
                            old = self.runs.get(tid)
                            self.cancel_here(tid, "REPLACED")
                            if old:
                                await asyncio.gather(old, return_exceptions=True)
                            self.store.restart(row)
                        else:
                            self.store.start(row)
                        req = a2a.SendMessageRequest.model_validate(item["request"])
                        call = decode_send(req.params, row["session_id"])
                        self.imported.add(tid)
                        if item.get("workspace_job"):
                            row = dict(row, workspace_job=item["workspace_job"])
                        if item.get("coordinator"):
                            row = dict(row, coordinator=item["coordinator"])
                        if item.get("send_lease"):
                            row = dict(row, send_lease=item["send_lease"])
                        self.dispatch(row, call, item["remaining_ms"], item.get("resume_from"))
                    case "control":
                        self.spawn(self.apply_control(item))
                    case "agent_manage":
                        self.spawn(self.apply_agent_manage(item))
                    case "cancel" | "decision":
                        tid = item["task_id"]
                        if (
                            tid not in self.imported
                            or self.store.get(tid)["attempt"] != item["attempt"]
                        ):
                            continue
                        if item["op"] == "cancel":
                            self.cancel_here(tid)
                        else:
                            self.gate.decide(
                                tid, item["approve"], item["actor"], item.get("approval_id")
                            )
            except (Problem, GateError) as exc:
                if exc.code not in {"OFFLINE", "NOT_REGISTERED"}:
                    self.store.event({"type": "delivery_error", "error": exc.code})
                await asyncio.sleep(0.15)

    async def apply_control(self, item):
        reply = dict(self.key, id=item["id"])
        try:
            reply["result"] = await self.control(item["name"], item["action"])
        except PoolError as exc:
            reply["error"] = exc.code
        with suppress(Problem):
            await self.request("/internal/controlled", reply)

    async def apply_agent_manage(self, item):
        reply = dict(self.key, id=item["id"])
        try:
            action = item["action"]
            if action == "add":
                spec = AgentSpec.model_validate(item["payload"])
                reply["result"] = await self.add_agent(spec)
            elif action == "update":
                patch_obj = AgentUpdate.model_validate(item["payload"])
                reply["result"] = await self.update_agent(item["name"], patch_obj)
            elif action == "remove":
                reply["result"] = await self.remove_agent(item["name"])
            else:
                reply["error"] = "INVALID_ACTION"
        except (Problem, PoolError) as exc:
            reply["error"] = exc.code
        except ValidationError:
            reply["error"] = "INVALID_AGENT"
        with suppress(Problem):
            await self.request("/internal/controlled", reply)

    def online(self):
        if not self.connected.is_set():
            raise Problem("OFFLINE", "Remote IPC unavailable in local mode")

    async def shared(self, ns, key=None, write=None):
        if self.connected.is_set():
            path = "/v1/state/" + quote(ns, safe=":")
            if key is not None:
                path += "/" + quote(key, safe=":")
            if write is not None:
                return await self.request(path, write.model_dump(), method="PUT")
            return await self.request(path)
        if not ns.startswith("local:"):
            raise Problem("OFFLINE", "Global shared state requires a live Core")
        if write is not None:
            return self.store.state_put(ns, key, **write.model_dump())
        return self.store.state_list(ns) if key is None else self.store.state_get(ns, key)

    def local_memory(self, scope, owner):
        return self.client is None or (scope == "session" and owner.startswith("l-"))

    async def checkpoint(self, tid, cp):
        if not tid.startswith("l-"):
            self.online()
            return await self.request(f"/v1/tasks/{tid}/checkpoint", cp.model_dump())
        result = self.store.checkpoint(tid, **cp.model_dump())
        if tid in self.working:
            self.working[tid]["state"] = cp.state
        return result

    async def resume(self, tid):
        if not tid.startswith("l-"):
            self.online()
            return await self.request(f"/v1/tasks/{tid}/resume", {})
        self.refresh()
        return self.router.resume(tid)

    async def discover(self, capability=None):
        self.refresh()
        agents = self.router.scheduler.discover(capability)
        if self.connected.is_set():
            try:
                others = await self.request("/v1/discover", timeout=1)
                for a in others:
                    if node_of(a["uri"]) == self.node:
                        continue
                    if not capability or capability.removeprefix("@") in a["tags"]:
                        a["card"]["url"] = f"{self.url}/a2a/{node_of(a['uri'])}/{a['name']}"
                        agents.append(a)
            except Problem:
                pass
        return agents

    async def session(self, spec: Session, *, remote_parent=False):
        self.refresh()
        if node_of(spec.source) == "local":
            spec.source = spec.source.replace("mosaic://local/", f"mosaic://{self.node}/")
        if node_of(spec.source) != self.node:
            raise Problem("INVALID_SOURCE", "Source must be hosted by this daemon")
        spec.source = self.router.scheduler.resolve(self.node, spec.source)["uri"]
        dest = node_of(spec.target)
        if not remote_parent and (
            dest in ("local", self.node) or (dest == "any" and not self.connected.is_set())
        ):
            return self.router.session(spec)
        self.online()
        session = await self.request("/v1/sessions", spec.model_dump())
        if not remote_parent and node_of(session["target"]) == self.node:
            return self.router.session(spec.model_copy(update={"target": session["target"]}))
        return session

    async def rpc(self, obj, timeout=2):
        self.online()
        reply = await self.request("/rpc", obj, timeout)
        if err := reply.get("error"):
            raise Problem(err.get("data", {}).get("code", "RPC_ERROR"), err["message"])
        return read_task(reply["result"])

    async def send(self, call: Send):
        if call.session_id.startswith("l-"):
            self.refresh()
            parsed = a2a.SendMessageRequest.model_validate(rpc_send(call))
            return await self.router.send(decode_send(parsed.params, call.session_id))
        return await self.rpc(rpc_send(call), call.timeout_ms / 1000 + 2 if call.blocking else 2)

    async def query(self, tid, cancel=False):
        if tid.startswith("l-"):
            row = self.router.abort(tid) if cancel else self.router.poll(tid)
            if row["state"] not in FINAL and any(p["task_id"] == tid for p in self.gate.pending()):
                row["state"] = "input-required"
            return row
        return await self.rpc(rpc_query(tid, cancel))

    def dispatch(self, row, call, remaining=None, resume_from=None):
        tid = row["task_id"]
        self.working[tid] = {
            "payload": call.payload.body(),
            "state": resume_from["state"] if resume_from else None,
            "step": resume_from["step"] if resume_from else 0,
        }
        job = self.spawn(self.execute(row, call, remaining, resume_from))
        self.runs[tid] = job

        def cleanup(done):
            if self.runs.get(tid) is done:
                self.runs.pop(tid, None)
                self.working.pop(tid, None)

        job.add_done_callback(cleanup)

    def stop(self, row):
        if (job := self.runs.get(row["task_id"])) and not job.cancelling():
            job.cancel()

    def cancel_here(self, tid, error="CANCELED"):
        if tid in self.imported:
            row = self.store.end(tid, "canceled", error=error)
            self.imported.discard(tid)
            self.stop(row)
            # execute() reports terminal state after the worker has actually stopped.
            if tid not in self.runs and not self.shutting_down and self.connected.is_set():
                self.spawn(self.report(row))
        elif tid in self.router.pending:
            self.router.abort(tid, error)

    def audit(self, event):
        tid = event["task_id"]
        if event["type"] == "approval_needed":
            self.store.before_approval(tid, event)
        self.store.event(event)
        if event["type"] == "approval_needed" and tid in self.imported:
            row = self.store.get(tid)
            row.update(state="input-required", approval=event)
            self.spawn(self.report(row))
        elif tid in self.imported and event["type"] in {
            "approval_decided",
            "policy_allow",
            "policy_deny",
        }:
            fields = {
                k: v
                for k, v in event.items()
                if k in {"type", "decision", "approval_id", "actor", "level"}
            }
            self.spawn(self.relay(self.store.get(tid), fields))

    async def relay(self, row, fields):
        # Streaming telemetry must never turn a successful command into a failed job.
        with suppress(Problem):
            await self.request(
                "/internal/event",
                dict(self.key, task_id=row["task_id"], attempt=row["attempt"], **fields),
            )

    async def adapter_event(self, row, event):
        kind = event["event"]
        tid = row["task_id"]
        working = self.working[tid]
        if kind == "checkpoint":
            last = self.store.latest(tid)
            step = max(event["step"], last["step"] + 1 if last else 0)
            cp = {"step": step, "state": event["state"], "attempt": row["attempt"]}
            if tid in self.imported:
                await self.request(f"/v1/tasks/{tid}/checkpoint", cp)
            self.store.checkpoint(tid, **cp)
            working.update(step=step, state=event["state"])
        elif kind in {"output_delta", "tool_call", "tool_notice"}:
            fields = {k: v for k, v in event.items() if k in {"text", "stream", "tool", "call_id"}}
            fields["type"] = kind
            if "text" in fields:
                fields["text"] = self.events.redact(fields["text"])
            self.events.emit(
                dict(
                    fields,
                    task_id=tid,
                    target=row["target"],
                    source=row["source"],
                    attempt=row["attempt"],
                )
            )
            if tid in self.imported:
                await self.relay(row, fields)
            if kind == "tool_call":
                try:
                    level = await self.gate.tool(
                        tid, row["source"], row["target"], event["tool"], event["args"]
                    )
                    self.check_target(row)
                    return {"approved": True, "level": level}
                except GateError as exc:
                    return {"approved": False, "error": exc.code}
        return {"approved": True}

    async def report(self, row):
        # Retry only the receipt. The worker is never dispatched again.
        while self.connected.is_set() and not self.shutting_down:
            if row["state"] == "input-required" and row["task_id"] not in self.imported:
                return
            try:
                await self.request("/internal/receipt", dict(self.key, task=task_wire(row)))
                return
            except Problem as exc:
                if exc.code != "OFFLINE":
                    return
                await asyncio.sleep(0.2)

    def check_target(self, row):
        name = name_of(row["target"])
        if not any(a["uri"] == row["target"] for a in self.refresh()):
            raise Problem("STALE_INSTANCE", "Target instance no longer exists")
        return name

    async def run_steps(self, row, name, resume_from):
        tid = row["task_id"]
        working = self.working[tid]
        body = working["payload"]
        steps = body["steps"]
        count = steps if isinstance(steps, int) else len(steps)
        executed = []
        if working["step"] > count:
            raise Problem("CHECKPOINT_CONFLICT", "Checkpoint exceeds step count")
        for step in range(working["step"] + 1, count + 1):
            self.check_target(row)
            part = {k: v for k, v in body.items() if k in {"delay_ms", "fault"}}
            part["text"] = body["text"] if isinstance(steps, int) else steps[step - 1]
            part["step"] = step
            if resume_from and not executed:
                part["resume_from"] = resume_from
            result = await self.pool.run(name, part)
            self.store.event(
                {"type": "mock_step", "task_id": tid, "step": step, "attempt": row["attempt"]}
            )
            # A remote step may advance only after the Core has durably accepted it.
            cp = {"state": result, "step": step, "attempt": row["attempt"]}
            if tid in self.imported:
                await self.request(f"/v1/tasks/{tid}/checkpoint", cp)
            self.store.checkpoint(tid, **cp)
            await self.adapter_event(
                row, {"event": "output_delta", "text": result["text"] + "\n", "stream": "stdout"}
            )
            working.update(state=result, step=step)
            executed.append(step)
        return dict(
            working["state"],
            executed_steps=executed,
            resumed_from=resume_from["step"] if resume_from else None,
        )

    async def work(self, row, call, resume_from):
        name = self.check_target(row)
        if row.get("workspace_job") and row["task_id"] in self.imported:
            if row["workspace_job"]["op"] == "asset":
                from .assets import store

                job = row["workspace_job"]
                return store(self.store.db, job["value"], job["ref"])
            if row["workspace_job"]["op"] == "graph":
                from .assets import execute

                return await execute(self, row["workspace_job"])
            if row["workspace_job"]["op"] == "bench":
                from .bench_ops import operate

                return await operate(self, row["workspace_job"])
            if row["workspace_job"].get("image"):
                from .source_task import operate

                return await operate(self, row["workspace_job"])
            return self.effects.handle(row["workspace_job"], self.node)
        body = self.working[row["task_id"]]["payload"]
        kind = self.specs[name].kind
        if ("argv" in body) != (self.specs[name].kind == "cli"):
            raise Problem("WRONG_ADAPTER", "Expected argv for CLI and text for other adapters")
        level = await self.gate.authorize(row["task_id"], row["source"], row["target"], body)
        self.check_target(row)
        if kind != "mock" and set(body) - {"text", "argv"}:
            raise Problem(
                "WRONG_ADAPTER", "Faults, forwarding and mock steps are only for mock agents"
            )
        if call.payload.steps:
            result = await self.run_steps(row, name, resume_from)
        else:
            if resume_from and "argv" not in body:
                body["resume_from"] = resume_from
            if kind in {"llm", "dsh", "opencode", "claude"} and row.get("coordinator"):
                body["coordinator"] = row["coordinator"]
                body["task_id"] = row["task_id"]
            if kind in {"codex", "dsh", "opencode", "claude"}:
                body["task_id"] = row["task_id"]
                body["session_id"] = row["session_id"]
            if kind == "mock":
                if os.getenv("MOSAIC_OFFLINE_DEMO") == "1" and row.get("coordinator"):
                    from .demo_scenario import result as demo_result

                    body["text"] = demo_result(name, body["text"])
                    body["delay_ms"] = 700
                result = await self.pool.run(name, body)
                self.events.emit(
                    {
                        "type": "output_delta",
                        "text": result["text"],
                        "stream": "stdout",
                        "task_id": row["task_id"],
                        "target": row["target"],
                    }
                )
            else:
                result = await self.pool.run(
                    name, body, on_event=lambda event: self.adapter_event(row, event)
                )
        result["level"] = level
        if call.payload.forward:
            # Mock issues a real nested IPC after the worker has released its stdio slot.
            target, *rest = call.payload.forward
            remote = row["task_id"] in self.imported
            if not remote and node_of(target) not in {"local", self.node}:
                raise Problem("CHAIN_SCOPE", "Use a Core session for distributed chains")
            sub = await self.session(
                Session(source=row["target"], target=target), remote_parent=remote
            )
            nested = Send(
                session_id=sub["session_id"],
                parent_id=row["task_id"],
                payload=Payload(
                    text=result["text"],
                    forward=rest,
                    forward_async=call.payload.forward_async,
                    delay_ms=call.payload.delay_ms,
                ),
                timeout_ms=call.timeout_ms,
                blocking=not call.payload.forward_async,
            )
            child = await self.send(nested)
            result["child_id"] = child["task_id"]
            if child.get("error"):
                raise Problem(child["error"], "Nested call failed")
        return result

    async def execute(self, row, call, remaining, resume_from):
        tid = row["task_id"]
        state, result, error = "completed", None, None
        try:
            async with asyncio.timeout(remaining / 1000 if remaining else None):
                if lease := row.get("send_lease"):
                    from .resources import local_check

                    lid = lease["lease_id"]
                    if (
                        lease["boot_id"] != self.key["boot"]
                        or lease["node"] != self.node
                        or lease["tool"] != "legacy.send"
                    ):
                        raise Problem("STALE_LEASE", tid)
                    if local_check(
                        self.sample,
                        lease["profile"],
                        self.active_leases.values(),
                        development=self.light,
                    ):
                        raise Problem("LOCAL_BUSY", tid)
                    self.active_leases[lid] = lease["profile"]
                    try:
                        if not (
                            await self.request("/internal/started", dict(self.key, lease_id=lid))
                        )["accepted"]:
                            raise Problem("STALE_LEASE", tid)
                        result = await self.work(row, call, resume_from)
                    finally:
                        self.active_leases.pop(lid, None)
                else:
                    result = await self.work(row, call, resume_from)
        except asyncio.CancelledError:
            state, error = "canceled", "CANCELED"
        except (Problem, ScheduleError, PoolError, GateError) as exc:
            state, error = "failed", exc.code
        except TimeoutError:
            state, error = "failed", "TIMEOUT"
        except Exception:
            LOG.exception("execution failed: %s", tid)
            state, error = "failed", "INTERNAL"
        if remaining is None:
            self.router.finish(tid, state, result, error)
        else:
            self.imported.discard(tid)
            last = self.store.end(tid, state, result, error)
            if not self.shutting_down:
                await self.report(last)

    def pending(self):
        return self.gate.pending()

    def decide(self, tid, decision: Decision):
        return self.gate.decide(tid, decision.approve, decision.actor, decision.approval_id)
