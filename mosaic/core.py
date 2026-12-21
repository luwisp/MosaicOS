"""Central directory and relay. A node only needs an outgoing connection to Core."""

import asyncio
import secrets
import time
from collections import defaultdict
from contextlib import suppress
from typing import Literal

from a2a import types as a2a
from pydantic import Field, ValidationError

from .events import Events
from .protocol import (
    FINAL,
    Decision,
    Name,
    Problem,
    Send,
    Strict,
    Trigger,
    node_of,
    read_task,
    rpc_send,
)
from .router import Router
from .runs import Runs
from .scheduler import DispatchQueue, ScheduleError
from .store import Store


class NodeKey(Strict):
    node: Name
    boot: Name


class Snapshot(NodeKey):
    seq: int = 0
    sample: dict | None = None
    active_leases: list[Name] = Field(default_factory=list)
    tools: dict[str, str] = Field(default_factory=dict)
    instances: int = Field(1, ge=1, le=16)
    running: list[Name] = Field(default_factory=list, max_length=10000)
    agents: list[dict] = Field(max_length=512)
    summaries: list[dict] = Field(default_factory=list, max_length=128)


class Receipt(NodeKey):
    task: a2a.Task


class StreamEvent(NodeKey):
    task_id: Name
    attempt: int
    type: Literal[
        "output_delta",
        "tool_call",
        "tool_notice",
        "approval_decided",
        "policy_deny",
        "policy_allow",
    ]
    text: str = Field("", max_length=262144)
    stream: Literal["stdout", "stderr", "thought"] = "stdout"
    tool: str | None = None
    call_id: str | None = None
    approval_id: Name | None = None
    decision: str | None = None
    actor: str | None = None
    level: str | None = None


class ControlReply(NodeKey):
    id: Name
    result: dict | None = None
    error: str | None = None


class Core:
    def __init__(
        self,
        path,
        lease=9.0,
        *,
        policy: Literal["fifo", "static", "static_aging", "mlfq"] = "mlfq",
        max_inflight: int = 4,
        aging_s: float = 2.0,
        threshold_s: float = 0.5,
        release_on_approval: bool = False,
        **limits,
    ):
        self.store = Store(path)
        self.release_on_approval = release_on_approval
        self.controls = {}
        self.events = Events()
        self.store.publish = self.events.emit
        self.lease = lease
        self.router = Router(
            self.store, self.dispatch, self.stop, local=False, on_finish=self.finished, **limits
        )
        self.scheduler = self.router.scheduler
        self.owner = {}
        self.queue_config = {
            "policy": policy,
            "max_inflight": max_inflight,
            "aging_s": aging_s,
            "threshold_s": threshold_s,
        }
        DispatchQueue(**self.queue_config)
        self.queues = defaultdict(lambda: DispatchQueue(**self.queue_config))
        self.wake = asyncio.Event()
        self.approvals = {}
        self.epoch = secrets.token_hex(16)
        self.jobs = {}
        self.node_samples = {}
        self.runs = Runs(self)
        from .coordinator import Coordinator
        from .goals import Goals

        self.goals = Goals(self)
        self.coordinator = Coordinator(self)

    async def start(self):
        self.sweeper = asyncio.create_task(self.sweep())
        self.runs.start()
        self.coordinator.start()

    async def close(self):
        self.sweeper.cancel()
        with suppress(asyncio.CancelledError):
            await self.sweeper
        await self.coordinator.close()
        await self.runs.close()
        self.router.close()
        self.store.close()

    def expire(self):
        for node in self.scheduler.expire():
            self.store.event({"type": "lease_expired", "node": node})
            self.owner.pop(node, None)
            self.goals.placement.disconnect(node)
            for job in self.scheduler.active():
                if node in {node_of(job["source"]), node_of(job["target"])}:
                    self.router.abort(job["task_id"], "LEASE_EXPIRED")
            self.queues.pop(node, None)

    def finished(self, row):
        q = self.queues.get(node_of(row["target"]))
        if q:
            q.release(row["task_id"], reason=row["state"])
        self.approvals.pop(row["task_id"], None)
        self.wake.set()

    def add_trigger(self, spec: Trigger):
        self.scheduler.session_record(spec.session_id)
        if spec.after_task_id:
            self.router.poll(spec.after_task_id)
        result = self.store.trigger_add(spec)
        self.wake.set()
        return result

    async def fire_due(self):
        now = time.time()
        for trigger in self.store.triggers(now):
            if trigger["kind"] == "dependency":
                parent = self.router.poll(trigger["after_task_id"])
                if parent["state"] != trigger["on_state"]:
                    self.store.trigger_done(trigger, error="STATE_MISMATCH")
                    continue
            # A retry after a crash between admission and acknowledgement reuses
            # the same message ID and cannot spend a second turn or run twice.
            message_id = f"trigger-{trigger['id']}-{trigger['next_run_at']}"
            call = Send(
                session_id=trigger["session_id"],
                payload=trigger["payload"],
                priority=trigger["priority"],
                blocking=False,
                message_id=message_id,
            )
            try:
                row = await self.router.send(call)
            except (Problem, ScheduleError) as exc:
                if exc.code in {"NODE_OFFLINE", "AGENT_UNAVAILABLE", "RATE_LIMIT"}:
                    continue
                self.store.trigger_done(trigger, error=exc.code)
            else:
                next_run = None
                if trigger["kind"] == "timer":
                    # Coalesce missed intervals, retaining the requested periodic phase.
                    interval = trigger["interval_s"]
                    next_run = now + interval - (now - trigger["next_run_at"]) % interval
                self.store.trigger_done(trigger, next_run, task_id=row["task_id"])

    async def sweep(self):
        maintenance = 0
        while True:
            self.wake.clear()
            self.expire()
            if time.monotonic() >= maintenance:
                self.scheduler.prune()
                self.store.prune_sessions()
                for queue in self.queues.values():
                    queue.prune()
                maintenance = time.monotonic() + 5
            await self.fire_due()
            self.goals.tick()
            with suppress(TimeoutError):
                await asyncio.wait_for(self.wake.wait(), min(0.25, self.lease / 4))

    def check(self, key: NodeKey):
        self.expire()
        if self.owner.get(key.node) != key.boot:
            raise Problem("NOT_REGISTERED", "Missing or replaced lease")

    def register(self, snap: Snapshot):
        self.expire()
        node = snap.node
        if self.owner.get(node, snap.boot) != snap.boot:
            raise Problem("NODE_IN_USE", "A different daemon holds this lease")
        for row in snap.summaries:
            if (
                not isinstance(row.get("task_id"), str)
                or not row["task_id"].startswith("l-")
                or row.get("state") not in FINAL
                or any(
                    not str(row.get(k, "")).startswith(f"mosaic://{node}/")
                    for k in ("target", "source")
                )
            ):
                raise Problem("INVALID_SUMMARY", "Expected a terminal local task")
        for agent in snap.agents:
            try:
                a2a.AgentCard.model_validate(agent.get("card"))
            except ValidationError as exc:
                raise Problem("INVALID_AGENT", "An A2A Agent Card is required") from exc
        if snap.sample is not None:
            self.node_samples[node] = {
                "sample": dict(snap.sample),
                "updated_at": time.time(),
                "instances": snap.instances,
                "active_leases": list(snap.active_leases),
            }
            if node in self.goals.hosts and not self.goals.update(snap):
                raise Problem("STALE_SAMPLE", "拒绝重复或陈旧心跳")
        self.scheduler.register(node, snap.agents, self.lease)
        if node not in self.owner:
            self.store.event({"type": "registered", "node": node})
        self.owner[node] = snap.boot
        count = self.store.merge(node, snap.summaries)
        if count:
            self.store.event({"type": "merged", "node": node, "count": count})
        if self.events.listeners:
            self.events.emit({"type": "topology", "node": node, "nodes": self.scheduler.topology()})
        return {
            "ack": [row["task_id"] for row in snap.summaries],
            "revoked": [tid for tid in snap.running if tid not in self.router.pending],
            "merged": count,
            "epoch": self.epoch,
        }

    def dispatch(self, row, call, resume_from=None):
        node = node_of(row["target"])
        item = {
            "op": "execute",
            "workspace_job": self.jobs.pop(row["task_id"], None),
            "row": row,
            "coordinator": getattr(call, "_coord", None),
            "request": rpc_send(call),
            "resume_from": resume_from,
        }
        if self.goals.admit_send(node, item):
            return
        self.queues[node].put_nowait(item)

    def stop(self, row):
        tid = row["task_id"]
        self.approvals.pop(tid, None)
        node = node_of(row["target"])
        self.goals.draining(tid)
        if node in self.owner:
            self.queues[node].put_nowait(
                {"op": "cancel", "task_id": tid, "attempt": row["attempt"]}
            )

    async def control(self, node, name, action):
        self.expire()
        if node not in self.owner:
            raise Problem("NODE_OFFLINE", "No live daemon")
        uid = secrets.token_hex(12)
        future = asyncio.get_running_loop().create_future()
        self.controls[uid] = (node, future)
        self.queues[node].put_nowait({"op": "control", "id": uid, "name": name, "action": action})
        try:
            reply = await asyncio.wait_for(future, 8)
        except TimeoutError:
            raise Problem("CONTROL_TIMEOUT", "No confirmation from daemon") from None
        finally:
            self.controls.pop(uid, None)
        if reply.error:
            raise Problem(reply.error, "Daemon rejected process control")
        self.store.event({"type": "state_changed", "node": node, "name": name, "action": action})
        return reply.result

    async def manage_agent(
        self, node: str, action: str, name: str | None = None, payload: dict | None = None
    ):
        self.expire()
        if node not in self.owner:
            raise Problem("NODE_OFFLINE", "No live daemon")
        uid = secrets.token_hex(12)
        future = asyncio.get_running_loop().create_future()
        self.controls[uid] = (node, future)
        self.queues[node].put_nowait(
            {"op": "agent_manage", "id": uid, "action": action, "name": name, "payload": payload}
        )
        try:
            reply = await asyncio.wait_for(future, 15)
        except TimeoutError:
            raise Problem("CONTROL_TIMEOUT", "No confirmation from daemon") from None
        finally:
            self.controls.pop(uid, None)
        if reply.error:
            raise Problem(reply.error, f"Daemon rejected agent {action}: {reply.error}")
        self.store.event(
            {"type": f"agent_{action}", "node": node, "name": name or (payload or {}).get("name")}
        )
        return reply.result

    def controlled(self, reply: ControlReply):
        self.check(reply)
        node, future = self.controls.get(reply.id, (None, None))
        if node == reply.node and not future.done():
            future.set_result(reply)
            return {"accepted": True}
        return {"accepted": False}

    def stream_event(self, data: StreamEvent):
        self.check(data)
        tid = data.task_id
        row = self.router.poll(tid)
        if data.node != node_of(row["target"]) or data.attempt != row.get("attempt", 1):
            raise Problem("WRONG_TARGET", "Foreign or stale event")
        event = data.model_dump(exclude={"boot"}, exclude_none=True, exclude_unset=True)
        event.update(target=row["target"], source=row["source"])
        if data.type in {"approval_decided", "policy_deny", "policy_allow"}:
            prompt = self.approvals.get(tid)
            if (
                data.type == "approval_decided"
                and prompt
                and prompt.get("approval_id") == data.approval_id
            ):
                self.approvals.pop(tid, None)
            self.store.event(event)
        elif tid in self.router.pending:
            self.events.emit(event)
        return {"accepted": True}

    async def pull(self, key: NodeKey):
        self.check(key)
        queue = self.queues[key.node]
        try:
            async with asyncio.timeout(1.0):
                while True:
                    item = await queue.get()
                    self.check(key)
                    if item["op"] in {"control", "agent_manage"}:
                        if item["id"] in self.controls:
                            return item
                        continue
                    if item["op"] == "cancel":
                        return item
                    tid = item["row"]["task_id"] if item["op"] == "execute" else item["task_id"]
                    if tid in self.router.pending:
                        if item["op"] == "execute":
                            grant = item.get("send_lease") or (item.get("workspace_job") or {}).get(
                                "lease"
                            )
                            if grant and not self.goals.placement.claim(
                                grant["lease_id"], key.node, key.boot
                            ):
                                self.router.abort(tid, "STALE_LEASE")
                                continue
                            item["row"]["dispatched_at"] = time.time()
                            self.store.update_task(item["row"])
                            if hook := self.runs.dispatch_hooks.pop(tid, None):
                                step, emit = hook
                                step.update(
                                    state="running", dispatched_at=item["row"]["dispatched_at"]
                                )
                                emit("dispatched", task_id=tid, dispatched_at=step["dispatched_at"])
                            item["remaining_ms"] = max(
                                1,
                                int(
                                    1000
                                    * (
                                        self.router.timers[tid].when()
                                        - asyncio.get_running_loop().time()
                                    )
                                ),
                            )
                        return item
                    elif item["op"] == "execute":
                        queue.release(tid)
        except TimeoutError:
            return {"op": "idle"}

    def receipt(self, data: Receipt):
        self.check(data)
        update = read_task(data.task)
        tid = update["task_id"]
        row = self.router.poll(tid)
        if node_of(row["target"]) != data.node or row["target"] != update.get("target"):
            raise Problem("WRONG_TARGET", "Receipt from another target")
        if update.get("attempt", 1) != row.get("attempt", 1):
            return {"accepted": False}
        if update["state"] in FINAL:
            self.goals.received(tid, update)
        if row["state"] != "working":
            return {"accepted": False}
        if update["state"] == "input-required":
            prompt = update.get("approval")
            if not isinstance(prompt, dict) or not isinstance(
                prompt.get("expires_at"), (float, int)
            ):
                raise Problem("INVALID_APPROVAL", "Expected a pending approval and expiry")

            if (prompt.get("task_id"), prompt.get("target"), prompt.get("source")) != (
                tid,
                row["target"],
                row["source"],
            ):
                raise Problem("INVALID_APPROVAL", "Approval does not match routing")
            current = self.approvals.get(tid)
            if not current or (
                current.get("decided") and current.get("approval_id") != prompt.get("approval_id")
            ):
                if self.release_on_approval:
                    self.queues[data.node].release(tid, reason="approval")
                self.store.before_approval(tid, prompt)
                self.approvals[tid] = prompt
                self.store.event(dict(prompt, type="approval_needed"))
        elif update["state"] in FINAL:
            self.approvals.pop(tid, None)
            result = update.get("result") or {}
            if (
                "pid" in result
                and "text" in result
                and not row.get("steps")
                and "returncode" not in result
            ):
                self.events.emit(
                    {
                        "type": "output_delta",
                        "task_id": tid,
                        "target": row["target"],
                        "stream": "stdout",
                        "text": result["text"],
                    }
                )
            self.router.finish(tid, update["state"], update.get("result"), update.get("error"))
        else:
            raise Problem("INVALID_STATE", "Expected approval or terminal result")
        return {"accepted": True}

    def pending(self):
        return [
            p
            for p in self.approvals.values()
            if not p.get("decided") and p["expires_at"] > time.time()
        ]

    def decide(self, tid, decision: Decision):
        prompt = self.approvals.get(tid)
        if (
            not prompt
            or prompt not in self.pending()
            or (decision.approval_id and decision.approval_id != prompt.get("approval_id"))
        ):
            raise Problem("APPROVAL_NOT_FOUND", "Approval is closed or expired")
        event = dict(type="decision_sent", task_id=tid, **decision.model_dump())
        event["approval_id"] = prompt.get("approval_id")
        self.store.event(event)
        prompt["decided"] = True
        self.queues[node_of(prompt["target"])].put_nowait(
            dict(op="decision", attempt=self.router.poll(tid)["attempt"], **event)
        )
        return event

    def poll(self, tid):
        row = self.router.poll(tid)
        if tid in self.approvals and not self.approvals[tid].get("decided"):
            row["state"] = "input-required"
        return row
