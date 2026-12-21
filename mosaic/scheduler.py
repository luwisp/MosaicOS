"""Single-event-loop scheduling shared by the Core and the local Daemon."""

import asyncio
import heapq
import json
import math
import re
import time
from collections import defaultdict, deque
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Literal
from uuid import uuid4

_ID = r"[\w.-]+"
_URI = re.compile(rf"mosaic://({_ID})/(@?{_ID})(?:#({_ID}))?")


class ScheduleError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass
class _Lease:
    agents: list[dict]
    deadline: float
    reported: bool = False


@dataclass
class _Session:
    session_id: str
    source: str
    target: str
    deadline: float
    max_turns: int
    turns: int = 0
    recent: deque[float] = field(default_factory=deque)


@dataclass
class _Flight:
    task: dict
    ancestors: tuple[str, ...]
    budgets: dict[str, _Session]


def _valid_id(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(_ID, value) is not None


def _parse(uri: str) -> tuple[str, str, str | None]:
    match = _URI.fullmatch(uri) if isinstance(uri, str) else None
    if not match or (match[2].startswith("@") and match[3]):
        raise ScheduleError("INVALID_URI", f"Invalid Mosaic URI: {uri}")
    return match[1], match[2], match[3]


class Scheduler:
    """All mutations are synchronous so admission never yields between checking and committing."""

    def __init__(
        self,
        max_hops: int = 5,
        rate_limit: int = 30,
        rate_window: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        if max_hops < 1 or rate_limit < 1 or rate_window <= 0 or not math.isfinite(rate_window):
            raise ValueError("Invalid hop or rate limit")
        self.max_hops = max_hops
        self.rate_limit = rate_limit
        self.rate_window = rate_window
        self._clock = clock
        self._nodes: dict[str, _Lease] = {}
        self._sessions: dict[str, _Session] = {}
        self._active: dict[str, _Flight] = {}

    def register(self, node: str, agents: list[dict], lease_seconds: float) -> None:
        """Validate the complete snapshot before replacing the previous heartbeat."""
        if not _valid_id(node) or node in {"local", "any"}:
            raise ScheduleError("INVALID_AGENT", f"Invalid or reserved node name: {node}")
        if not lease_seconds > 0:
            raise ScheduleError("INVALID_BUDGET", "Lease must be positive")
        seen = set()
        snapshot = deepcopy(agents)
        for agent in snapshot:
            if not isinstance(agent, dict) or not isinstance(agent.get("state"), str):
                raise ScheduleError("INVALID_AGENT", "Agent needs a state")
            name = agent.get("name", "")
            instance = agent.get("instance_id", "")
            tags = agent.get("tags")
            uri = f"mosaic://{node}/{name}#{instance}"
            if (
                not _valid_id(name)
                or not _valid_id(instance)
                or not isinstance(tags, list)
                or any(not isinstance(tag, str) for tag in tags)
                or agent.get("uri", uri) != uri
                or uri in seen
            ):
                raise ScheduleError("INVALID_AGENT", f"Invalid or duplicate identity: {uri}")
            agent["uri"] = uri
            seen.add(uri)
        self._nodes[node] = _Lease(snapshot, self._clock() + lease_seconds)

    def expire(self) -> list[str]:
        """Deliver each lease loss once. Routing checks deadlines even between sweeps."""
        now = self._clock()
        expired = []
        for node, lease in self._nodes.items():
            if now >= lease.deadline and not lease.reported:
                lease.reported = True
                expired.append(node)
        return expired

    def topology(self) -> list[dict]:
        now = self._clock()
        return [
            {
                "node": node,
                "online": now < lease.deadline,
                "lease_remaining": max(0.0, lease.deadline - now)
                if math.isfinite(lease.deadline)
                else None,
                "agents": deepcopy(lease.agents),
            }
            for node, lease in self._nodes.items()
        ]

    def discover(self, capability: str | None = None) -> list[dict]:
        now = self._clock()
        tag = capability.removeprefix("@") if capability else None
        return [
            deepcopy(agent)
            for lease in self._nodes.values()
            if now < lease.deadline
            for agent in lease.agents
            if agent["state"] == "RUNNING" and (not tag or tag in agent["tags"])
        ]

    def resolve(self, origin: str, target: str) -> dict:
        node, selector, instance = _parse(target)
        if node == "local":
            node = _parse(origin)[0] if origin.startswith("mosaic://") else origin
        now = self._clock()
        if node != "any" and (node not in self._nodes or self._nodes[node].deadline <= now):
            raise ScheduleError("NODE_OFFLINE", f"No live lease for {node}")

        candidates = []
        for key, lease in self._nodes.items():
            if now >= lease.deadline or node not in ("any", key):
                continue
            for agent in lease.agents:
                if selector.startswith("@"):
                    if selector[1:] not in agent["tags"]:
                        continue
                elif selector != agent["name"]:
                    continue
                if not instance or agent["instance_id"] == instance:
                    candidates.append(agent)
        if not candidates:
            code = "STALE_INSTANCE" if instance else "AGENT_NOT_FOUND"
            raise ScheduleError(code, f"No registered match for {target}")
        # Prefer another agent for wildcards with several matches, with stable tie-breaking.
        for agent in sorted(candidates, key=lambda a: (a["uri"] == origin, a["uri"])):
            if agent["state"] == "RUNNING":
                return deepcopy(agent)
        raise ScheduleError("AGENT_UNAVAILABLE", f"No running match for {target}")

    def create_session(
        self, source: str, target: str, ttl: float, max_turns: int, *, coordinator=False
    ) -> dict:
        node, name, _ = _parse(source)
        if node in {"local", "any"} or name.startswith("@"):
            raise ScheduleError("INVALID_URI", "Source must name a node and agent")
        if ttl <= 0 or not math.isfinite(ttl) or max_turns < 1:
            raise ScheduleError("INVALID_BUDGET", "Session needs positive TTL and turns")
        source = (
            "mosaic://core/coordinator#internal"
            if coordinator
            else self.resolve(node, source)["uri"]
        )
        target = self.resolve(source, target)["uri"]
        sid = uuid4().hex
        self._sessions[sid] = _Session(sid, source, target, self._clock() + ttl, max_turns)
        return {
            "session_id": sid,
            "source": source,
            "target": target,
            "ttl": ttl,
            "max_turns": max_turns,
        }

    def _would_deadlock(self, source: str, target: str) -> bool:
        """Adding source -> target closes a cycle iff target can already reach source."""
        graph = defaultdict(set)
        for flight in self._active.values():
            edge = flight.task
            if edge["blocking"]:
                graph[edge["source"]].add(edge["target"])
        pending = [target]
        visited = set()
        while pending:
            current = pending.pop()
            if current == source:
                return True
            if current not in visited:
                visited.add(current)
                pending.extend(graph[current])
        return False

    def begin(
        self, session_id: str, task_id: str, blocking: bool, parent_id: str | None = None
    ) -> dict:
        """Admit one task and charge each distinct ancestor session exactly once."""
        if task_id in self._active or any(task_id in f.ancestors for f in self._active.values()):
            raise ScheduleError("TASK_EXISTS", f"Task ID already in use: {task_id}")
        session = self._sessions.get(session_id)
        if session is None:
            raise ScheduleError("SESSION_NOT_FOUND", f"Unknown session: {session_id}")
        source, target = session.source, session.target
        ancestors = ()
        budgets = {}
        if parent_id is not None:
            parent = self._active.get(parent_id)
            if parent is None or parent.task["target"] != source:
                raise ScheduleError("INVALID_PARENT", "Parent must be active and targeting source")
            ancestors = (*parent.ancestors, parent_id)
            budgets = parent.budgets.copy()
        if len(ancestors) >= self.max_hops:
            raise ScheduleError("HOP_LIMIT", f"Chain exceeds {self.max_hops} hops")

        budgets[session_id] = session
        now = self._clock()
        for budget in budgets.values():
            if now >= budget.deadline:
                raise ScheduleError("SESSION_EXPIRED", f"Expired session: {budget.session_id}")
            if budget.turns >= budget.max_turns:
                raise ScheduleError("TURN_LIMIT", f"Turn limit reached: {budget.session_id}")
            while budget.recent and budget.recent[0] <= now - self.rate_window:
                budget.recent.popleft()
            if len(budget.recent) >= self.rate_limit:
                raise ScheduleError("RATE_LIMIT", f"Message rate exceeded: {budget.session_id}")

        # Check the exact instances pinned by create_session, never silently rebind an alias.
        if source != "mosaic://core/coordinator#internal":
            self.resolve(source, source)
        self.resolve(source, target)
        if blocking and self._would_deadlock(source, target):
            raise ScheduleError("DEADLOCK", f"Blocking {source} -> {target} would close a cycle")
        for budget in budgets.values():
            budget.turns += 1
            budget.recent.append(now)
        task = {
            "task_id": task_id,
            "session_id": session_id,
            "source": source,
            "target": target,
            "hop_count": len(ancestors) + 1,
            "blocking": blocking,
            "parent_id": parent_id,
            "turn": session.turns,
        }
        self._active[task_id] = _Flight(task, ancestors, budgets)
        return task.copy()

    def finish(self, task_id: str) -> None:
        self._active.pop(task_id, None)

    def descendants(self, task_id: str) -> list[str]:
        # Store bounded ancestry to preserve cancellation through completed async intermediates.
        return [key for key, f in self._active.items() if task_id in f.ancestors]

    def active(self) -> list[dict]:
        return [f.task.copy() for f in self._active.values()]

    def prune(self) -> None:
        now = self._clock()
        for sid, session in list(self._sessions.items()):
            if now >= session.deadline:
                del self._sessions[sid]

    def session_record(self, sid):
        session = self._sessions.get(sid)
        if session is None:
            raise ScheduleError("SESSION_NOT_FOUND", sid)
        now = self._clock()
        if session.deadline <= now:
            raise ScheduleError("SESSION_EXPIRED", sid)
        return sid, json.dumps(
            {
                "id": sid,
                "source": session.source,
                "target": session.target,
                "expires_at": time.time() + (session.deadline - now),
                "turns": session.turns,
                "max_turns": session.max_turns,
            }
        )

    def charged_sessions(self, tid):
        return [self.session_record(sid) for sid in self._active[tid].budgets]

    def restore_sessions(self, records):
        for item in records:
            ttl = item["expires_at"] - time.time()
            if ttl > 0:
                self._sessions[item["id"]] = _Session(
                    item["id"],
                    item["source"],
                    item["target"],
                    self._clock() + ttl,
                    item["max_turns"],
                    item["turns"],
                )

    def recover(self, row):
        # This turn was already charged. Rebind the same named agents only on
        # explicit recovery, never mutate the pinned session used for new calls.
        tid = row["task_id"]
        if tid in self._active:
            raise ScheduleError("TASK_EXISTS", tid)
        sid = row["session_id"].removeprefix("l-")
        source = self.resolve(row["source"], row["source"].split("#")[0])["uri"]
        target = self.resolve(source, row["target"].split("#")[0])["uri"]
        task = {k: row[k] for k in ("task_id", "hop_count", "turn", "parent_id", "blocking")}
        if task["blocking"] and self._would_deadlock(source, target):
            raise ScheduleError("DEADLOCK", "Resume would close a cycle")
        task.update(source=source, target=target, session_id=sid)
        budgets = {sid: self._sessions[sid]} if sid in self._sessions else {}
        self._active[tid] = _Flight(task, (), budgets)
        row.update(source=source, target=target)


class DispatchQueue:
    """Per-node non-preemptive scheduling. Only execute items consume slots."""

    def __init__(
        self,
        policy: Literal["fifo", "static", "static_aging", "mlfq"] = "mlfq",
        max_inflight=4,
        aging_s=2.0,
        threshold_s=0.5,
        clock=time.monotonic,
    ):
        if (
            policy not in {"fifo", "static", "static_aging", "mlfq"}
            or max_inflight < 1
            or not all(x > 0 and math.isfinite(x) for x in (aging_s, threshold_s))
        ):
            raise ValueError("Invalid dispatch policy or limits")
        self.policy = policy
        self.max_inflight = max_inflight
        self.aging_s = aging_s
        self.threshold_s = threshold_s
        self.clock = clock
        self._recent = deque(maxlen=100)
        self._bands = [[], [], []]
        self._control = deque()
        self._admitted = deque()
        self._waiting = {}
        self._running = {}
        self._usage = {}
        self._seq = 0
        self._ready = asyncio.Event()

    def _elapsed(self, sid, now):
        elapsed, last = self._usage.get(sid, (0, now))
        return elapsed if now - last < 60 else 0.0

    def _effective(self, band, waiting_s):
        if self.policy in ("mlfq", "static_aging"):
            return max(0, band - int(waiting_s / self.aging_s))
        return band

    def put_nowait(self, item):
        if item["op"] != "execute":
            self._control.append(item)
        elif item.get("send_lease") or (item.get("workspace_job") or {}).get("lease"):
            self._admitted.append(item)
        else:
            row = item["row"]
            tid, sid = row["task_id"], row["session_id"]
            if tid in self._waiting or tid in self._running:
                raise ValueError("Duplicate live task")
            now = self.clock()
            elapsed = self._elapsed(sid, now)
            initial = row.get("priority", 1)
            penalty = int(elapsed / self.threshold_s) if self.policy == "mlfq" else 0
            level = 0 if self.policy == "fifo" else min(2, initial + penalty)
            self._seq += 1
            meta = {
                "task_id": tid,
                "session_id": sid,
                "initial_priority": initial,
                "penalty": penalty,
                "usage_ms": elapsed * 1000,
                "band": level,
                "slot": None,
                "queue_seq": self._seq,
                "enqueued_at": row.get("enqueued_at", time.time()),
            }
            heapq.heappush(self._bands[level], (self._seq, now, tid))
            self._waiting[tid] = (item, now, meta)
        self._ready.set()

    def release(self, tid, reason="completed"):
        waiting = self._waiting.pop(tid, None)
        running = self._running.pop(tid, None)
        now = self.clock()
        self._ready.set()
        if running:
            start, meta = running
            sid = meta["session_id"]
            self._usage[sid] = (self._elapsed(sid, now) + (now - start), now)
        elif waiting:
            _, start, meta = waiting
            meta = self._pending(meta, now - start)
        else:
            return None
        record = dict(meta, ended_at=time.time(), release_reason=reason)
        self._recent.appendleft(record)
        return record.copy()

    def _pending(self, meta, delay):
        level = meta["band"]
        effective = self._effective(level, delay)
        return dict(meta, age_boost=level - effective, effective_priority=effective)

    def snapshot(self):
        """Safe display metadata only. Do not leak task inputs or expose mutable queue state."""
        now = self.clock()
        waiting = [self._pending(m, now - start) for _, start, m in self._waiting.values()]
        return {
            "policy": self.policy,
            "max_inflight": self.max_inflight,
            "aging_s": self.aging_s,
            "threshold_s": self.threshold_s,
            "inflight": len(self._running),
            "queued": len(waiting),
            "control": len(self._control),
            "usage_ms": {
                sid: elapsed * 1000
                for sid, (elapsed, last) in self._usage.items()
                if now - last < 60
            },
            "waiting": sorted(waiting, key=lambda m: (m["effective_priority"], m["queue_seq"])),
            "running": [m.copy() for _, m in self._running.values()],
            "recent": [m.copy() for m in self._recent],
        }

    def prune(self):
        cutoff = self.clock() - 60
        self._usage = {sid: v for sid, v in self._usage.items() if v[1] > cutoff}

    def _take(self):
        if self._control:
            return self._control.popleft()
        if self._admitted:
            return self._admitted.popleft()
        if len(self._running) >= self.max_inflight:
            return None
        now = self.clock()
        choices = []
        # Older entries in the same band always have at least as much aging.
        for level, band in enumerate(self._bands):
            while band:
                seq, enqueued, tid = band[0]
                pending = self._waiting.get(tid)
                # A resumed task may reuse the ID of a cancelled heap entry.
                if pending and pending[2]["queue_seq"] == seq:
                    choices.append((self._effective(level, now - enqueued), seq, level))
                    break
                heapq.heappop(band)
        if not choices:
            return None
        _, _, level = min(choices)
        _, _, tid = heapq.heappop(self._bands[level])
        item, enqueued, meta = self._waiting.pop(tid)
        assigned = self._pending(meta, now - enqueued)
        busy = {m["slot"] for _, m in self._running.values()}
        assigned["slot"] = next(i for i in range(1, self.max_inflight + 1) if i not in busy)
        assigned["dispatched_at"] = time.time()
        item["row"].update(assigned)
        self._running[tid] = (now, assigned)
        return item

    async def get(self):
        while True:
            item = self._take()
            if item is not None:
                return item
            self._ready.clear()
            await self._ready.wait()
