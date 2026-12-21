"""Synchronous global READY queue, physical placement and durable attempt leases."""

import json
import math
import statistics
import time
from collections import defaultdict, deque
from copy import deepcopy
from graphlib import TopologicalSorter
from uuid import uuid4

from .protocol import Problem
from .resources import DIMS, budget, valid_sample

_IDENTITY = ("run_id", "plan_rev", "step_id", "attempt", "epoch")
_FIELDS = _IDENTITY + (
    "key",
    "tool",
    "version",
    "node",
    "host_id",
    "lease_id",
    "boot_id",
    "profile",
    "base",
    "penalty",
    "effective",
    "protected",
    "wait_ms",
    "urgency",
    "ready_seq",
    "ready_ns",
    "bottom_ms",
    "longest_ms",
)


def base_priority(
    *,
    source="standard",
    readonly=False,
    total_ms=None,
    deadline_ms=None,
    longest_ms=0,
    override=None,
):
    """Caller validates deadline provenance and authorization for overrides."""
    if override is not None:
        if type(override) is not int or override not in (0, 1, 2):
            raise ValueError("Invalid priority")
        return override
    level = 1
    if source in ("background", "timer", "scheduled"):
        level = 2
    elif source == "ui" and readonly and total_ms is not None and 0 <= total_ms <= 2000:
        level = 0
    if deadline_ms is not None and longest_ms > 0 and deadline_ms < 1.25 * longest_ms:
        level = max(0, level - 1)
    return level


def bottom_paths(estimates, deps, elapsed_ms=None, transfer_ms=None):
    """Reverse DAG pass, ignoring completed predecessors outside the remaining graph."""
    elapsed_ms, transfer_ms = elapsed_ms or {}, transfer_ms or {}
    incoming = {n: [p for p in deps.get(n, ()) if p in estimates] for n in estimates}
    children = defaultdict(list)
    for node, parents in incoming.items():
        for p in parents:
            children[p].append(node)
    bottom = {}
    for n in reversed(list(TopologicalSorter(incoming).static_order())):
        own = max(1, estimates[n] - elapsed_ms.get(n, 0))
        bottom[n] = own + max(
            (transfer_ms.get((n, c), 0) + bottom[c] for c in children[n]), default=0
        )
    return bottom, max((bottom[n] for n in bottom if not incoming[n]), default=0)


def _profile(raw):
    values = {
        "cpu_m": 0,
        "mem_mib": 0,
        "gpu_mib": 0,
        "gateway_slots": 0,
        "input_bytes": 0,
        "estimated_ms": 1,
    }
    for k, default in values.items():
        value = raw.get(k, default)
        if type(value) is not int or value < (1 if k == "estimated_ms" else 0):
            raise Problem("INVALID_PROFILE", k)
        values[k] = value
    return values


def _identity(step):
    return json.dumps([step[k] for k in _IDENTITY])


def _step_key(step):
    return tuple(step[k] for k in _IDENTITY if k != "attempt")


class Placement:
    """All state transitions take place on one Core event loop with no await points."""

    def __init__(
        self,
        db,
        policy="S5",
        hosts=None,
        caps=None,
        frozen=False,
        clock=time.monotonic,
        *,
        development_hosts=(),
        node_limit=16,
        gateway_slots=2,
    ):
        if policy not in {f"S{i}" for i in range(6)} or min(node_limit, gateway_slots) < 1:
            raise ValueError("Invalid scheduling policy or limit")
        self.db, self.policy, self.clock = db, policy, clock
        self.level, self.frozen = int(policy[1]), frozen
        self.hosts = dict({"b": "local", "c": "azure", "d": "local"} if hosts is None else hosts)
        self.caps = deepcopy(caps or {})
        self.development_hosts = set(development_hosts)
        self.samplers = {}
        for node, host in self.hosts.items():
            if "gateway" in (node, host):
                raise ValueError("Reserved gateway identity")
            self.samplers.setdefault(host, node)
        self.node_limit, self.gateway_slots = node_limit, gateway_slots
        self.nodes, self.ready, self.leases = {}, {}, {}
        self.overhead_ns, self.decision_id = 0, None
        self._usage = deque()
        self._history = defaultdict(lambda: deque(maxlen=32))
        self._retry = {}
        self._restore()

    def _now(self):
        return round(self.clock() * 1_000_000_000)

    def _restore(self):
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS decision_events(
              seq INTEGER PRIMARY KEY, decision_id TEXT UNIQUE NOT NULL,
              run_id TEXT NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS decisions_by_run ON decision_events(run_id,seq);
            CREATE TABLE IF NOT EXISTS resource_leases(
              lease_id TEXT PRIMARY KEY, identity TEXT NOT NULL, state TEXT NOT NULL,
              body TEXT NOT NULL);
            CREATE UNIQUE INDEX IF NOT EXISTS live_attempt ON resource_leases(identity)
              WHERE state != 'RELEASED';
            CREATE TABLE IF NOT EXISTS resource_boot(
              node TEXT NOT NULL,boot TEXT NOT NULL,seq INTEGER NOT NULL,retired INTEGER NOT NULL,
              PRIMARY KEY(node,boot));
        """)
        latest = self.db.execute(
            "SELECT seq,decision_id FROM decision_events ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        self._seq, self.decision_id = latest or (0, None)
        for (data,) in self.db.execute("SELECT body FROM resource_leases WHERE state!='RELEASED'"):
            row = json.loads(data)
            self.leases[row["lease_id"]] = row
        for lease_id, row in list(self.leases.items()):
            # Gateway invocations run inside this Core process. They cannot still
            # own a local slot after restart. Never replay an external effect.
            if row["state"] == "RESERVED" or row["node"] == "gateway":
                self.release(lease_id, "CORE_RESTART")
            else:
                self.drain(lease_id, "CORE_RESTART")

    def _record(self, kind, row, **detail):
        event = {k: row[k] for k in _FIELDS if k in row}
        self.decision_id = uuid4().hex
        event.update(
            type=kind, at_ns=self._now(), policy=self.policy, decision_id=self.decision_id, **detail
        )
        self.db.execute(
            "INSERT INTO decision_events(decision_id,run_id,body) VALUES(?,?,?)",
            (self.decision_id, row["run_id"], json.dumps(event, allow_nan=False)),
        )
        return self.decision_id

    def decision(self, decision_id):
        result = self.db.execute(
            "SELECT body FROM decision_events WHERE decision_id=?", (decision_id,)
        ).fetchone()
        if not result:
            raise Problem("DECISION_NOT_FOUND", "Unknown decision")
        return json.loads(result[0])

    def events(self, run_id):
        return [
            json.loads(data)
            for (data,) in self.db.execute(
                "SELECT body FROM decision_events WHERE run_id=? ORDER BY seq", (run_id,)
            )
        ]

    def _save(self, row):
        self.db.execute(
            """INSERT INTO resource_leases VALUES(?,?,?,?)
            ON CONFLICT(lease_id) DO UPDATE SET state=excluded.state, body=excluded.body""",
            (row["lease_id"], _identity(row), row["state"], json.dumps(row, allow_nan=False)),
        )

    def update(self, node, boot_id, seq, sample, active, tools, instances):
        if (
            node not in self.hosts
            or not isinstance(boot_id, str)
            or not boot_id
            or type(seq) is not int
            or not 0 <= seq < 2**63
        ):
            return False
        current = self.nodes.get(node)
        if current and current["online"] and current["boot_id"] != boot_id:
            return False
        prev = self.db.execute(
            "SELECT seq,retired FROM resource_boot WHERE node=? AND boot=?", (node, boot_id)
        ).fetchone()
        if prev and (prev[1] or seq <= prev[0]):
            return False
        valid = (
            type(instances) is int
            and instances >= 0
            and isinstance(active, list)
            and all(isinstance(i, str) for i in active)
            and isinstance(tools, dict)
        )
        sample = dict(sample) if valid and valid_sample(sample) else {}
        with self.db:
            self.db.execute(
                "UPDATE resource_boot SET retired=1 WHERE node=? AND boot!=?", (node, boot_id)
            )
            self.db.execute(
                "INSERT OR REPLACE INTO resource_boot VALUES(?,?,?,0)", (node, boot_id, seq)
            )
        self.nodes[node] = {
            "node": node,
            "host_id": self.hosts[node],
            "boot_id": boot_id,
            "seq": seq,
            "received_ns": self._now(),
            "online": True,
            "sample": sample,
            "tools": dict(tools) if valid else {},
            "instances": instances if valid else 0,
            "unknown": [],
        }
        if not valid:
            return False
        for lease_id in set(active):
            lease = self.leases.get(lease_id)
            if not lease or lease["node"] != node or lease["state"] == "RESERVED":
                self.nodes[node]["unknown"].append(lease_id)
        for lease_id, row in list(self.leases.items()):
            if row["node"] != node or row["state"] != "DRAINING":
                continue
            if lease_id not in active:
                self.release(lease_id, "RECONCILED")
        return True

    def disconnect(self, node):
        if node in self.nodes:
            self.nodes[node]["online"] = False
        for lease_id, row in list(self.leases.items()):
            if row["node"] == node:
                self.drain(lease_id, "DISCONNECTED")

    def _busy(self, host):
        return [row for row in self.leases.values() if row["host_id"] == host]

    def _host(self, host, now):
        sampler = self.samplers[host]
        row = self.nodes.get(sampler, {})
        sample = row.get("sample", {})
        active = self._busy(host)
        dev = host in self.development_hosts
        data = budget(sample, (r["profile"] for r in active), self.caps.get(host), development=dev)
        data.update(
            host_id=host,
            sampler=sampler,
            sample=sample,
            age_s=(now - row["received_ns"]) / 1e9 if row else None,
            active=len(active),
            development=dev,
            online=bool(row.get("online")),
            snapshot_id=f"{sampler}:{row.get('boot_id')}:{row.get('seq')}",
        )
        return data

    def _usage_seconds(self, step, now):
        cutoff = now - 30_000_000_000
        while self._usage and self._usage[0][0] <= cutoff:
            self._usage.popleft()
        totals = [0, 0]

        def charge(end, start, user, session, weight):
            value = max(0, end - max(start, cutoff)) * weight
            if user == step["user"]:
                totals[0] += value
            if session == step["session_id"]:
                totals[1] += value

        for entry in self._usage:
            charge(*entry)
        for row in self.leases.values():
            if row["started_ns"] is not None:
                charge(now, *self._charge(row))
        return max(totals) / 1e12

    @staticmethod
    def _charge(row):
        p = row["profile"]
        return (
            row["started_ns"],
            row["user"],
            row["session_id"],
            p["cpu_m"] + 1000 * p["gateway_slots"],
        )

    def enqueue(self, step):
        key = step["key"]
        identity = _identity(step)
        for row in (*self.ready.values(), *self.leases.values()):
            if row["key"] == key or _identity(row) == identity:
                if row["key"] == key and _identity(row) == identity:
                    return
                raise Problem("ATTEMPT_EXISTS", "Already queued or leased")
        item = deepcopy(step)
        p = item["profile"] = _profile(item["profile"])
        nodes = list(dict.fromkeys(item["nodes"]))
        item["nodes"] = nodes
        gateway = nodes == ["gateway"]
        if not nodes or (not gateway and not any(n in self.hosts for n in nodes)):
            raise Problem("UNSUPPORTED", "No authorized location")
        if gateway != bool(p["gateway_slots"]) or (gateway and any(p[d] for d in DIMS)):
            raise Problem("INVALID_PROFILE", "Keep gateway and compute operations separate")
        if type(item["base"]) is not int or item["base"] not in range(3):
            raise Problem("INVALID_PRIORITY", "Expected 0, 1 or 2")
        now = self._now()
        if (gateway and p["gateway_slots"] > self.gateway_slots) or (
            not gateway and all(self._too_large(n, p, now) for n in nodes if n in self.hosts)
        ):
            raise Problem("RESOURCE_TOO_LARGE", "All authorized locations exceed static limits")
        prior = self._retry.pop(_step_key(step), None)
        if prior:
            item.update(prior)
        else:
            self._seq += 1
            penalty = int(self.level >= 2 and self._usage_seconds(item, now) >= 8)
            item.update(ready_ns=now, ready_seq=self._seq, penalty=penalty)
        item.update(reason=None)
        self._age(item, now)
        with self.db:
            item["decision_id"] = self._record("ready", item)
        self.ready[key] = item

    def _too_large(self, node, profile, now):
        host = self.hosts[node]
        sample = self.nodes.get(node, {}).get("sample", {})
        physical = self._host(host, now)
        if any(profile[d] > self.caps.get(host, {}).get(d, math.inf) for d in DIMS):
            return True
        if host in self.development_hosts and profile["mem_mib"] > 64:
            return True
        bounds = []
        if sample:
            bounds.append(budget(sample, development=host in self.development_hosts)["static"])
        if physical["sample"]:
            bounds.append(physical["static"])
        return any(profile[d] > limit[d] for limit in bounds for d in DIMS)

    def remove(self, key):
        return self.ready.pop(key, None)

    def _age(self, row, now):
        wait = max(0, now - row["ready_ns"])
        promotion = wait // 2_000_000_000 if self.level >= 2 else 0
        effective = max(0, min(2, row["base"] + row["penalty"]) - promotion)
        row.update(
            wait_ms=wait / 1e6,
            protected=self.level >= 2 and wait >= 8_000_000_000,
            effective=effective if self.level else 1,
            urgency=row.get("bottom_ms", 1) / max(1, row.get("longest_ms", 1)),
        )

    def _order(self, row):
        if row["protected"]:
            return (0, row["ready_ns"], 0, row["ready_seq"], row["key"])
        return (
            1,
            row["effective"],
            -row["urgency"] if self.level == 5 else 0,
            row["ready_seq"],
            row["key"],
        )

    @staticmethod
    def _bucket(row, host):
        size = row["profile"]["input_bytes"]
        return (row["tool"], row["version"], host, 0 if size <= 4096 else 1 if size <= 65536 else 2)

    def _estimate(self, row, host):
        p = row["profile"].copy()
        history = self._history.get(self._bucket(row, host))
        if not self.frozen and history and len(history) >= 5:
            p["estimated_ms"] = max(1, round(statistics.median(r[0] for r in history)))
            peaks = sorted(r[1] for r in history if r[1] is not None)
            if len(peaks) >= 5:
                p["mem_mib"] = max(p["mem_mib"], peaks[math.ceil(len(peaks) * 0.9) - 1])
        return p

    def _constraints(self, row, option, active):
        node, host, p = option["node"], option["host_id"], option["profile"]
        if row.get("lock") and any(r.get("lock") == row["lock"] for r in active):
            return "TARGET_LOCK"
        if sum(r["run_id"] == row["run_id"] for r in active) >= 8:
            return "BRANCH_LIMIT"
        if node == "gateway":
            if (
                sum(r["profile"]["gateway_slots"] for r in active) + p["gateway_slots"]
                > self.gateway_slots
            ):
                return "GATEWAY_BUSY"
            return None
        family = [r for r in active if r["host_id"] == host]
        local = [r for r in family if r["node"] == node]
        if host in self.development_hosts and family:
            return "DEVELOPMENT_LIMIT"
        if len(local) >= (min(4, self.node_limit) if self.level < 3 else self.node_limit):
            return "NODE_LIMIT"
        if len(local) >= self.nodes[node]["instances"]:
            return "INSTANCE_BUSY"
        pinned = row.get("instance_by_node", {}).get(node)
        if pinned is not None and any(r["instance"] == pinned for r in local):
            return "INSTANCE_BUSY"
        for occupied, limit in ((family, option["budget"]), (local, option["local_budget"])):
            for dim in DIMS:
                if sum(r["profile"][dim] for r in occupied) + p[dim] > limit[dim]:
                    return "INSUFFICIENT_" + dim.upper()
        return None

    def _health(self, node, now):
        info = self.nodes.get(node)
        if not info or not info["online"] or now - info["received_ns"] >= 9_000_000_000:
            return "NODE_OFFLINE"
        if now - info["received_ns"] > 6_000_000_000:
            return "SAMPLE_STALE"
        if info["sample"].get("free_cpu_m") is None:
            return "SAMPLE_UNKNOWN"
        if any(n["unknown"] for n in self.nodes.values() if n["host_id"] == self.hosts[node]):
            return "RECONCILING"
        return None

    def _option(self, row, node, now):
        host = self.hosts[node]
        info = self.nodes.get(node, {})
        p = self._estimate(row, host)
        candidate = {"node": node, "host_id": host, "reason": None, "profile": p}
        if node not in row["nodes"]:
            candidate["reason"] = "DATA_LOCATION"
        elif self._too_large(node, p, now):
            candidate["reason"] = "RESOURCE_TOO_LARGE"
        elif reason := self._health(node, now) or self._health(self.samplers[host], now):
            candidate["reason"] = reason
        elif info["tools"].get(row["tool"]) != row["version"]:
            candidate["reason"] = "TOOL_VERSION"
        if candidate["reason"]:
            return candidate
        available = self._host(host, now)
        local = budget(info["sample"], development=host in self.development_hosts)
        size = row.get("bytes_by_node", {}).get(node, 0)
        network = row.get("network_by_node", {}).get(node, {})
        bandwidth = network.get("bandwidth_bps", 10 * 1024 * 1024)
        transfer = size * 1000 / max(1, bandwidth)
        if size:
            transfer += network.get("round_trips", 1) * network.get("rtt_ms", 1)
        cost = network.get("start_ms", 0) + p["estimated_ms"] + transfer
        ratio = max(available["reserved"][d] / max(1, available["budget"][d]) for d in DIMS)
        candidate.update(
            snapshot_id=available["snapshot_id"],
            sample_id=f"{node}:{info['boot_id']}:{info['seq']}",
            transfer_ms=transfer,
            input_bytes=size,
            cost_ms=cost,
            ratio=ratio,
            budget=available["budget"],
            reserved=available["reserved"],
            grantable=available["grantable"],
            local_budget=local["budget"],
            development=available["development"],
        )
        candidate["reason"] = self._constraints(row, candidate, list(self.leases.values()))
        return candidate

    def _candidates(self, row, now):
        if row["nodes"] == ["gateway"]:
            option = {
                "node": "gateway",
                "host_id": "gateway",
                "profile": row["profile"],
                "cost_ms": row["profile"]["estimated_ms"],
                "input_bytes": 0,
                "ratio": 0,
            }
            option["reason"] = self._constraints(row, option, list(self.leases.values()))
            return [option]
        options = [self._option(row, n, now) for n in sorted(self.hosts)]
        if self.level < 4:
            # Busy nodes remain in the rotation. The first static assignment sticks.
            legal = [
                o["node"]
                for o in options
                if o["node"] in row["nodes"]
                and o["reason"] not in ("TOOL_VERSION", "RESOURCE_TOO_LARGE")
            ]
            if legal:
                if row.get("assigned") not in legal:
                    row["assigned"] = legal[row.get("trace", row["ready_seq"] - 1) % len(legal)]
                for o in options:
                    if o["node"] in legal and o["node"] != row["assigned"]:
                        o["reason"] = "STATIC_ROTATION"
        return options

    @staticmethod
    def _finish(row, now):
        start = row["started_ns"] if row["started_ns"] is not None else row["reserved_ns"]
        return max(now + 1_000_000, start + row["profile"]["estimated_ms"] * 1_000_000)

    def _protect(self, row, options, now):
        """Earliest feasible hole in current reservations, never bypass live limits."""
        endings = [(self._finish(r, now), r) for r in self.leases.values()]
        for at in sorted({end for end, _ in endings}):
            remaining = [r for end, r in endings if end > at]
            for option in options:
                if "cost_ms" not in option or option["reason"] == "STATIC_ROTATION":
                    continue
                if not self._constraints(row, option, remaining):
                    return row, option, at, remaining
        return None

    def _delays(self, shield, row, option, now):
        head, target, at, remaining = shield
        if now + option["profile"]["estimated_ms"] * 1_000_000 <= at:
            return False
        new = {
            "node": option["node"],
            "host_id": option["host_id"],
            "profile": option["profile"],
            "lock": row.get("lock"),
            "run_id": row["run_id"],
            "instance": row.get("instance_by_node", {}).get(option["node"]),
        }
        return bool(self._constraints(head, target, [*remaining, new]))

    def _reserve(self, row, choice, options, now):
        node = choice["node"]
        info = self.nodes.get(node, {})
        occupied = {r["instance"] for r in self.leases.values() if r["node"] == node}
        instance = row.get("instance_by_node", {}).get(node)
        if instance is None:
            instance = next(i for i in range(len(occupied) + 1) if i not in occupied)
        lease = dict(
            row,
            node=node,
            host_id=choice["host_id"],
            boot_id=info.get("boot_id", "gateway"),
            lease_id=uuid4().hex,
            profile=choice["profile"],
            instance=instance,
            reserved_ns=now,
            claimed_ns=None,
            started_ns=None,
            state="RESERVED",
            reason=None,
        )
        why = (
            "GATEWAY"
            if node == "gateway"
            else ("MIN_COST" if self.level >= 4 else "STATIC_ROTATION")
        )
        with self.db:
            self._record("scored", row, candidates=options)
            lease["decision_id"] = self._record(
                "reserved",
                lease,
                candidates=options,
                reason=why,
                snapshot=self._host(choice["host_id"], now)
                if node != "gateway"
                else self._gateway(),
            )
            self._save(lease)
        self.ready.pop(row["key"])
        self.leases[lease["lease_id"]] = lease
        return deepcopy(lease)

    def tick(self):
        start = time.perf_counter_ns()
        now = self._now()
        for node, info in self.nodes.items():
            if info["online"] and now - info["received_ns"] >= 9_000_000_000:
                self.disconnect(node)
        for lid, row in list(self.leases.items()):
            if row["state"] == "RESERVED" and now - row["reserved_ns"] >= 5_000_000_000:
                self.release(lid, "CLAIM_TIMEOUT")
        for row in self.ready.values():
            self._age(row, now)
        new = []
        shield = None
        for row in sorted(self.ready.values(), key=self._order):
            options = self._candidates(row, now)
            possible = []
            for option in options:
                if option["reason"]:
                    continue
                if shield and self._delays(shield, row, option, now):
                    option["reason"] = "PROTECTED_CAPACITY"
                else:
                    possible.append(option)
            if possible:
                winner = min(
                    possible,
                    key=lambda o: (o["cost_ms"], bool(o["input_bytes"]), o["ratio"], o["node"]),
                )
                new.append(self._reserve(row, winner, options, now))
                if shield:
                    # Additional backfill must also account for earlier backfills.
                    _r, _o, at, remaining = shield
                    if self._finish(new[-1], now) > at:
                        remaining.append(new[-1])
                continue
            if row["protected"] and shield is None:
                shield = self._protect(row, options, now)
                if shield:
                    row.update(protected_host=shield[1]["host_id"], protected_until_ns=shield[2])
            reasons = [
                o["reason"]
                for o in options
                if o["reason"] not in ("DATA_LOCATION", "STATIC_ROTATION")
            ]
            reason = next((r for r in reasons if r != "RESOURCE_TOO_LARGE"), "RESOURCE_TOO_LARGE")
            row["next_check_ns"] = now + 250_000_000
            if row["reason"] != reason:
                row["reason"] = reason
                with self.db:
                    row["decision_id"] = self._record(
                        "blocked",
                        row,
                        reason=reason,
                        candidates=options,
                        next_check_ns=row["next_check_ns"],
                        protected_host=row.get("protected_host"),
                    )
        self.overhead_ns = time.perf_counter_ns() - start
        return new

    def claim(self, lease_id, node, boot_id):
        row = self.leases.get(lease_id)
        if (
            not row
            or row["state"] != "RESERVED"
            or row["node"] != node
            or row["boot_id"] != boot_id
        ):
            return False
        now = self._now()
        if now - row["reserved_ns"] >= 5_000_000_000:
            self.release(lease_id, "CLAIM_TIMEOUT")
            return False
        if node != "gateway" and (
            self._health(node, now)
            or self._health(self.samplers[row["host_id"]], now)
            or self.nodes[node]["boot_id"] != boot_id
            or self.nodes[node]["tools"].get(row["tool"]) != row["version"]
        ):
            self.release(lease_id, "STALE_RESERVATION")
            return False
        with self.db:
            row.update(state="CLAIMED", claimed_ns=now)
            self._record("claimed", row)
            self._save(row)
        return True

    def started(self, lease_id):
        row = self.leases.get(lease_id)
        if not row or row["state"] != "CLAIMED":
            return False
        with self.db:
            row.update(state="RUNNING", started_ns=self._now())
            self._record("started", row)
            self._save(row)
        return True

    def drain(self, lease_id, reason="CANCEL_PENDING"):
        row = self.leases.get(lease_id)
        if not row or row["state"] == "DRAINING":
            return False
        if row["state"] == "RESERVED":
            return self.release(lease_id, reason)
        with self.db:
            row.update(state="DRAINING")
            self._record("draining", row, reason=reason)
            self._save(row)
        return True

    def release(self, lease_id, reason="completed", *, elapsed_ms=None, peak_mem_mib=None):
        row = self.leases.get(lease_id)
        if not row:
            return False
        now = self._now()
        with self.db:
            if reason == "RECONCILED":
                self._record("reconciled", row, reason=reason)
            row.update(state="RELEASED", released_ns=now, reason=reason)
            self._record("released", row, reason=reason)
            self._save(row)
        del self.leases[lease_id]
        if row["started_ns"] is not None:
            self._usage.append((now, *self._charge(row)))
            if reason == "completed" and not self.frozen:
                duration = elapsed_ms if elapsed_ms is not None else (now - row["started_ns"]) / 1e6
                self._history[self._bucket(row, row["host_id"])].append((duration, peak_mem_mib))
        if reason != "completed":
            self._retry[_step_key(row)] = {
                k: row[k] for k in ("ready_seq", "ready_ns", "base", "penalty")
            }
            if len(self._retry) > 4096:
                self._retry.pop(next(iter(self._retry)))
        return True

    def _gateway(self):
        return {
            "active": sum(l["profile"]["gateway_slots"] for l in self.leases.values()),
            "capacity": self.gateway_slots,
        }

    def snapshot(self):
        now = self._now()
        for row in self.ready.values():
            self._age(row, now)
        nodes = []
        for node, info in self.nodes.items():
            active = sum(r["node"] == node for r in self.leases.values())
            nodes.append(
                {
                    "node": node,
                    "host_id": info["host_id"],
                    "boot_id": info["boot_id"],
                    "seq": info["seq"],
                    "age_s": (now - info["received_ns"]) / 1e9,
                    "online": info["online"] and now - info["received_ns"] < 9e9,
                    "instances": info["instances"],
                    "active": active,
                    "reason": self._health(node, now),
                    "development": info["host_id"] in self.development_hosts,
                }
            )

        def public(row):
            return {k: v for k, v in row.items() if k not in ("user", "session_id", "lock")}

        return deepcopy(
            {
                "hosts": [self._host(h, now) for h in self.samplers],
                "nodes": nodes,
                "ready": [public(r) for r in sorted(self.ready.values(), key=self._order)],
                "leases": [public(r) for r in self.leases.values()],
                "gateway": self._gateway(),
                "policy": self.policy,
                "decision_id": self.decision_id,
                "overhead_ns": self.overhead_ns,
                "development_hosts": sorted(self.development_hosts),
            }
        )
