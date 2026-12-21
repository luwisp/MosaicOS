import sqlite3
from graphlib import CycleError

import pytest

from mosaic.placement import Placement, base_priority, bottom_paths
from mosaic.protocol import Problem


class Cluster:
    def __init__(self, policy="S5", instances=8, **kwargs):
        self.t = 0
        self.p = Placement(
            sqlite3.connect(":memory:"),
            policy,
            clock=lambda: self.t,
            hosts={"b": "local", "c": "remote"},
            **kwargs,
        )
        self.seq = 0
        self.instances = instances
        self.ping()

    def ping(self):
        self.seq += 1
        for n in "bc":
            self.p.update(
                n,
                n,
                self.seq,
                {"cpu_m": 8000, "free_cpu_m": 7000, "mem_mib": 8192, "free_mem_mib": 8000},
                [i for i, r in self.p.leases.items() if r["node"] == n and r["state"] == "RUNNING"],
                {"compute": "1"},
                self.instances,
            )

    def add(self, key, nodes="b", cpu=100, ms=100, **kwargs):
        item = {
            "key": key,
            "run_id": key,
            "step_id": key,
            "epoch": "epoch",
            "plan_rev": 1,
            "attempt": 1,
            "user": "u",
            "session_id": key,
            "tool": "compute",
            "version": "1",
            "base": 1,
            "trace": 0,
            "nodes": list(nodes),
            "profile": {"cpu_m": cpu, "mem_mib": 64, "estimated_ms": ms},
        }
        item.update(kwargs)
        self.p.enqueue(item)

    def run(self):
        rows = self.p.tick()
        for row in rows:
            assert self.p.claim(row["lease_id"], row["node"], row["boot_id"])
            assert self.p.started(row["lease_id"])
        return rows


def test_priority_and_bottom_paths():
    assert base_priority() == 1
    assert base_priority(source="timer", readonly=True, total_ms=1) == 2
    assert base_priority(source="background", deadline_ms=1250, longest_ms=1000) == 2
    assert base_priority(source="background", deadline_ms=1249, longest_ms=1000) == 1
    assert base_priority(source="ui", readonly=True, total_ms=2000) == 0
    assert base_priority(source="ui", readonly=True, total_ms=2001) == 1
    assert base_priority(source="ui", total_ms=1) == 1
    assert base_priority(override=2) == 2
    estimates = {"fix": 30, "join": 5, "test": 40, "doc": 15, "find": 20}
    deps = {"fix": ["find"], "test": ["fix"], "join": ["doc", "test"]}
    paths, length = bottom_paths(estimates, deps)
    assert paths["doc"] == 20 and paths["find"] == length == 95
    del estimates["find"]
    paths, length = bottom_paths(estimates, deps, {"fix": 90}, {("test", "join"): 10})
    assert length == 56 and paths["test"] == 55
    with pytest.raises(CycleError):
        bottom_paths(estimates, dict(deps, fix=["test"]))


@pytest.mark.parametrize(
    ("policy", "count", "first"),
    [
        ("S0", 4, "0"),
        ("S1", 4, "4"),
        ("S2", 4, "4"),
        ("S3", 8, "4"),
        ("S4", 8, "4"),
        ("S5", 8, "6"),
    ],
)
def test_six_ablation_policies(policy, count, first):
    c = Cluster(policy)
    for i in range(9):
        c.add(str(i), base=2 if i < 4 else 0, bottom_ms=100 if i == 6 else 20, longest_ms=100)
    grants = c.p.tick()
    assert grants[0]["key"] == first and len(grants) == count
    assert len({g["instance"] for g in grants}) == count


def test_dynamic_placement_rotation_locality_and_snapshot_replay():
    for policy in ("S3", "S4"):
        c = Cluster(policy, instances=1)
        c.add("busy")
        c.run()
        c.add("move", "bc")
        c.add("bound", "b")
        grants = c.p.tick()
        if policy == "S3":
            assert not grants and c.p.ready["move"]["reason"] == "INSTANCE_BUSY"
        else:
            assert len(grants) == 1 and grants[0]["node"] == "c"
            event_id = grants[0]["decision_id"]
            event = c.p.decision(event_id)
            assert event["snapshot"]["host_id"] == "remote"
            assert event["candidates"][0]["reason"] == "INSTANCE_BUSY"
            c.p.disconnect("c")
            assert c.p.decision(event_id) == event
        c.p.tick()
        waits = [e for e in c.p.events("bound") if e["type"] == "blocked"]
        assert len(waits) == 1 and waits[0]["candidates"][1]["reason"] == "DATA_LOCATION"
    c = Cluster()
    c.add(
        "local",
        "bc",
        bytes_by_node={"b": 1000, "c": 0},
        network_by_node={"b": {"bandwidth_bps": 100, "rtt_ms": 5, "round_trips": 2}},
    )
    lease = c.p.tick()[0]
    assert lease["node"] == "c"
    assert c.p.decision(lease["decision_id"])["candidates"][0]["cost_ms"] == 10110


def test_lock_gateway_and_instance_identity():
    c = Cluster()
    for i, n in enumerate("bc"):
        c.add(str(i), n, lock="target")
    for i in range(3):
        c.add("gw" + str(i), ["gateway"], profile={"gateway_slots": 1, "estimated_ms": 900})
    for k in "xy":
        c.add(k, instance_by_node={"b": "pinned"})
    grants = c.run()
    assert {g["key"] for g in grants} == {"0", "gw0", "gw1", "x"}
    assert c.p.ready["1"]["reason"] == "TARGET_LOCK"
    assert c.p.ready["gw2"]["reason"] == "GATEWAY_BUSY"
    assert c.p.ready["y"]["reason"] == "INSTANCE_BUSY"
    assert c.p.snapshot()["gateway"] == {"active": 2, "capacity": 2}
    assert c.p.snapshot()["hosts"][0]["active"] == 2
    for r in grants:
        c.p.release(r["lease_id"])
    assert len(c.run()) == 3


def test_recent_usage_charged_only_for_runtime_and_fixed_on_ready():
    c = Cluster()
    c.add("compute", cpu=1000)
    c.add("model", ["gateway"], profile={"gateway_slots": 1})
    grants = c.run()
    c.t = 3.999
    c.add("before", base=0)
    c.t = 4
    c.add("after", base=0)
    c.add("other", base=0, user="v")
    c.add("same", base=0, user="v", session_id="model")
    assert [c.p.ready[k]["penalty"] for k in ("before", "after", "other", "same")] == [0, 1, 0, 0]
    for r in grants:
        c.p.release(r["lease_id"])
    c.t = 30.001
    c.add("fresh", base=0)
    assert c.p.ready["fresh"]["penalty"] == 0
    assert c.p.ready["after"]["penalty"] == 1


def test_30_seconds_high_priority_stream_and_large_task_reservation():
    c = Cluster(caps={"local": {"cpu_m": 1000}}, frozen=True)
    c.add("hold", cpu=400, ms=9000)
    hold = c.run()[0]
    c.add("background", base=2, cpu=1000, ms=200)
    background_start = None
    for i in range(301):
        c.t = i / 10
        for lid, row in list(c.p.leases.items()):
            if row["started_ns"] / 1e9 + row["profile"]["estimated_ms"] / 1000 <= c.t + 1e-8:
                c.p.release(lid)
        if i % 30 == 0:
            c.ping()
        c.add("high" + str(i), base=0, user="requester" + str(i), cpu=100, ms=300)
        rows = c.run()
        if i in (19, 20, 40, 79, 80):
            row = c.p.ready["background"]
            assert row["effective"] == max(0, 2 - i // 20)
            assert row["protected"] == (i >= 80)
        if i == 80:
            assert c.p.ready["background"]["protected_host"] == "local"
        if i == 88:
            assert c.p.ready["high88"]["reason"] == "PROTECTED_CAPACITY"
        for r in rows:
            if r["key"] == "background":
                assert r["protected"] and hold["lease_id"] not in c.p.leases
                background_start = c.t
    assert background_start == 9
    assert len([r for r in c.p.events("background") if r["type"] == "started"]) == 1


def test_estimate_bucket_freeze_and_attempt_uniqueness():
    for frozen in (False, True):
        c = Cluster(frozen=frozen)
        for i in range(5):
            c.add(str(i))
            lease = c.run()[0]
            c.p.release(lease["lease_id"], elapsed_ms=200 + i, peak_mem_mib=80 + i)
        c.add("pred")
        c.add("pred")
        with pytest.raises(Problem) as exc:
            c.add("other", run_id="pred", step_id="pred")
        assert exc.value.code == "ATTEMPT_EXISTS"
        p = c.run()[0]["profile"]
        assert (p["estimated_ms"], p["mem_mib"]) == ((100, 64) if frozen else (202, 84))
