import random
import sqlite3

import pytest

from mosaic.placement import Placement
from mosaic.protocol import Problem
from mosaic.resources import Sampler, budget, local_check

SAMPLE = {"cpu_m": 4000, "free_cpu_m": 3800, "mem_mib": 4096, "free_mem_mib": 3500}


def step(key, node="b", cpu=100, mem=64, **extras):
    return dict(
        key=key,
        run_id=key,
        step_id=key,
        plan_rev=1,
        attempt=1,
        epoch="core",
        user="u",
        session_id=key,
        base=1,
        nodes=[node],
        tool="tool",
        version="1",
        profile={"cpu_m": cpu, "mem_mib": mem, "estimated_ms": 1000},
        **extras,
    )


def register(p, node="b", boot="start", seq=1, sample=SAMPLE, active=None):
    return p.update(node, boot, seq, sample, active or [], {"tool": "1"}, 8)


def test_sampler_nested_cgroup_interval_and_reset(tmp_path):
    proc, cg = tmp_path / "proc", tmp_path / "cg"
    (proc / "self").mkdir(parents=True)
    (proc / "self/cgroup").write_text("0::/parent/child")
    (proc / "meminfo").write_text("MemTotal: 8192000 kB\nMemAvailable: 4096000 kB\n")
    (cg / "parent/child").mkdir(parents=True)
    (cg / "parent/cpu.max").write_text("150000 100000")
    (cg / "parent/cpu.stat").write_text("usage_usec 2000")
    (cg / "parent/child/cpu.max").write_text("max 100000")
    (cg / "parent/child/memory.max").write_text(str(2048 << 20))
    (cg / "parent/child/memory.current").write_text(str(800 << 20))
    (proc / "stat").write_text("cpu 40 0 0 60 0 0 0 0 0 0\ncpu0 0\ncpu1 0")
    now = 0
    sampler = Sampler(proc, cg, tmp_path, clock=lambda: now)
    first = sampler.sample()
    assert first["free_cpu_m"] is None and first["cpu_m"] == 1500
    assert first["mem_mib"] == 2048 and first["free_mem_mib"] == 1248
    assert local_check(first, step("x")["profile"], []) == "SAMPLE_UNKNOWN"
    now = 1
    (proc / "stat").write_text("cpu 50 0 0 150 0 0 0 0 0 0\ncpu0 0\ncpu1 0")
    (cg / "parent/cpu.stat").write_text("usage_usec 502000")
    assert sampler.sample()["free_cpu_m"] == 1000
    now = 2
    (proc / "stat").write_text("cpu 140 0 0 160 0 0 0 0 0 0\ncpu0 0\ncpu1 0")
    assert sampler.sample()["free_cpu_m"] == 200
    now = 3
    (proc / "stat").write_text("cpu 1 0 0 1\ncpu0 0\ncpu1 0")
    assert sampler.sample()["free_cpu_m"] is None
    (proc / "meminfo").write_text("")
    assert sampler.sample() == {}


def test_formula_conservative_and_exact_attribution():
    p = {"cpu_m": 1000, "mem_mib": 800}
    busy = dict(SAMPLE, free_cpu_m=1700, free_mem_mib=1800)
    conservative = budget(busy, [p])
    assert conservative["conservative"]
    assert conservative["grantable"] == {"cpu_m": 100, "mem_mib": 385, "gpu_mib": 0}
    exact = budget(busy, [p], {"cpu_m": 1500}, attributed={"cpu_m": 1200, "mem_mib": 500})
    assert exact["grantable"] == {"cpu_m": 500, "mem_mib": 885, "gpu_mib": 0}
    assert local_check(busy, p, [p]) == "INSUFFICIENT_CPU_M"
    assert local_check(SAMPLE, p, []) is None
    assert local_check(SAMPLE, dict(p, gpu_mib=1), []) == "INSUFFICIENT_GPU_MIB"
    assert local_check(SAMPLE, dict(p, cpu_m=True), []) == "INVALID_PROFILE"


def test_development_only_for_explicit_host():
    sample = {"cpu_m": 1000, "free_cpu_m": 960, "mem_mib": 892, "free_mem_mib": 254}
    request = step("x", "c")
    assert local_check(sample, request["profile"], []) == "INSUFFICIENT_MEM_MIB"
    assert local_check(sample, request["profile"], [], development=True) is None
    p = Placement(sqlite3.connect(":memory:"), development_hosts={"azure"})
    register(p, "c", sample=sample)
    p.enqueue(request)
    p.enqueue(step("y", "c"))
    with pytest.raises(Problem) as exc:
        p.enqueue(step("z", "c", mem=65))
    assert exc.value.code == "RESOURCE_TOO_LARGE"
    assert len(p.tick()) == 1
    assert p.ready["y"]["reason"] == "DEVELOPMENT_LIMIT"
    assert p.snapshot()["development_hosts"] == ["azure"]


def test_shared_budget_rollbacks_and_stale_messages():
    now = 0.0
    p = Placement(sqlite3.connect(":memory:"), caps={"local": {"mem_mib": 1024}}, clock=lambda: now)
    assert register(p)
    assert register(p, "d", sample=dict(SAMPLE, host_id="spoof"))
    assert not register(p, "outsider")
    for key, node in zip("xyz", "bdd", strict=True):
        p.enqueue(step(key, node, mem=512))
    x, y = p.tick()
    assert x["node"] == "b" and y["node"] == "d"
    assert p.ready["z"]["reason"] == "INSUFFICIENT_MEM_MIB"
    assert p.snapshot()["hosts"][0]["reserved"]["mem_mib"] == 1024
    lid = x["lease_id"]
    assert not p.claim(lid, "d", "start")
    assert not p.claim(lid, "b", "old")
    assert p.claim(lid, "b", "start") and not p.claim(lid, "b", "start")
    assert p.started(lid) and not p.started(lid)
    p.drain(lid)
    assert p.tick() == []
    assert p.release(lid, "stopped") and not p.release(lid, "stopped")
    assert p.tick()[0]["key"] == "z"
    now = 5
    assert not p.claim(y["lease_id"], "d", "start")
    assert not p.tick()
    assert not p.leases
    p.enqueue(step("y", "d", mem=512))
    assert p.tick()[0]["wait_ms"] == 5000


def test_seq_loss_reconciliation_and_restart(tmp_path):
    now = 0.0
    db = sqlite3.connect(tmp_path / "core.db")

    def core():
        return Placement(db, clock=lambda: now)

    p = core()
    assert register(p)
    assert not register(p, boot="rogue")
    p.enqueue(step("alpha"))
    p.enqueue(step("beta"))
    first, second = p.tick()
    lid = first["lease_id"]
    assert p.claim(lid, "b", "start") and p.started(lid)
    p = core()
    assert list(p.leases) == [lid] and p.leases[lid]["state"] == "DRAINING"
    assert not p.claim(second["lease_id"], "b", "start")
    assert not register(p, seq=1)
    assert register(p, seq=2, active=[lid])
    assert lid in p.leases
    assert register(p, seq=3, active=["unknown"])
    assert not p.leases
    assert [r["type"] for r in p.events("alpha")][-2:] == ["reconciled", "released"]
    p.enqueue(step("x"))
    assert p.tick() == [] and p.ready["x"]["reason"] == "RECONCILING"
    assert register(p, seq=4)
    now = 6.001
    assert not register(p, seq=4)
    assert not p.tick() and p.ready["x"]["reason"] == "SAMPLE_STALE"
    now = 9
    assert not p.tick() and p.ready["x"]["reason"] == "NODE_OFFLINE"
    assert register(p, boot="new", seq=1)
    p.disconnect("b")
    assert not register(p, boot="start", seq=5)
    assert register(p, boot="new", seq=2)
    assert p.tick()[0]["key"] == "x"


def test_random_10000_interleavings_no_leak_or_duplicate():
    rng = random.Random(1701)
    db = sqlite3.connect(":memory:")
    now = 0
    seq = 0
    ended = set()
    issued = set()

    def start():
        return Placement(db, caps={"local": {"cpu_m": 1000, "mem_mib": 512}}, clock=lambda: now)

    p = start()

    def heartbeat():
        nonlocal seq
        seq += 1
        active = [lid for lid, r in p.leases.items() if r["state"] in ("CLAIMED", "RUNNING")]
        assert register(p, seq=seq, active=active)

    heartbeat()
    for i in range(10000):
        now += rng.random() * 0.05
        action = rng.randrange(20)
        lid = rng.choice(list(p.leases)) if p.leases else "missing"
        if action < 5 and len(p.ready) < 5:
            p.enqueue(step(str(i), cpu=rng.choice([100, 500]), mem=rng.choice([64, 128])))
        elif action < 8:
            p.claim(lid, "b", "start")
        elif action < 10:
            p.started(lid)
        elif action < 13:
            p.drain(lid)
        elif action < 15:
            p.release(lid, "terminal")
            assert not p.release(lid, "duplicate")
        elif action == 15:
            p.disconnect("b")
        elif action == 16:
            p = start()
        else:
            heartbeat()
        rows = p.tick()
        assert issued.isdisjoint(r["lease_id"] for r in rows)
        issued.update(r["lease_id"] for r in rows)
        assert ended.isdisjoint(p.leases)
        ended.update(issued - p.leases.keys())
        leases = list(p.leases.values())
        assert len({r["key"] for r in leases}) == len(leases)
        for dim, cap in (("cpu_m", 1000), ("mem_mib", 512)):
            assert 0 <= sum(r["profile"][dim] for r in leases) <= cap
    p.disconnect("b")
    heartbeat()
    assert not p.leases and len(issued) > 500
    assert db.execute(
        "SELECT count(*) FROM resource_leases WHERE state!='RELEASED'"
    ).fetchone() == (0,)
    assert db.execute(
        "SELECT count(*) FROM decision_events WHERE json_extract(body,'$.type')='released'"
    ).fetchone() == (len(issued),)
