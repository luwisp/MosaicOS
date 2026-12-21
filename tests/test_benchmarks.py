"""Check M5 measurement contracts without network access or third-party agents."""

import json
from argparse import Namespace
from collections import Counter
from itertools import product

import pytest

from scripts import benchmark as bench


def test_group_matrix_and_workload():
    ipc = bench.groups(Namespace(bench=1, ssh="azure"))
    assert {(g["remote"], g["blocking"]) for g in ipc} == set(product([True, False], repeat=2))
    local = bench.groups(Namespace(bench=1, ssh=None))
    assert not any("SSH" in g["label"] for g in local)
    queue = bench.groups(Namespace(bench=2))
    assert {(g["policy"], g["slots"]) for g in queue} == set(product(["fifo", "mlfq"], [1, 2, 4]))
    outage = bench.groups(Namespace(bench=3))
    assert {(g["heartbeat"], g["depth"]) for g in outage} == set(product([1, 3, 5], [10, 100, 500]))
    assert [g["agents"] for g in bench.groups(Namespace(bench=4))] == [10, 25, 50]
    jobs = bench.mixed_workload(100, 51)
    assert Counter(jobs) == {20: 70, 300: 30}
    assert jobs == bench.mixed_workload(100, 51)
    assert jobs != bench.mixed_workload(100, 52)


def test_percentiles_use_linear_interpolation():
    assert bench.stats([20, 0, 10]) == pytest.approx(
        {"n": 3, "mean": 10, "max": 20, "p50": 10, "p95": 19, "p99": 19.8}
    )
    assert bench.stats([0.5])["p99"] == 0.5


def test_resume_respects_run_identity_and_existing_rows(monkeypatch, tmp_path):
    args = Namespace(bench=1, ssh=None, resume=None, output=tmp_path, parallel=2)
    visits = []

    def simulate(args, group):
        label = group.config["label"]
        visits.append(label)
        if label == "Local sync" and not group.rows:
            group.batch([0])
            raise TimeoutError("interrupted midway")
        group.batch([1])
        return {"count": len(group.rows)}

    monkeypatch.setattr(bench, "bench1", simulate)
    with pytest.raises(TimeoutError):
        bench.launch(args)
    (path,) = tmp_path.glob("*.json")
    earlier = json.loads(path.read_text())
    assert earlier["groups"][0]["failures"] == ["TimeoutError"]
    assert not earlier.get("complete")
    args.resume = path
    monkeypatch.setattr(bench, "source_hashes", lambda: {"source": "changed"})
    with pytest.raises(RuntimeError, match="Changed source"):
        bench.launch(args)
    monkeypatch.setattr(bench, "source_hashes", lambda: earlier["hashes"])
    bench.launch(args)
    restored = json.loads(path.read_text())
    assert restored["complete"]
    assert restored["groups"][0]["rows"] == [0, 1]
    assert restored["groups"][1:] == earlier["groups"][1:]
    bench.launch(args)
    assert len(visits) == 5
    assert restored == json.loads(path.read_text())


def test_cleanup_does_not_confuse_reused_pids(monkeypatch):
    processes = {
        1: {"start": 12, "state": "Z"},
        2: {"start": 2, "state": "R"},
        3: {"start": 3, "state": "Z"},
    }
    monkeypatch.setattr(bench, "read_proc", processes.get)
    report = bench.cleanup_report({(1, 1), (2, 2), (3, 3), (4, 4)})
    assert report["tracked"] == 4
    assert report["orphans"] == report["zombies"] == 1
    assert [p["pid"] for p in report["survivors"]] == [2, 3]


def test_submit_and_complete_on_real_local_workers():
    with bench.cluster({"b": ["alice", "bob"]}) as cluster:
        sid = cluster.session("mosaic://local/bob")
        sync = bench.echo(cluster, sid, True, 1, False)
        async_ = bench.echo(cluster, sid, False, 2, False)
    assert sync["task_id"] != async_["task_id"]
    assert sync["polls"] == 0
    assert async_["polls"] >= 1
    for row in [sync, async_]:
        assert 0 < row["submit_ms"] <= row["completion_ms"]
