import json
from collections import Counter

import pytest

from eval.replay import POLICIES, from_e1, replay, trace
from mosaic.scheduler import DispatchQueue


def job(tid, sid="default", priority=1):
    return {
        "op": "execute",
        "row": {"task_id": tid, "session_id": sid, "priority": priority, "text": "private"},
        "request": {"payload": "SECRET"},
    }


@pytest.mark.parametrize("policy", POLICIES)
def test_snapshot_slots_control_cancellation_and_requeue(policy):
    clock = [10.0]
    q = DispatchQueue(policy=policy, max_inflight=1, clock=lambda: clock[0])
    q.put_nowait(job("active", priority=2))
    first = q._take()["row"]
    q.put_nowait(job("canceled", priority=0))
    q.release("canceled", reason="cancel")
    q.put_nowait(job("foreground", priority=0))
    q.put_nowait(job("canceled", priority=1))
    q.put_nowait({"op": "decision"})
    q.put_nowait({"op": "cancel"})
    assert q._take()["op"] == "decision"
    assert q._take()["op"] == "cancel"
    assert q._take() is None
    snap = q.snapshot()
    assert snap["inflight"] == first["slot"] == 1
    assert snap["queued"] == 2
    assert snap["waiting"][0]["task_id"] == "foreground"
    assert "SECRET" not in json.dumps(snap) and "private" not in json.dumps(snap)
    assert snap["recent"][0]["release_reason"] == "cancel"
    snap["running"][0]["slot"] = -1
    assert q.snapshot()["running"][0]["slot"] == 1
    clock[0] += 0.3
    assert q.release("active", reason="approval")["release_reason"] == "approval"
    assert q.snapshot()["usage_ms"]["default"] == pytest.approx(300)
    assert q._take()["row"]["task_id"] == "foreground"
    q.release("foreground")
    assert q._take()["row"]["queue_seq"] == 4
    q.release("canceled")
    assert q._take() is None


@pytest.mark.parametrize("policy", POLICIES)
def test_exact_aging_and_history_boundaries(policy):
    t = [0.0]
    q = DispatchQueue(policy, clock=lambda: t[0])
    q.put_nowait(job("a"))
    q._take()
    t[0] = 0.5
    q.release("a")
    q.put_nowait(job("b"))
    t[0] = 2.5
    pending = q.snapshot()["waiting"][0]
    assert pending["age_boost"] == int(policy in ("static_aging", "mlfq"))
    assert pending["penalty"] == int(policy == "mlfq")
    t[0] = 60.5
    q.prune()
    q.put_nowait(job("c"))
    assert q.snapshot()["usage_ms"] == {}
    assert q._take()["row"]["task_id"] == "b"
    assert q._take()["row"]["penalty"] == 0


@pytest.mark.parametrize("workload,n", [("W1", 100), ("W2", 80), ("W3", 212)])
@pytest.mark.parametrize("slots", [1, 4])
def test_virtual_traces(workload, n, slots):
    jobs = trace(workload)
    assert len(jobs) == n
    if workload == "W2":
        assert Counter(j["session_id"] for j in jobs) == dict.fromkeys("HIJK", 20)
    for policy in POLICIES:
        run = replay(jobs, policy, slots)
        m = run["metrics"]
        assert m["completed"] == n and m["peak"] <= slots
        assert m["undispatched"] == m["max_arrival_error_ms"] == 0
        rows = run["rows"]
        assert all(x["turnaround_ms"] == x["delay_ms"] + x["wait_ms"] for x in rows)
        if policy == "fifo":
            assert [x["dispatched_at"] for x in rows] == sorted(x["dispatched_at"] for x in rows)
        if workload == "W3" and slots == 1:
            assert (
                m["background_max_ms"]
                == {"fifo": 1299, "static": 25299, "static_aging": 4779, "mlfq": 4779}[policy]
            )
        if workload == "W2" and slots == 1:
            assert m["demoted"] == (24 if policy == "mlfq" else 0)
        if workload == "W1" and slots == 1:
            assert m["interactive_p95_ms"] == (
                230 if policy in ("static", "static_aging") else 7950
            )


def test_actual_process_smoke():
    result = replay(trace("W1")[:3], "static_aging", 2, real=True)
    assert result["metrics"]["completed"] == 3
    for r in result["rows"]:
        assert r["ended_at"] - r["dispatched_at"] >= r["delay_ms"]
        assert r["arrival_error_ms"] >= 0


def test_e1_import_keeps_failed_first_attempts():
    r = {
        "arm": "B2",
        "round": 1,
        "attempt": 1,
        "case_id": "M01",
        "task_id": "calc",
        "session_id": "s",
        "enqueued_at": 3.4,
        "dispatched_at": 3.5,
        "ended_at": 3.6,
        "kind": "background",
        "priority": 2,
    }
    jobs, notes = from_e1(
        [
            r,
            dict(r, case_id="M02", error="TIMEOUT"),
            dict(r, attempt=2),
            dict(r, case_id="M03", ended_at=None),
        ]
    )
    assert [(x["arrival_ms"], x["delay_ms"]) for x in jobs] == [(0, 100), (100, 100)]
    assert len(notes) == 7
    assert notes[0][-1] == "TIMEOUT" and notes[-1][0] == "M08"
