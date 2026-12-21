import asyncio
import itertools
import time

from mosaic.scheduler import DispatchQueue
from scripts.cluster import wait


async def test_aging_demotion_and_full_control_channel():
    clock = [0.0]
    q = DispatchQueue(max_inflight=1, aging_s=2, clock=lambda: clock[0])

    def put(tid, priority=0, sid="fast"):
        q.put_nowait(
            {"op": "execute", "row": {"task_id": tid, "priority": priority, "session_id": sid}}
        )

    async def take():
        return (await asyncio.wait_for(q.get(), 1))["row"]

    put("long", sid="costly")
    assert (await take())["task_id"] == "long"
    put("old", priority=2)
    put("fast1")
    waiting = asyncio.create_task(q.get())
    await asyncio.sleep(0)
    assert not waiting.done()
    q.put_nowait({"op": "cancel"})
    q.put_nowait({"op": "decision"})
    assert (await waiting)["op"] == "cancel"
    assert (await q.get())["op"] == "decision"
    clock[0] = 0.6
    q.release("long")
    put("demoted", sid="costly")
    put("fast2")
    for tid in ("fast1", "fast2", "demoted"):
        row = await take()
        assert row["task_id"] == tid
        if tid == "demoted":
            assert row["effective_priority"] == 1
        q.release(tid)
    clock[0] = 4.01
    put("new")
    assert (await take())["task_id"] == "old"


def test_fifo_vs_mlfq_real_dispatch(live_cluster):
    waits = {}
    for policy in ("fifo", "mlfq"):
        with live_cluster(policy, 1) as c:
            sid = c.session("mosaic://c/test")
            tasks = []
            for i in range(3):
                row = c.send(sid, {"text": str(i), "delay_ms": 300}, priority=2, blocking=False)
                tasks.append(row["task_id"])
                if not i:
                    wait(lambda tid=tasks[0]: c.api("core", "tasks/" + tid)["dispatched_at"])
            high = c.send(sid, {"text": "high"}, priority=0, blocking=False)
            tasks.append(high["task_id"])
            rows = [c.final(t) for t in tasks]
            assert all(
                r["state"] == "completed"
                and r["enqueued_at"] <= r["dispatched_at"] <= r["ended_at"]
                for r in rows
            )
            order = sorted(rows, key=lambda r: r["ended_at"])
            assert all(a["ended_at"] <= b["dispatched_at"] for a, b in itertools.pairwise(order))
            assert [r["result"]["text"] for r in order] == (
                ["0", "high", "1", "2"] if policy == "mlfq" else ["0", "1", "2", "high"]
            )
            waits[policy] = rows[3]["dispatched_at"] - rows[3]["enqueued_at"]
    print("High priority wait seconds", waits)
    assert waits["mlfq"] < waits["fifo"] * 0.65


def test_full_node_accepts_decisions_and_abort(live_cluster):
    with live_cluster(slots=1) as c:
        sid = c.session("mosaic://c/shell")
        mock = c.session("mosaic://c/test")
        gate = c.send(sid, {"argv": ["touch", "never"]}, blocking=False)
        c.approval(gate["task_id"])
        queued = c.send(mock, {"text": "cancel me", "delay_ms": 5000}, blocking=False)["task_id"]
        assert c.api("b", "tasks/" + queued)["dispatched_at"] is None
        c.api("core", "approvals/" + gate["task_id"], {"approve": False}, admin=True)
        assert c.final(gate["task_id"])["error"] == "DENIED"
        wait(lambda: queued in c.api("c", "status")["active"])
        next_task = c.send(sid, {"argv": ["pwd"]}, blocking=False)
        assert c.api("b", "tasks/" + queued + "/cancel", {})["state"] == "canceled"
        assert c.final(next_task["task_id"])["state"] == "completed"
        wait(lambda: not c.api("c", "status")["active"])


def firings(c, uid):
    return [
        e
        for e in c.api("core", "audit", admin=True)
        if e["type"] == "trigger_fired" and e["trigger_id"] == uid
    ]


def test_timer_resume_and_delete(live_cluster):
    with live_cluster() as c:
        sid = c.session("mosaic://c/test")
        item = c.api(
            "b",
            "triggers",
            {"kind": "timer", "session_id": sid, "payload": {"text": "tick"}, "interval_s": 0.3},
        )
        uid = item["id"]
        assert c.api("c", "triggers")[0]["enabled"]
        wait(lambda: len(firings(c, uid)) >= 2)
        c.crash_core()
        c.start("core")
        wait(lambda: len(c.api("core", "discover")) == 4)
        before = len(firings(c, uid))
        wait(lambda: len(firings(c, uid)) > before)
        c.api("b", "triggers/" + uid, method="DELETE")
        assert not c.api("core", "triggers")
        events = firings(c, uid)
        assert len({e["task_id"] for e in events}) == len(events)
        last = c.final(events[0]["task_id"])
        assert last["result"]["text"] == "tick" and last["priority"] == 2
        time.sleep(0.5)
        assert firings(c, uid) == events


def test_dependency_success_only_and_terminal_mismatch(live_cluster):
    with live_cluster() as c:
        parent = c.session("mosaic://c/test")
        follow = c.session("mosaic://b/bob", source="test", node="c")
        for failed in (False, True):
            payload = {"text": "compile", "delay_ms": 400}
            if failed:
                payload["forward"] = ["mosaic://b/absent"]
            tid = c.send(parent, payload, blocking=False)["task_id"]
            item = c.api(
                "b",
                "triggers",
                {
                    "kind": "dependency",
                    "session_id": follow,
                    "payload": {"text": "test"},
                    "after_task_id": tid,
                },
            )
            uid = item["id"]
            assert c.final(tid)["state"] == ("failed" if failed else "completed")
            wait(
                lambda uid=uid: any(
                    r["id"] == uid and not r["enabled"] for r in c.api("core", "triggers")
                )
            )
            events = firings(c, uid)
            if failed:
                assert events == []
            else:
                assert len(events) == 1
                row = c.final(events[0]["task_id"])
                assert row["result"]["text"] == "test" and row["target"].startswith(
                    "mosaic://b/bob#"
                )


def test_timeout_while_queued_does_not_consume_or_release_another_slot(live_cluster):
    with live_cluster(slots=1) as c:
        sid = c.session("mosaic://c/test", max_turns=3)
        slow = c.send(sid, {"text": "first", "delay_ms": 450}, blocking=False)
        wait(lambda: c.api("core", "tasks/" + slow["task_id"])["dispatched_at"])
        short = c.send(sid, {"text": "expire"}, timeout_ms=70)
        assert short["error"] == "TIMEOUT" and short["dispatched_at"] is None
        next_task = c.send(sid, {"text": "next"})
        assert next_task["dispatched_at"] >= c.final(slow["task_id"])["ended_at"]
        assert next_task["result"]["text"] == "next"
        c.crash_core()
        c.start("core")
        wait(lambda: len(c.api("core", "discover")) == 4)
        error = c.api(
            "core", "send", {"session_id": sid, "payload": {"text": "fourth"}}, status=409
        )
        assert error["code"] == "TURN_LIMIT"
