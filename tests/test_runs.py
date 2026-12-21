import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from mosaic.data_tasks import combine, config, reference, shard
from mosaic.effects import Effects
from mosaic.planner import RunCreate, plan, shipping_values, validate
from mosaic.protocol import Problem
from scripts.cluster import wait


def test_planner():
    s = RunCreate(request_id="a", workspace_id="shipping-demo", goal="修复运费")
    steps = plan(s)
    steps[0].needs = ["publish"]
    with pytest.raises(Problem, match="Cycle"):
        validate(steps)
    with pytest.raises(Problem):
        plan(s.model_copy(update={"placement": "foreign"}))
    with pytest.raises(Problem):
        shipping_values('print("unsafe")')


def test_effect_reconcile(tmp_path):
    db = sqlite3.connect(tmp_path / "daemon.db")
    storage = Effects(tmp_path, db)
    req = ("r", "result.json", "demo", "approval-1")
    assert storage.publish(*req, 1)["created"]
    path = storage.path("r", "result.json")
    inode = path.stat().st_ino
    db.execute("UPDATE effects SET status='PREPARED',commit_count=0")
    db.commit()
    assert not Effects(tmp_path, db).publish(*req, 2)["created"]
    assert path.stat().st_ino == inode
    with pytest.raises(Problem):
        storage.publish(*req, 1)
    with pytest.raises(Problem):
        storage.publish("r", "result.json", "unexpected", "approval-1", 2)
    path.write_text("replaced")
    with pytest.raises(Problem):
        storage.publish(*req, 2)
    assert path.read_text() == "replaced"
    db.close()


@pytest.mark.parametrize(
    "ws,goal,b,c,result",
    [
        ("text", "词频前 2", "A a Foo", "B b a", [["a", 3], ["b", 2]]),
        ("numbers", "统计", [2, 4], [6], {"n": 3, "sum": 12, "mean": 4, "variance": 8 / 3}),
        ("numbers", "分桶", [-1, 0], [10, 20], [1, 1, 1, 1]),
        (
            "orders",
            "按元合并",
            [["a", "N", 90, 1]],
            [["a", "N", 123, 2]],
            {"count": 1, "unit": "元", "totals": {"N": "1.23"}},
        ),
    ],
)
def test_data_tasks(ws, goal, b, c, result):
    spec = RunCreate(workspace_id=ws, request_id="r", goal=goal, inputs={"b": b, "c": c})
    rule = config(spec)
    assert combine(rule, [shard(rule, b), shard(rule, c)]) == reference(rule, spec.inputs) == result


def test_runs(live_cluster):
    with live_cluster(slots=1) as c:
        body = {
            "request_id": "run-1",
            "goal": "词频前 1",
            "workspace_id": "text",
            "inputs": {"b": "OS OS cpu", "c": "os cpu"},
        }
        c.api("b", "runs", body, status=403)

        def create(_):
            r = c.http.post(
                c.url("b") + "/v1/runs", json=body, headers={"Authorization": "Bearer " + c.admin}
            )
            return r.status_code, r.json()["run_id"]

        with ThreadPoolExecutor(2) as pool:
            a, b = pool.map(create, range(2))
        assert sorted([a[0], b[0]]) == [200, 202] and a[1] == b[1]
        c.api("b", "runs", dict(body, goal="词频前 2"), admin=True, status=409)
        path = "runs/" + a[1]

        def get(state):
            return wait(lambda: row if (row := c.api("b", path))["state"] == state else None)

        gate = get("waiting_approval")
        assert all(not q["inflight"] for q in c.api("b", "scheduler/snapshot")["nodes"].values())
        c.api(
            "b",
            path + "/decision",
            {"approval_id": "stale", "approve": True},
            admin=True,
            status=409,
        )

        def accept(row):
            c.api(
                "b",
                path + "/decision",
                {"approval_id": row["approval"]["approval_id"], "approve": True},
                admin=True,
            )

        accept(gate)
        r = get("succeeded")
        assert json.loads(r["candidate"]) == [["os", 3]]
        assert len([e for e in r["events"] if e["kind"] == "dispatched"]) == 7
        assert r["version"] == len(r["events"])
        assert all(s["state"] == "passed" for s in r["steps"])
        old = r["run_id"]
        r = c.api(
            "b", "runs", dict(body, request_id="next", goal="沿用上次"), admin=True, status=202
        )
        path = "runs/" + r["run_id"]
        assert old != r["run_id"] and any(e["kind"] == "memory_selected" for e in r["events"])
        accept(get("waiting_approval"))
        assert get("succeeded")["candidate"] == '[["os", 3]]'
        r = c.api(
            "b",
            "runs",
            dict(body, request_id="third", budget={"tool_calls": 1}),
            admin=True,
            status=202,
        )
        path = "runs/" + r["run_id"]
        assert get("failed")["error"] == "BUDGET_EXHAUSTED"
