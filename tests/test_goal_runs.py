import json
from mosaic.assets import MAX_BYTES
from scripts.lab import until, upload
from scripts.cluster import wait


def submit(c, ids, goal, token, **kw):
    spec = dict(request_id=token, goal=goal, asset_ids=ids, **kw)
    c.api("b", "goals", spec, status=403)
    first = c.api("b", "goals", spec, admin=True, status=202)
    assert first["run_id"] == c.api("b", "goals", spec, admin=True)["run_id"]
    assert (
        c.api("b", "goals", dict(spec, goal="另一个请求"), admin=True, status=409)["code"]
        == "REQUEST_CONFLICT"
    )
    return first["run_id"]


def test_goal_versions_and_artifacts(live_cluster):
    with live_cluster() as c:
        rid = submit(c, [], "统计最新订单收入", "r1", mode="preview")
        path = "runs/" + rid
        missing = until(c, rid, ["needs_input"], 5)
        assert missing["error"]["code"] == "NEEDS_INPUT"
        data = upload(
            c,
            "orders",
            [("b", [["x", "西", 300, 1]]), ("c", [["x", "西", 250, 2], ["y", "东", -30, 1]])],
        )
        c.api(
            "b",
            path + "/clarify",
            dict(expected_version=missing["version"], asset_ids=data),
            admin=True,
        )
        rev1 = until(c, rid, ["preview"], 5)
        assert not rev1["usage"]["tool_calls"]
        c.api(
            "b",
            path + "/replan",
            dict(expected_version=rev1["version"], goal="最新订单各地区收入和退款单号，导出 JSON"),
            admin=True,
        )
        rev2 = until(c, rid, ["preview"], 5)
        assert rev2["plan_rev"] == 2
        assert len(rev2["steps"]) > len(rev1["steps"])
        for version, status in [
            (rev1["version"], 409),
            (rev2["version"], 200),
            (rev2["version"], 409),
        ]:
            c.api("b", path + "/start", dict(expected_version=version), admin=True, status=status)
        r = until(c, rid, [], 12)
        assert r["state"] == "completed", r.get("error")
        assert [e["seq"] for e in r["events"]] == list(range(1, r["version"] + 1))
        assert r["verified"] and r["usage"]["tool_calls"] == len(r["steps"])
        assert c.api("b", path + "/artifacts/result.json") == {
            "totals": {"count": 2, "unit": "分", "totals": {"东": -30, "西": 250}},
            "refunds": ["y"],
        }
        assert all(
            c.api("b", "decisions/" + s["decision_id"])["node"] == s["node"] for s in r["steps"]
        )
        assert not c.api("b", "scheduler/snapshot")["leases"]


def test_goal_permissions(live_cluster):
    with live_cluster() as c:
        ids = upload(c, "orders", [("b", [["a", "A", 1, 1]]), ("c", [["b", "B", 2, 1]])], False)
        rid = submit(c, ids, "最新订单各地区收入", "blocked")
        r = until(c, rid, [], 5)
        assert r["error"]["code"] == "UNSUPPORTED" and r["usage"]["tool_calls"] == 0
        rid = submit(c, [ids[0]], "最新订单各地区收入", "local")
        r = until(c, rid, [], 8)
        assert r["state"] == "completed" and all(s["node"] == "b" for s in r["steps"])
        rid = submit(c, ids, "最新订单各地区收入，覆盖共享文件", "deny", publish="new.json")
        assert until(c, rid, [], 5)["error"]["code"] == "POLICY_DENIED"
        c.api(
            "b", "assets", dict(name="../danger", kind="text", value="abc"), admin=True, status=422
        )
        c.api(
            "b",
            "assets",
            dict(name="demo", kind="text", value="a" * MAX_BYTES),
            admin=True,
            status=409,
        )
        c.api(
            "b",
            "goals",
            dict(request_id="z", goal="upload", asset_ids=["a"] * 9),
            admin=True,
            status=422,
        )


def test_goal_share_restart(live_cluster):
    with live_cluster() as c:
        ids = upload(c, "numbers", [("b", [12, 5]), ("c", [31])])
        rid = submit(c, ids, "两地整数合计，批准后新建共享报告", "shared", publish="receipt.json")
        path = "runs/" + rid
        pending = until(c, rid, ["wait_approval"], 10)
        assert pending["approval"], pending["error"]
        approval = pending["approval"]["approval_id"]
        c.crash_core()
        c.start("core")
        wait(lambda: len(c.api("core", "discover")) == 4)
        paused = c.api("core", path)
        assert paused["state"] == "paused"
        c.api("core", path + "/resume", dict(expected_version=paused["version"]), admin=True)
        r = until(c, rid, ["wait_approval"], 10)
        assert r["approval"] and r["approval"]["approval_id"] != approval
        c.api(
            "core",
            path + "/decision",
            dict(approval_id=approval, approve=True),
            admin=True,
            status=409,
        )
        c.api(
            "core",
            path + "/decision",
            dict(approval_id=r["approval"]["approval_id"], approve=True),
            admin=True,
        )
        r = until(c, rid, [], 10)
        assert r["state"] == "completed", r["error"]
        assert json.loads((c.data / "b/runs/shared/receipt.json").read_text()) == {"sum": 48}
        assert all(s["reused"] for s in r["steps"] if s["tool"] == "read.shard")
