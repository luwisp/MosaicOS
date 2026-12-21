from mosaic.store import Store
from scripts.cluster import wait


def restart_core(c):
    c.crash_core()
    wait(lambda: c.api("c", "status")["state"] == "DEGRADED_LOCAL")
    c.start("core")
    wait(lambda: len(c.api("b", "discover")) == 4 and c.api("c", "status")["state"] == "CONNECTED")


def test_recovery_preserves_only_checkpointed_work(tmp_path):
    path = tmp_path / "state.db"
    store = Store(path)
    for tid in ("saved", "plain"):
        store.start({"task_id": tid, "state": "working"})
    store.checkpoint("saved", 1, {"counter": 1})
    store.checkpoint("saved", 2, {"counter": 2})
    store.close()
    store = Store(path)
    assert store.get("saved")["state"] == "paused" and store.get("saved")["last_step"] == 2
    assert store.get("plain")["error"] == "RESTARTED"
    assert store.latest("saved")["state"] == {"counter": 2}
    store.close()


def test_three_step_core_sigkill_and_explicit_resume(live_cluster):
    with live_cluster() as c:
        sid = c.session("mosaic://c/test", max_turns=1)
        tid = c.send(
            sid, {"steps": ["first", "second", "third"], "delay_ms": 1150}, blocking=False
        )["task_id"]
        path = "tasks/" + tid
        wait(lambda: c.api("core", path).get("last_step") == 2)
        restart_core(c)
        row = c.api("b", path)
        assert row["state"] == "paused" and row["last_step"] == 2
        resumed = c.api("b", path + "/resume", {})
        assert resumed["attempt"] == 2 and resumed["task_id"] == tid
        assert c.api("core", path + "/resume", {}, status=409)["code"] == "NOT_RESUMABLE"
        assert (
            c.api("core", path + "/checkpoint", {"step": 3, "state": {}, "attempt": 1}, status=409)[
                "code"
            ]
            == "NOT_RUNNING"
        )
        final = c.final(tid)
        assert final["state"] == "completed" and final["last_step"] == 3
        assert final["result"]["text"] == "third"
        assert final["result"]["executed_steps"] == [3] and final["result"]["resumed_from"] == 2
        events = c.api("c", "audit", admin=True)
        assert [
            (e["attempt"], e["step"])
            for e in reversed(events)
            if e["type"] == "mock_step" and e["task_id"] == tid
        ] == [(1, 1), (1, 2), (2, 3)]
        assert sum(e["type"] == "task_resumed" for e in c.api("core", "audit", admin=True)) == 1


def test_user_checkpoint_and_no_replay_without_resume(live_cluster):
    with live_cluster() as c:
        sid = c.session("mosaic://c/test")
        tid = c.send(sid, {"text": "checkpoint", "delay_ms": 2000}, blocking=False)["task_id"]
        path = "tasks/" + tid
        data = {"state_json": {"partial": True}, "step": 2}
        saved = c.api("b", path + "/checkpoint", data)
        assert c.api("core", path + "/checkpoint", data) == saved
        assert (
            c.api("c", path + "/checkpoint", {"step": 1, "state": {}}, status=409)["code"]
            == "CHECKPOINT_CONFLICT"
        )
        restart_core(c)
        assert c.api("core", path)["state"] == "paused"
        assert c.api("b", path + "/cancel", {})["state"] == "canceled"
        assert c.api("core", path + "/resume", {}, status=409)["code"] == "NOT_RESUMABLE"


def test_approval_has_checkpoint_and_requires_fresh_consent(live_cluster):
    with live_cluster(slots=1) as c:
        sid = c.session("mosaic://c/shell")
        tid = c.send(sid, {"argv": ["touch", "sensitive"]}, blocking=False)["task_id"]
        c.approval(tid)
        assert c.api("core", "tasks/" + tid)["last_step"] == 0
        events = [
            e["type"] for e in reversed(c.api("c", "audit", admin=True)) if e.get("task_id") == tid
        ]
        assert events.index("checkpoint") < events.index("approval_needed")
        restart_core(c)
        assert c.api("b", "tasks/" + tid)["state"] == "paused"
        c.api("core", "tasks/" + tid + "/resume", {})
        assert c.approval(tid)["argv"] == ["touch", "sensitive"]
        c.api("core", "approvals/" + tid, {"approve": False}, admin=True)
        assert c.final(tid)["error"] == "DENIED"
        assert not (c.data / "c" / "work" / "sensitive").exists()


def test_memory_query_scope_and_restart(live_cluster):
    with live_cluster() as c:
        sid = c.session("mosaic://c/test")
        record = {"content": "完成 build 阶段", "tags": ["ci", "构建"]}
        for scope, owner in (("persistent", "test"), ("session", sid), ("persistent", "global")):
            c.api("b", f"memory/{scope}/{owner}/stage", record, method="PUT")
        c.api(
            "b",
            "memory/persistent/test/other",
            {"content": "build", "tags": ["cicd"]},
            method="PUT",
        )

        def query(scope, owner, suffix=""):
            return c.api("c", f"memory/query?scope={scope}&owner={owner}&q=BUILD&tag=ci{suffix}")

        assert query("session", "other") == []
        assert query("persistent", "test", "-other") == []
        restart_core(c)
        for scope, owner in (("persistent", "test"), ("session", sid), ("persistent", "global")):
            rows = query(scope, owner)
            assert (
                len(rows) == 1 and rows[0]["key"] == "stage" and rows[0]["tags"] == record["tags"]
            )
        assert c.send(sid, {"text": "use session after restart"})["state"] == "completed"


def test_local_daemon_restart_resumes_offline_and_preserves_session_memory(live_cluster):
    with live_cluster() as c:
        c.stop("core")
        wait(lambda: c.api("b", "status")["state"] == "DEGRADED_LOCAL")
        sid = c.session("mosaic://local/bob")
        c.api("b", f"memory/session/{sid}/note", {"content": "offline"}, method="PUT")
        task = c.send(sid, {"text": "batch", "steps": 2, "delay_ms": 550}, blocking=False)
        path = "tasks/" + task["task_id"]
        wait(lambda: c.api("b", path).get("last_step") == 1)
        daemon = c.procs.pop("b")
        daemon.kill()
        daemon.wait()
        c.start("b")
        wait(lambda: c.api("b", "status"))
        assert c.api("b", path)["state"] == "paused"
        c.api("b", path + "/resume", {})
        row = c.final(task["task_id"])
        assert row["result"]["executed_steps"] == [2]
        assert c.api("b", f"memory/query?scope=session&owner={sid}")[0]["content"] == "offline"
