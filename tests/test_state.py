import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from mosaic.protocol import Problem
from mosaic.store import Store
from scripts.cluster import wait


def test_state_atomic_audit_and_conflicts(tmp_path):
    store = Store(tmp_path / "app.db")
    with pytest.raises(Problem) as error:
        store.state_get("one", "key")
    assert error.value.code == "STATE_NOT_FOUND"
    with pytest.raises(Problem, match="Version"):
        store.state_put("one", "key", "a", "bob", 1)
    assert store.state_put("one", "key", None, "a", 0)["version"] == 1
    with pytest.raises(Problem) as error:
        store.state_put("one", "key", "b", "bob", 0)
    assert error.value.code == "VERSION_CONFLICT"
    assert store.state_put("one", "key", ["x", 2], "bob")["version"] == 2
    store.db.execute(
        "CREATE TRIGGER reject_audit BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT,'reject'); END"
    )
    with pytest.raises(sqlite3.IntegrityError):
        store.state_put("one", "key", "never committed", "bob", 2)
    assert store.state_get("one", "key")["value"] == ["x", 2]
    assert [e["version"] for e in store.events()] == [2, 1]
    store.close()


def test_concurrent_cas_through_two_nodes(live_cluster):
    with live_cluster() as c:
        path = "state/job:7/result"
        assert c.api("b", path, status=404)["code"] == "STATE_NOT_FOUND"
        c.api(
            "b",
            path,
            {"value": {"count": 0}, "actor": "alice", "expected_version": 0},
            method="PUT",
        )
        barrier = Barrier(2)

        def write(where):
            node, actor = where
            barrier.wait(timeout=5)
            response = c.http.put(
                c.url(node) + "/v1/" + path,
                headers={"Authorization": "Bearer " + c.token},
                json={"value": {"winner": actor}, "actor": actor, "expected_version": 1},
            )
            return response.status_code, response.json()

        with ThreadPoolExecutor(2) as pool:
            winner, loser = sorted(pool.map(write, [("b", "alice"), ("c", "test")]))
        assert winner[0] == 200 and loser[0] == 409 and loser[1]["code"] == "VERSION_CONFLICT"
        row = winner[1]
        assert row["version"] == 2 and row["value"]["winner"] == row["updated_by"]
        assert c.api("core", "state/job:7") == [row]
        assert c.api("c", path) == row
        assert (
            len([e for e in c.api("core", "audit", admin=True) if e["type"] == "state_updated"])
            == 2
        )


def test_local_state_isolated_while_offline(live_cluster):
    with live_cluster() as c:
        data = {"actor": "alice", "value": 10}
        c.api("b", "state/global/key", data, method="PUT")
        c.crash_core()
        for k in ("b", "c"):
            wait(lambda k=k: c.api(k, "status")["state"] == "DEGRADED_LOCAL")
        row = c.api("b", "state/local:job/key", data, method="PUT")
        assert c.api("b", "state/local:job/key") == row
        assert c.api("c", "state/local:job") == []
        for addr in ["state/global", "state/global/key"]:
            assert c.api("b", addr, status=503)["code"] == "OFFLINE"
        assert c.api("b", "state/global/key", data, method="PUT", status=503)["code"] == "OFFLINE"
        c.start("core")
        wait(lambda: c.api("b", "status")["state"] == "CONNECTED")
        assert c.api("core", "state/local:job") == []
        assert c.api("b", "state/global/key")["version"] == 1
