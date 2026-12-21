import json
from pathlib import Path
from copy import deepcopy

import pytest
from mosaic.protocol import Problem
from mosaic.goals import Goal
from mosaic.core import Core
from scripts import goals_matrix, report_v2
from scripts.lab import until, upload


def test_development_oracle_and_matrix():
    controls = goals_matrix.selftest()
    assert controls["data_verified"] and not controls["hidden_verified"]
    for name, blocks, targets in [("E4", 216, 216), ("E6", 9, 108)]:
        rows = goals_matrix.matrix(name)
        assert len(rows) == blocks
        assert sum(len(goals_matrix.schedule(row)) for row in rows) == targets


def test_missing_measurements(tmp_path):
    result = report_v2.verify(tmp_path)
    assert result["E4"]["correct"] is None and result["E6"]["correct"] is None
    assert result["E5"]["formal_batches"] == result["E7"]["observed"] == 0


def test_concurrent_send_shares_grants(live_cluster, monkeypatch):
    monkeypatch.setenv("MOSAIC_ADMIT_SEND", "1")
    with live_cluster() as c:
        sid = c.session("mosaic://c/test")
        row = c.send(sid, {"text": "hello", "delay_ms": 400}, blocking=False)

        def started():
            return next(
                (
                    l
                    for l in c.api("core", "scheduler/snapshot")["leases"]
                    if l["run_id"] == row["task_id"] and l["state"] == "RUNNING"
                ),
                None,
            )

        from scripts.cluster import wait

        grant = wait(started, 4)
        assert grant["tool"] == "legacy.send" and grant["node"] == "c"
        assert c.final(row["task_id"])["state"] == "completed"
        assert c.api("core", "scheduler/snapshot")["leases"] == []


def test_preexecution_budget_no_partials(live_cluster):
    with live_cluster() as c:
        ids = upload(c, "numbers", [("b", [4]), ("c", [5])])
        r = c.api(
            "core",
            "goals",
            dict(
                request_id="tiny", asset_ids=ids, goal="计算两地整数总和", budget={"tool_calls": 2}
            ),
            admin=True,
            status=202,
        )
        r = until(c, r["run_id"], [], 5)
        assert r["error"]["code"] == "BUDGET_EXCEEDED"
        assert r["usage"]["tool_calls"] == 0 and not r["artifacts"]


def test_explicit_memory_scope(tmp_path):
    core = Core(tmp_path / "check.db")
    try:
        with pytest.raises(Problem) as exc:
            core.goals.memory(
                dict(
                    session_id="private",
                    memories=[dict(scope="session", owner="other", key="unit")],
                )
            )
        assert exc.value.code == "POLICY_DENIED"
        with pytest.raises(Problem) as exc:
            core.goals.create(
                Goal(
                    request_id="select",
                    goal="直接回答合计",
                    memories=[dict(scope="persistent", owner="global", key="hint")],
                )
            )
        assert exc.value.code == "POLICY_DENIED"
    finally:
        core.store.close()


def test_recovery_evidence_tamper_detection():
    path = Path(__file__).resolve().parents[1] / "results/m9-dev/E7/1-lost_receipt.json"
    if not path.exists():
        pytest.skip("Development archive unavailable")
    row = json.loads(path.read_text())
    assert report_v2.recheck(row)
    duplicate = deepcopy(row)
    duplicate["after"]["ledger"][0][-1] = 2
    with pytest.raises(ValueError):
        report_v2.recheck(duplicate)
    duplicate = deepcopy(row)
    duplicate["events"].append(next(e for e in row["events"] if e["type"] == "released"))
    with pytest.raises(ValueError):
        report_v2.recheck(duplicate)
