import hashlib
import json
from copy import deepcopy

import pytest

from mosaic.load_tools import workload
from scripts import bench_dispatch as bench


def test_matrix_and_public_private_trace():
    rows = bench._schedule(False)
    assert len(rows) == 144
    for code, count in zip(("W1", "W2", "W3", "W4"), (24, 28, 44, 120), strict=True):
        specs = bench.trace(code, 10100)
        assert len(specs) == 24 and sum(len(s["steps"]) for s in specs) == count
        files = bench._inputs(specs)
        public = json.dumps(files["scheduler"])
        assert all(field not in public for field in ("duration_us", "priority", "bottom", "args"))
        series = files["offline_four_slots_ms"]
        assert max(n for _, n in series["b"]) == (2 if code == "W3" else 4)
        for policy in range(6):
            assert sorted(
                r["order"] for r in rows if r["arm"] == f"S{policy}" and r["workload"] == code
            ) == list(range(1, 7))
        for spec in specs:
            for j, step in enumerate(spec["steps"]):
                data = ("|".join(map(str, [10100, code, spec["i"], step["id"]]))).encode()
                factor = 900 + int(hashlib.sha256(data).hexdigest()[:16], 16) % 201
                assert step["args"]["duration_us"] == step["profile"]["estimated_ms"] * factor
                assert step["trace"] == spec["i"] + (0 if code == "W3" else j)
    w1, w2, w3, w4 = [bench.trace(f"W{i}", 10100) for i in range(1, 5)]
    assert w1[12]["arrival_ms"] == 100 and w1[-1]["arrival_ms"] == 760
    assert [s["id"] for s in w2[-1]["steps"]] == ["a0", "q1"]
    assert w2[-1]["steps"][0]["nodes"] == ["gateway"]
    assert w3[0]["steps"][0]["nodes"] == ["b"] and w3[8]["arrival_ms"] == 50
    assert w4[-1]["arrival_ms"] == 5750 and w4[-1]["source"] == "standard"
    assert [s["needs"] for s in w4[0]["steps"]] == [[], [], ["c1"], ["c2"], ["i0", "i3"]]


@pytest.mark.parametrize(("code", "i"), [("W1", 12), ("W2", 19), ("W2", 21), ("W4", 0)])
async def test_actual_worker_all_families_and_invalid_digest(code, i):
    spec = bench.trace(code, 10199)[i]
    refs = {}
    for step in spec["steps"]:
        inputs = {p: refs[p] for p in step["needs"]}
        args = dict(step["args"], duration_us=500)
        output = await workload(step["tool"], inputs, args)
        refs[step["id"]] = output
        if inputs:
            bad = deepcopy(inputs)
            next(iter(bad.values()))["sha256"] = "0" * 64
            with pytest.raises(ValueError, match="digest"):
                await workload(step["tool"], bad, args)
    assert bench.validate(spec, output)
    output["body"]["result"] = False
    assert not bench.validate(spec, output)


class FixtureClient:
    def __init__(self):
        self.calls = 0

    def batch(self, workload, seed, policy):
        self.calls += 1
        events = []
        runs = []
        for spec in bench.trace(workload, seed):
            i = spec["i"]
            rid = f"test-{i}"
            start = i * 1_000_000_000
            step = spec["steps"][0]
            for delta, kind in enumerate(("ready", "reserved", "claimed", "started", "released")):
                events.append(
                    {
                        "type": kind,
                        "run_id": rid,
                        "step_id": step["id"],
                        "at_ns": start + 1_000_000 * delta,
                        "lease_id": rid,
                        "profile": step["profile"],
                        "host_id": "local",
                        "policy": policy,
                    }
                )
            runs.append(
                {
                    "i": i,
                    "run_id": rid,
                    "received_ns": start,
                    "completed_ns": start + (i + 10) * 1_000_000,
                    "state": "completed",
                    "answer": bench._expected(spec),
                    "steps": [
                        {
                            "id": step["id"],
                            "host": "local",
                            "node": "b",
                            "daemon_start_ns": 10 + start,
                            "daemon_end_ns": 100 + start,
                        }
                    ],
                }
            )
        return {"runs": runs, "events": events, "samples": []}


def test_batch_cost_failures_wait_and_missing_cells():
    requests = bench.trace("W1", 10199)
    raw = FixtureClient().batch("W1", 10199, "S5")
    score = bench.score(requests, raw, "S5")
    assert score["ui_p95_ms"] == max(score["ui_ms"]) == 33
    assert score["background_max_ms"] == 3
    assert score["stages"][0]["claim_to_start_ms"] == 1
    assert score["correct"] == 24 and score["batch_ms"] == 23033
    raw["runs"][12].pop("answer")
    raw["runs"][13]["completed_ns"] = 121_000_000_001
    raw["runs"].pop(0)
    score = bench.score(requests, raw, "S5")
    assert score["correct"] == 21 and score["batch_ms"] == 120000
    assert score["ui_p95_ms"] == score["background_max_ms"] == 120000
    assert score["errors"] == {"MISSING_RUN": 1, "BAD_OUTPUT": 1, "BATCH_TIMEOUT": 1}
    result = bench.compare({(1, "W1", "S1"): score})[0]
    assert result["ratio_count"] == 0 and len(result["pairs"]) == 6 and result["supported"] is None


def test_paired_rounds_bootstrap_and_ui_cost():
    batches = {}
    for block in range(1, 7):
        for arm, wait, p95 in (("S1", 10, 10), ("S2", 8, 13)):
            batches[block, "W3", arm] = {
                "background_max_ms": wait,
                "ui_p95_ms": p95,
                "correct": 24,
                "violations": [],
            }
    result = bench.compare(batches)[3]
    assert result["median"] == 0.8 and result["ci95"] == [0.8, 0.8] and result["supported"]
    assert result["ui_over_20_percent"]
    batches[2, "W3", "S2"]["correct"] = 23
    assert not bench.compare(batches)[3]["supported"]
    batches[1, "W3", "S1"]["background_max_ms"] = 0
    result = bench.compare(batches)[3]
    assert result["ratio_count"] == 5 and result["supported"] is None
    assert result["pairs"][0]["delta"] == 8 and "ratio" not in result["pairs"][0]


def test_evidence_resume_verify_tampering_and_denominators(tmp_path):
    client = FixtureClient()
    assert bench.verify(tmp_path)["planned_batches"] == 144
    original = bench.run(tmp_path, smoke=True, client=client)
    assert original["correct"] == 24 and original["formal_batches"] == 0
    with pytest.raises(FileExistsError):
        bench.run(tmp_path, smoke=True, client=client)
    assert bench.verify(tmp_path) == original
    assert (
        bench.run(tmp_path, smoke=True, client=client, resume=True) == original
        and client.calls == 1
    )
    with pytest.raises(ValueError):
        bench.run(tmp_path, resume=True, client=client)
    score_path = next((tmp_path / "E5" / "batches").glob("*/score.json"))
    record = json.loads(score_path.read_text())
    record["score"]["correct"] = 23
    score_path.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="mismatch"):
        bench.verify(tmp_path)
