"""Four-policy D01/D02 service smoke test and extraction of measured E1 step timings."""

import argparse
import json
import tempfile
from pathlib import Path
from uuid import uuid4

from scripts.cluster import Cluster, wait


def check(policy):
    with tempfile.TemporaryDirectory(prefix="mosaic-queue-") as tmp:
        c = Cluster(tmp, core_args=("--policy", policy, "--max-inflight", "1"))
        c.env.pop("MOSAIC_RUN_MODEL", None)
        try:
            for n in ("core", "b", "c"):
                c.start(n)
            wait(lambda: len(c.api("core", "discover")) == 4)
            runs = []
            for ws, goal, priority in [("sum-demo", "分片求和", 2)] * 3 + [
                ("shipping-demo", "修复免邮边界", 0)
            ]:
                r = c.api(
                    "b",
                    "runs",
                    {
                        "request_id": uuid4().hex,
                        "goal": goal,
                        "workspace_id": ws,
                        "priority": priority,
                    },
                    admin=True,
                    status=202,
                )
                runs.append("runs/" + r["run_id"])

            def progress():
                results = []
                for path in runs:
                    r = c.api("b", path)
                    if r["state"] == "waiting_approval":
                        c.api(
                            "b",
                            path + "/decision",
                            {"approve": True, "approval_id": r["approval"]["approval_id"]},
                            admin=True,
                        )
                    if r["state"] in {"failed", "timed_out", "canceled"}:
                        raise RuntimeError(r["error"])
                    if r["state"] == "succeeded":
                        assert len(r["artifacts"]) == 1 and r["artifacts"][0]["commits"] == 1
                        results.append(r)
                return results if len(results) == 4 else None

            outcomes = wait(progress, 35)
            return {"runs": outcomes, "snapshot": c.api("core", "scheduler/snapshot")}
        finally:
            c.close()


def normalize(root):
    attempts = []
    for path in sorted(root.glob("M0[1-8]/none/B2/1-001/dispatch.jsonl")):
        for line in path.read_text().splitlines():
            row = json.loads(line)
            attempts.append(
                dict(
                    case_id=path.parents[3].name,
                    arm="B2",
                    round=1,
                    attempt=1,
                    priority=row["send"]["priority"],
                    kind="background",
                    **row,
                )
            )
    if len({a["case_id"] for a in attempts}) != 8:
        raise ValueError("missing E1 trials")
    return attempts


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", type=Path, default=Path("results/v1"))
    opts = p.parse_args()
    (opts.root / "attempts.json").write_text(json.dumps(normalize(opts.root / "E1" / "1")))
    data = {policy: check(policy) for policy in ("fifo", "static", "static_aging", "mlfq")}
    (opts.root / "service-mix.json").write_text(json.dumps(data, ensure_ascii=False))
