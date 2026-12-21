"""Reconstruct outcomes, verify evidence and generate the public read-only workbench archive."""

import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path

from scripts import bench_dispatch, goals_matrix
from scripts.bench_goals import ROOT, digest, read
from scripts.faults import NAMES

SCENARIOS = {
    "cycle": "两次循环计划",
    "stale_heartbeat": "重复心跳与过期采样",
    "disconnect": "领取前断联",
    "cancel": "取消和重复回执",
    "branch_restart": "单支完成后重启",
    "tamper": "审批前候选变更",
    "lost_receipt": "提交后回执丢失",
    "conflict": "同名新建竞争",
}


def checksums(folder):
    return "".join(
        f"{digest(p)}  {p.relative_to(folder)}\n"
        for p in sorted(folder.rglob("*"))
        if p.is_file() and p != folder / "SHA256SUMS"
    )


def check(folder):
    if (folder / "SHA256SUMS").read_text() != checksums(folder):
        raise ValueError(f"File set or digest mismatch in {folder.name}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def recheck(x):
    """Re-evaluate the fault evidence independently of the saved pass flag."""
    if not x.get("passed"):
        return False
    name = x["scenario"]
    inj = x["injection"]
    rows = x["runs"]
    r = rows[0]
    events = x["events"]
    by_kind = lambda kind: [e["lease_id"] for e in events if e["type"] == kind]
    reserved = by_kind("reserved")
    released = by_kind("released")
    require(
        reserved and sorted(reserved) == sorted(released) and len(set(released)) == len(released),
        name + " lease balance",
    )
    require(not any(x["before"].values()) and not x["after"]["leases"], name + " isolation")
    for run in rows:
        require(
            [e["seq"] for e in run["events"]] == list(range(1, run["version"] + 1))
            and sum(e["kind"] == "run_closed" for e in run["events"]) == 1,
            name + " event sequence",
        )
    if name in {"conflict", "lost_receipt"}:
        (ledger,) = x["after"]["ledger"]
        require(
            ledger[3:] == ["COMMITTED", 1]
            and x["after"]["files"] == {ledger[0]: ledger[2]}
            and sum(run["state"] == "completed" for run in rows) == 1
            and any(
                run["run_id"] == ledger[1] and run["artifacts"][0]["sha256"] == ledger[2]
                for run in rows
            ),
            name + " exactly one matching commit",
        )
    else:
        require(not x["after"]["ledger"] and not x["after"]["files"], name + " unexpected write")
    if name == "cycle":
        return (
            r["error"]["code"] == "INVALID_PLAN"
            and r["usage"]["tool_calls"] == 0
            and r["usage"]["model_calls"] == 2
        )
    if name in {"stale_heartbeat", "disconnect"}:
        return (
            inj["rejected"] in reserved
            and inj["rejected"] not in by_kind("started")
            and r["answer"] == {"sum": 17}
        )
    if name == "cancel":
        return (
            inj["lid"] in released
            and inj["status"] == "DRAINING"
            and not inj["duplicate_accepted"]
            and r["state"] == "cancelled"
        )
    if name == "branch_restart":
        return (
            inj["completed"] == 1
            and r["state"] == "completed"
            and any(
                s["id"] == inj["step"] and s["attempt"] == 1 and s.get("reused") for s in r["steps"]
            )
        )
    if name == "tamper":
        return inj["before"] != inj["after"] and not r.get("approved") and r["state"] == "cancelled"
    if name == "lost_receipt":
        return inj["already_written"] == x["after"]["ledger"] and any(
            e["kind"] == "reconciled" for e in r["events"]
        )
    if name == "conflict":
        return len(rows) == 2 and any(
            (run.get("error") or {}).get("code") == "EFFECT_CONFLICT" for run in rows
        )
    return False


def verify_e7(root):
    folder = root / "E7"
    expected = {(i, n) for i in range(1, 4) for n in NAMES}
    rows = []
    if folder.is_dir():
        if (folder / "SHA256SUMS").exists():
            check(folder)
            require(
                read(folder / "manifest.json")["inputs"] == digest(root / "manifest.json"),
                "E7 preflight mismatch",
            )
        for i, n in sorted(expected):
            path = folder / f"{i}-{n}.json"
            if path.exists():
                x = read(path)
                require((x["round"], x["scenario"]) == (i, n), "Fault identity mismatch")
                require(recheck(x) == x["passed"], f"Fault verdict mismatch {i} {n}")
                rows.append(x)
    out = dict(planned=24, observed=len(rows), passed=sum(row["passed"] for row in rows))
    if (folder / "report/summary.json").is_file():
        require(read(folder / "report/summary.json") == out, "E7 summary mismatch")
    return out


def verify(root):
    if (root / "SHA256SUMS").exists():
        check(root)
    result = {"E7": verify_e7(root)}
    s = bench_dispatch.verify(root)
    result["E5"] = {
        "mode": s.get("mode"),
        "formal_batches": s["formal_batches"],
        "planned_formal": 144,
        "observed_targets": s["recorded_targets"],
        "correct": s.get("correct"),
        "violations": s.get("violations"),
    }
    for exp, planned in [("E4", 216), ("E6", 108)]:
        folder = root / exp
        if not folder.exists():
            result[exp] = {"recorded_targets": 0, "planned_targets": planned, "correct": None}
            continue
        check(folder)
        summary = goals_matrix.rebuild(folder)
        require(
            json.loads(json.dumps(summary)) == read(folder / "report/summary.json"),
            "summary mismatch " + exp,
        )
        result[exp] = {
            k: summary[k] for k in ("planned_targets", "recorded_targets", "correct", "violations")
        }
    samples = {}
    for name in ("school01", "azure01", "repair01"):
        if not (root / name / "runs.json").is_file():
            continue
        (r,) = read(root / name / "runs.json")
        require(r["state"] == "completed" and r["verified"], "Development delivery failed")
        require({"b", "c"} <= {s.get("node") for s in r["steps"]}, "Missing daemon evidence")
        if name == "repair01":
            checksum = digest(root / name / "solution.txt")
        else:
            expected = {
                "totals": {"count": 3, "unit": "分", "totals": {"苏": 175, "鲁": 65}},
                "refunds": ["r"],
                "top": [["pear", 3], ["lemon", 2]],
            }
            require(expected == r["download"], "Development data mismatch")
            checksum = hashlib.sha256(
                json.dumps(
                    expected, ensure_ascii=False, separators=(",", ":"), sort_keys=True
                ).encode()
            ).hexdigest()
        require(checksum == r["artifacts"][0]["sha256"], "Development hash mismatch")
        samples[name] = dict(planner=r["planner"], steps=len(r["steps"]), **r["usage"])
    if (root / "pairs" / "summary.json").is_file():
        from examples.compare_dev import reduce_pairs

        pairs = reduce_pairs(root / "pairs")
        require(pairs == read(root / "pairs" / "summary.json"), "Recomputed pair results disagree")
        result["development_pairs"] = pairs
    result["development"] = samples
    return result


def archive(root):
    records = []
    comparisons = []
    for path in sorted((root / "E7").glob("[123]-*.json")):
        x = read(path)
        runs = x.get("runs", [])
        timeline = []
        for r in runs:
            for e in r["events"]:
                timeline.append(
                    dict(
                        ms=round(1000 * (e["ts"] - r["created_at"]), 1),
                        label=e["kind"],
                        step=e["step_id"],
                        detail=dict(
                            seq=e["seq"],
                            run=r["run_id"][:8],
                            **{
                                k: v
                                for k, v in e["body"].items()
                                if k
                                in {
                                    "code",
                                    "sha256",
                                    "approved",
                                    "reason",
                                    "state",
                                    "digest",
                                    "epoch",
                                }
                            },
                        ),
                    )
                )
        records.append(
            dict(
                experiment="E7",
                group="本机多进程",
                load=x["scenario"],
                round=x["round"],
                id=SCENARIOS[x["scenario"]],
                passed=x["passed"],
                error=x.get("error"),
                cost_ms=x.get("elapsed_ms"),
                timeline=sorted(timeline, key=lambda t: t["ms"]),
                raw={k: x.get(k) for k in ("before", "injection", "after")},
            )
        )
    if (root / "E5/manifest.json").exists():
        mode = read(root / "E5/manifest.json")["mode"]
        for path in sorted((root / "E5/batches").glob("*/score.json")):
            data = read(path)
            b = data["batch"]
            s = data["score"]
            raw = json.loads(gzip.decompress((path.parent / "raw.json.gz").read_bytes()))
            start = min(r["received_ns"] for r in raw["runs"])
            timeline = []
            for run in raw["runs"]:
                for step in run["steps"]:
                    if step.get("started_ns") is None:
                        continue
                    timeline.append(
                        dict(
                            ms=(step["started_ns"] - start) / 1e6,
                            label=step["tool"],
                            step=f"{run['i']}/{step['id']}",
                            node=step["node"],
                            detail={
                                k: step.get(k)
                                for k in (
                                    "executor",
                                    "host",
                                    "decision_id",
                                    "state",
                                    "transfer_bytes",
                                    "reason",
                                )
                            },
                        )
                    )
            records.append(
                dict(
                    experiment="E5",
                    group=b["arm"] + (" · 开发验证" if mode != "formal" else ""),
                    load=b["workload"],
                    round=int(b["block"]) or 1,
                    id=path.parent.name,
                    passed=s["correct"] == 24 and not s["violations"],
                    cost_ms=s["batch_ms"],
                    timeline=sorted(timeline, key=lambda t: t["ms"]),
                    raw=s,
                )
            )
        for c in read(root / "E5/report/summary.json")["comparisons"]:
            comparisons.append(
                dict(
                    experiment="E5",
                    title=c["workload"] + " " + c["new"] + "/" + c["old"],
                    metric=c["metric"],
                    direction="越低越好",
                    n=c["ratio_count"],
                    delta=c.get("median"),
                    interval=c.get("ci95"),
                    cost=c.get("ui_ratio"),
                    ui_warning=c.get("ui_over_20_percent", False),
                )
            )
    for exp in ("E4", "E6"):
        path = root / exp / "verdicts.csv"
        if path.exists():
            with path.open() as f:
                for row in csv.DictReader(f):
                    records.append(
                        dict(
                            experiment=exp,
                            group=row["arm"],
                            round=int(row["block"]),
                            id=row["item"],
                            load=row["item"],
                            passed=row["passed"] == "True",
                            error=row["error"],
                            cost_ms=float(row["cost_ms"]),
                            raw=row,
                            timeline=[],
                        )
                    )
    if (root / "pairs" / "summary.json").is_file():
        metric_names = {
            "ui_p95_ms": "交互 P95",
            "batch_ms": "整批完工",
            "background_max_ms": "后台最长等待",
            "mean_ms": "平均周转",
        }
        for c in read(root / "pairs" / "summary.json")["pairs"]:
            old, new = c["old"], c["new"]
            ui = c["ui_p95_ms"]
            cost = (
                f"交互 P95 {ui[1] / 1000:.2f} → {ui[0] / 1000:.2f} s"
                if c["workload"] == "W3" and all(ui)
                else "各 24 项"
            )
            comparisons.append(
                dict(
                    experiment="E5",
                    title=f"{c['workload']} · {new}/{old}",
                    metric=metric_names[c["metric"]],
                    direction="越低越好",
                    n=1,
                    delta=f"{c['ratio']:.3f} ×" if c["ratio"] is not None else None,
                    interval=None,
                    cost=cost,
                    ui_warning=bool(c["workload"] == "W3" and all(ui) and ui[0] > ui[1] * 1.2),
                    old_ms=c["old_ms"],
                    new_ms=c["new_ms"],
                    correct=c["correct"],
                    protected=c["protected"],
                )
            )
    return dict(records=records, comparisons=comparisons)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("verify", "build"))
    p.add_argument("--root", type=Path, required=True)
    p.add_argument(
        "--archive",
        action="store_true",
        help="Write benchmark replay metadata under the report directory",
    )
    a = p.parse_args()
    if not a.root.is_dir():
        p.error("no such results directory")
    if a.command == "build" and (a.root / "SHA256SUMS").exists():
        p.error("Results already sealed, verify them or choose a new output root")
    result = verify(a.root)
    if a.command == "build":
        out = a.root / "report"
        out.mkdir(exist_ok=True)
        (out / "summary.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        for folder in result["development"]:
            (record,) = read(a.root / folder / "runs.json")
            (out / (folder + ".replay.json")).write_text(
                json.dumps(record, ensure_ascii=False) + "\n"
            )
        (a.root / "SHA256SUMS").write_text(checksums(a.root))
    if a.archive:
        blob = json.dumps(archive(a.root), ensure_ascii=False, separators=(",", ":"))
        report = a.root / "report"
        report.mkdir(exist_ok=True)
        (report / "m9-archive.json").write_text(blob)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
