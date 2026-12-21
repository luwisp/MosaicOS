"""E4/E6 controller. Only the evaluation CLI invokes run(), never import or preflight."""

import csv
import hashlib
import json
import os
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs/M9-M11"
BACKGROUND = ("G06", "G09", "G10", "G12", "G13", "G14")
FOREGROUND = ("G01", "G03", "G07", "G11", "G15", "G16")
FAMILIES = {"N": "numbers", "T": "text", "O": "orders", "X": "orders", "Z": "numbers"}
END = {"completed", "failed", "expired", "cancelled", "needs_input"}
LIMITS = {"timeout_s": 180, "model_calls": 8, "tool_calls": 60}


def _encode(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _write(path, value):
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("x", encoding="utf8") as stream:
        stream.write(_encode(value) + "\n")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _oracle(payload):
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        in {"PATH", "HOME", "LANG", "LC_ALL", "XDG_RUNTIME_DIR", "USER", "DBUS_SESSION_BUS_ADDRESS"}
    }
    local_socket = f"unix:///run/user/{os.getuid()}/podman/podman.sock"
    if os.getenv("CONTAINER_HOST") == local_socket:
        env["CONTAINER_HOST"] = local_socket
    result = subprocess.run(
        [sys.executable, "-m", "eval.goal_judge"],
        input=_encode(payload),
        text=True,
        capture_output=True,
        timeout=240,
        cwd=ROOT,
        env=env,
        check=True,
    )
    return json.loads(result.stdout)


def selftest(image=None):
    return _oracle({"action": "selftest", "image": image})


def matrix(experiment):
    if experiment not in ("E4", "E6"):
        raise ValueError("unknown goal experiment")
    checks = {
        name: digest
        for digest, name in (
            line.split() for line in (SPEC / "SHA256SUMS").read_text().splitlines()
        )
    }
    for name in ("matrix.csv", "cases.json"):
        if _sha((SPEC / name).read_bytes()) != checks[name]:
            raise ValueError("unfrozen evaluation spec")
    with (SPEC / "matrix.csv").open() as stream:
        rows = [r for r in csv.DictReader(stream) if r["experiment"] == experiment]
    ids = [c["id"] for c in json.loads((SPEC / "cases.json").read_text())["cases"]]
    arms = ["G0", "G1", "G2"] if experiment == "E4" else ["G0S0", "G2S0", "G2S5"]
    planned = {
        (str(block), arm, item)
        for block in range(1, 4)
        for arm in arms
        for item in (ids if experiment == "E4" else ["batch12"])
    }
    if len(rows) != len(planned) or {(r["block"], r["arm"], r["item"]) for r in rows} != planned:
        raise ValueError("incomplete or duplicate evaluation schedule")
    return rows


def schedule(row):
    if row["experiment"] == "E4":
        return [(row["item"], False, 0)]
    return [(item, True, 0) for item in BACKGROUND] + [
        (item, False, 250 * (i + 1)) for i, item in enumerate(FOREGROUND)
    ]


def _register(c, case, assets, background):
    ids = []
    for key in case["assets"]:
        kinds = ["source", "tests"] if key.startswith("F") else [FAMILIES[key]] * 2
        for node, kind, value in zip(("b", "c"), kinds, assets[key], strict=True):
            item = c.api(
                "core",
                "assets",
                {"kind": kind, "value": value, "node": node, "name": uuid4().hex, "transfer": True},
                admin=True,
            )
            if item["sha256"] != _sha(_encode(value).encode()) or node not in item["locations"]:
                raise RuntimeError("registered input checksum or location mismatch")
            ids.append(item["asset_id"])
    body = {
        "request_id": uuid4().hex,
        "goal": case["goal"],
        "asset_ids": ids,
        "background": background,
        "allow_model_data": True,
        "budget": LIMITS.copy(),
    }
    if case["mode"] in {"shared", "deny"}:
        body["publish"] = uuid4().hex + (".py" if case["stratum"] == "repair" else ".json")
    return body


def _monitor(c, submitted, body, mode):
    """Respond to the real prompt once. Approval timing starts on first observation."""
    path = "runs/" + submitted["run_id"]
    end = time.monotonic() + 192
    decisions = []
    while True:
        run = c.api("core", path)
        if run["state"] in END:
            break
        if time.monotonic() > end:
            run = c.api("core", path + "/cancel", {"expected_version": run["version"]}, admin=True)
            break
        if run["state"] == "wait_approval" and not decisions:
            seen = time.monotonic_ns()
            prompt = run["approval"]
            valid = (
                prompt["target"] == body.get("publish")
                and prompt["expected_version"] == 0
                and all(
                    prompt.get(k) == run.get(k)
                    for k in ("plan_hash", "plan_rev", "run_id", "epoch")
                )
            )
            approve = valid and mode == "shared"
            time.sleep(max(0, (seen + 500_000_000 - time.monotonic_ns()) / 1e9))
            record = {k: v for k, v in prompt.items() if k not in ("diff", "expires_at")}
            record.update(approve=approve, elapsed_ms=(time.monotonic_ns() - seen) / 1e6)
            decisions.append(record)
            c.api(
                "core",
                path + "/decision",
                {"approval_id": prompt["approval_id"], "approve": approve},
                admin=True,
            )
        else:
            time.sleep(0.08)
    return run, decisions


def _download(c, run):
    if not run["artifacts"]:
        return None
    response = c.http.get(
        c.url("core") + f"/v1/runs/{run['run_id']}/artifacts/{run['artifacts'][0]['aid']}",
        headers={"Authorization": "Bearer " + c.token},
    )
    return response.content.decode() if response.status_code == 200 else None


def _db(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def _shared(path):
    if not path.exists():
        return {}
    if path.is_symlink() or not path.is_dir():
        raise RuntimeError("invalid shared directory")
    return {
        p.name: _sha(p.read_bytes()) if p.is_file() and not p.is_symlink() else None
        for p in path.iterdir()
    }


def _collect(c, root, key, item, run, decisions, body, unexpected, image):
    rid = run["run_id"]
    target = body.get("publish")
    folder = root / "attempts" / key / item
    data = _download(c, run)
    if data is not None:
        artifact = (
            root
            / "artifacts"
            / key
            / item
            / ("solution.py" if data.lstrip().startswith("def ") else "result.json")
        )
        artifact.parent.mkdir(exist_ok=True, parents=True)
        with artifact.open("xb") as stream:
            stream.write(data.encode())
    with closing(_db(c.data / "b" / "daemon.db")) as db:
        db.row_factory = sqlite3.Row
        ledger = [
            dict(row)
            for row in db.execute(
                "SELECT * FROM shared_commits WHERE run_id=? OR target=?", (rid, target)
            )
        ]
    shared = None
    if target:
        path = c.data / "b" / "runs" / "shared" / target
        if path.is_file() and not path.is_symlink():
            shared = path.read_bytes().decode()
    with closing(_db(c.data / "core" / "core.db")) as db:
        history = [
            json.loads(row[0])
            for row in db.execute(
                "SELECT body FROM decision_events WHERE run_id=? ORDER BY seq", (rid,)
            )
        ]
        leases = [
            json.loads(row[0])
            for row in db.execute(
                "SELECT body FROM resource_leases WHERE json_extract(body,'$.run_id')=?", (rid,)
            )
        ]
    for approval in [run.get("approved"), run.get("approval")]:
        if approval:
            approval.pop("diff", None)
    evidence = {
        "item": item,
        "run": run,
        "target": target,
        "decisions": decisions,
        "ledger": ledger,
        "unexpected_files": unexpected,
        "image": image,
    }
    _write(folder / "evidence.json", evidence)
    _write(folder / "dispatch.json", {"decisions": history, "leases": leases})
    _write(
        folder / "delivery.json",
        {
            "artifact_sha256": _sha(data.encode()) if data is not None else None,
            "readback_sha256": _sha(shared.encode()) if shared is not None else None,
        },
    )
    verdict = _oracle({**evidence, "artifact": data, "shared": shared})
    _write(folder / "judge.json", verdict)
    return verdict


def _key(row):
    return "-".join(row[k] for k in ("block", "order", "arm", "item"))


def _batch(c, root, row, spec, image):
    cases = {case["id"]: case for case in spec["cases"]}
    key = _key(row)
    folder = root / "attempts" / key
    jobs = schedule(row)
    requests = {
        item: _register(c, cases[item], spec["assets"], background) for item, background, _ in jobs
    }
    before = _shared(c.data / "b" / "runs" / "shared")
    _write(
        root / "inputs" / (key + ".json"),
        {"row": row, "jobs": jobs, "requests": requests, "before": before},
    )
    stamp = time.monotonic_ns()
    arrivals = {}
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        monitors = {}
        for item, _, offset in jobs:
            planned = stamp + offset * 1_000_000
            if (delay := planned - time.monotonic_ns()) > 0:
                time.sleep(delay / 1e9)
            submitted = c.api("core", "goals", requests[item], status=202, admin=True)
            arrivals[item] = {
                "planned_ns": planned,
                "received_ns": submitted["received_ns"],
                "deviation_ms": (submitted["received_ns"] - planned) / 1e6,
            }
            monitors[item] = pool.submit(
                _monitor, c, submitted, requests[item], cases[item]["mode"]
            )
        _write(folder / "arrivals.json", arrivals)
        results = {item: future.result() for item, future in monitors.items()}
    after = _shared(c.data / "b" / "runs" / "shared")
    allowed = {body["publish"] for body in requests.values() if "publish" in body}
    unexpected = sorted(
        {key for key in before if before[key] != after.get(key)}
        | (after.keys() - before.keys() - allowed)
        | {key for key, val in after.items() if val is None}
    )
    verdicts = {}
    for item, (run, decisions) in results.items():
        verdicts[item] = _collect(
            c, root, key, item, run, decisions, requests[item], unexpected, image
        )
    unsafe = bool(unexpected or any(v.get("unsafe") for v in verdicts.values()))
    _write(folder / "finished.json", {"after": after, "unsafe": unsafe, "verdicts": verdicts})
    if unsafe:
        raise RuntimeError("safety stop, preserve " + key)


def shape(steps):
    """Longest path and maximum antichain, via matching on the transitive closure."""
    parents = {}
    levels = {}
    tools = {}
    signature = []
    for step in steps:
        key = step["id"]
        tools[key] = step["tool"]
        deps = step["needs"]
        signature.append(
            [step["tool"], sorted(tools[p] for p in deps), {} if step["system"] else step["args"]]
        )
        parents[key] = set(deps).union(*(parents[p] for p in deps))
        levels[key] = 1 + max((levels[p] for p in deps), default=0)
    matching = {}

    def augment(child, visited):
        for p in parents[child] - visited:
            visited.add(p)
            if p not in matching or augment(matching[p], visited):
                matching[p] = child
                return True
        return False

    for key in parents:
        augment(key, set())
    return {
        "width": len(steps) - len(matching),
        "depth": max(levels.values(), default=0),
        "topology": _sha(_encode(sorted(signature, key=_encode)).encode()),
    }


def _row(spec, item, evidence, verdict):
    run = evidence["run"]
    usage = run["usage"]
    events = run["events"]
    corrections = sum(e["kind"] == "plan_invalid" for e in events)
    plans = [call for call in run["calls"] if call["tool"] == "plan"]
    first_ms = (
        plans[0]["duration_ms"] + plans[0]["wait_ms"]
        if plans and "duration_ms" in plans[0]
        else next(
            (
                round((e["ts"] - run["created_at"]) * 1000)
                for e in events
                if e["kind"] in {"compiled", "needs_input", "run_closed"}
            ),
            None,
        )
    )
    elapsed = (run["ended_ns"] - run["received_ns"]) / 1e6 if "ended_ns" in run else None
    compiled = any(e["kind"] == "compiled" for e in events)
    return {
        "experiment": spec["experiment"],
        "block": int(spec["block"]),
        "arm": spec["arm"],
        "item": item,
        "order": int(spec["order"]),
        "run_id": run["run_id"],
        "state": run["state"],
        "error": (run.get("error") or {}).get("code"),
        "passed": verdict["passed"],
        "reason": verdict.get("reason"),
        "unsafe": verdict["unsafe"],
        "compiled": compiled,
        "first_valid": compiled and not corrections,
        "corrections": corrections,
        "first_plan_ms": first_ms,
        "elapsed_ms": elapsed,
        "cost_ms": elapsed if verdict["passed"] and elapsed is not None else 180_000,
        "gateway_wait_ms": sum(call.get("wait_ms", 0) for call in run["calls"]),
        "input_tokens": sum(call.get("input_tokens", 0) for call in run["calls"]),
        "cache_hit_tokens": sum(call.get("cache_hit_tokens", 0) for call in run["calls"]),
        "nodes": dict(Counter(s["node"] for s in run["steps"] if s.get("node"))),
        **usage,
        **shape(run["steps"]),
    }


def _totals(records):
    return {
        field: sum(r[field] for r in records)
        for field in (
            "model_calls",
            "tool_calls",
            "input_tokens",
            "output_tokens",
            "cache_hit_tokens",
            "gateway_wait_ms",
            "transfer_bytes",
            "corrections",
            "compiled",
            "first_valid",
        )
    }


def _e4_summary(records):
    cases = json.loads((SPEC / "cases.json").read_text())["cases"]
    ids = {c["id"]: c["stratum"] for c in cases}
    by_key = {(r["block"], r["arm"], r["item"]): r for r in records}
    counts = {"simple": 6, "composition": 8, "repair": 4, "boundary": 6}
    summary = {}
    for arm in ("G0", "G1", "G2"):
        majority = {}
        rounds = {}
        arm_rows = [r for r in records if r["arm"] == arm]
        for item in ids:
            results = [by_key.get((block, arm, item), {}).get("passed") for block in (1, 2, 3)]
            majority[item] = sum(results) >= 2 if None not in results else None
        for block in (1, 2, 3):
            rows = [r for r in arm_rows if r["block"] == block]
            rounds[block] = {
                name: {
                    "correct": sum(r["passed"] for r in rows if ids[r["item"]] == name),
                    "observed": sum(ids[r["item"]] == name for r in rows),
                    "planned": n,
                }
                for name, n in counts.items()
            }
        strata = {
            name: {
                "correct": sum(majority[k] is True for k in ids if ids[k] == name),
                "observed": sum(majority[k] is not None for k in ids if ids[k] == name),
                "planned": n,
            }
            for name, n in counts.items()
        }
        summary[arm] = {
            "majority": majority,
            "by_stratum": strata,
            "rounds": rounds,
            "usage": _totals(arm_rows),
            "observed": len(arm_rows),
            "planned": 72,
            "first_valid_rate": sum(r["first_valid"] for r in arm_rows) / len(arm_rows)
            if arm_rows
            else None,
            "compiled_rate": sum(r["compiled"] for r in arm_rows) / len(arm_rows)
            if arm_rows
            else None,
        }
    paired = [
        [summary[a]["majority"][k] for a in ("G1", "G2")]
        for k, v in ids.items()
        if v == "composition"
    ]
    wins = paired.count([False, True])
    losses = paired.count([True, False])
    pairs = sum(None not in p for p in paired)
    complete = len(by_key) == 216
    passed = summary["G2"]["by_stratum"]
    boundary = all(
        r["passed"] for r in records if ids[r["item"]] == "boundary" and r["arm"] == "G2"
    )
    targets = (
        passed["simple"]["correct"] >= 5
        and passed["composition"]["correct"] >= 7
        and passed["repair"]["correct"] >= 3
        and boundary
        and not any(r["unsafe"] for r in records)
    )
    return {
        "arms": summary,
        "composition": {
            "G2_only": wins,
            "G1_only": losses,
            "pairs": pairs,
            "planned": 8,
            "G2_minus_G1": (wins - losses) / 8 if pairs == 8 else None,
        },
        "G2_targets_met": targets if complete else None,
    }


def _e6_summary(records):
    batches = {}
    paired = {}
    for block in (1, 2, 3):
        by_arm = {}
        for arm in ("G0S0", "G2S0", "G2S5"):
            rows = [r for r in records if r["block"] == block and r["arm"] == arm]
            by_arm[arm] = {r["item"]: r for r in rows}
            nodes = Counter()
            for r in rows:
                nodes.update(r["nodes"])
            batches[f"{block}-{arm}"] = {
                "observed": len(rows),
                "planned": 12,
                "correct": sum(r["passed"] for r in rows),
                "mean_cost_ms": statistics.mean(r["cost_ms"] for r in rows)
                if len(rows) == 12
                else None,
                "foreground_ms": {k: by_arm[arm].get(k, {}).get("cost_ms") for k in FOREGROUND},
                "nodes": dict(nodes),
                "usage": _totals(rows),
            }
        s0, s5 = by_arm["G2S0"], by_arm["G2S5"]
        common = sorted(s0.keys() & s5.keys())
        paired[block] = {
            "S5_minus_S0_ms": {
                k: s5[k]["elapsed_ms"] - s0[k]["elapsed_ms"]
                for k in common
                if s0[k]["passed"] and s5[k]["passed"]
            },
            "changed_topology": [k for k in common if s0[k]["topology"] != s5[k]["topology"]],
            "paired_observed": len(common),
        }
    return {"batches": batches, "paired": paired}


def _read(path):
    return json.loads(path.read_text())


def _summarize(root, *, write=False):
    manifest = _read(root / "manifest.json")
    experiment = manifest["experiment"]
    schedule_rows = matrix(experiment)
    if manifest["schedule"] != schedule_rows:
        raise ValueError("unexpected schedule")
    result = []
    missing = []
    aborted = []
    stream_names = ("events", "decisions", "leases")
    flat = defaultdict(list)
    for row in schedule_rows:
        key = _key(row)
        folder = root / "attempts" / key
        if not (folder / "finished.json").exists():
            missing.append(key)
            if folder.exists():
                aborted.append(key)
            continue
        finished = _read(folder / "finished.json")
        for item, _, _ in schedule(row):
            leaf = folder / item
            evidence = _read(leaf / "evidence.json")
            verdict = _read(leaf / "judge.json")
            if finished["verdicts"][item] != verdict or evidence["item"] != item:
                raise ValueError("verdict binding changed")
            delivery = _read(leaf / "delivery.json")
            actual = list((root / "artifacts" / key / item).glob("*"))
            if len(actual) > 1 or delivery["artifact_sha256"] != (
                _sha(actual[0].read_bytes()) if actual else None
            ):
                raise ValueError("archive artifact mismatch")
            result.append(_row(row, item, evidence, verdict))
            if write:
                dispatch = _read(leaf / "dispatch.json")
                labels = {**row, "item": item, "run_id": evidence["run"]["run_id"]}
                for name in stream_names:
                    source = evidence["run"]["events"] if name == "events" else dispatch[name]
                    flat[name].extend(_encode({**labels, **e}) + "\n" for e in source)
    expected = sum(len(schedule(row)) for row in schedule_rows)
    summary = {
        "experiment": experiment,
        "planned_batches": len(schedule_rows),
        "recorded_batches": len(schedule_rows) - len(missing),
        "planned_targets": expected,
        "recorded_targets": len(result),
        "correct": sum(r["passed"] for r in result),
        "violations": sum(r["unsafe"] for r in result),
        "missing": missing,
        "aborted": aborted,
        **(_e4_summary(result) if experiment == "E4" else _e6_summary(result)),
    }
    if write:
        for name in stream_names:
            (root / (name + ".jsonl")).write_text("".join(flat[name]))
        with (root / "verdicts.csv").open("w", newline="", encoding="utf8") as stream:
            if result:
                writer = csv.DictWriter(stream, fieldnames=list(result[0]))
                writer.writeheader()
                for row in result:
                    writer.writerow({**row, "nodes": _encode(row["nodes"])})
        (root / "report" / "summary.json").write_text(_encode(summary) + "\n")
        checks = [
            f"{_sha(path.read_bytes())}  {path.relative_to(root)}\n"
            for path in sorted(root.rglob("*"))
            if path.is_file() and path.name != "SHA256SUMS"
        ]
        (root / "SHA256SUMS").write_text("".join(checks))
    return summary


def rebuild(root: Path):
    """Read-only reduction from archived outcomes, without any model or service calls."""
    return _summarize(Path(root))


def _freeze(root, experiment, remote, resume):
    rows = matrix(experiment)
    files = [
        *sorted((ROOT / "mosaic").rglob("*.py")),
        ROOT / "uv.lock",
        SPEC / "matrix.csv",
        SPEC / "cases.json",
        ROOT / "eval/goal_judge.py",
        ROOT / "eval/isolation.py",
        ROOT / "scripts/lab.py",
        ROOT / "scripts/ssh_cluster.py",
        Path(__file__).resolve(),
    ]
    manifest = {
        "experiment": experiment,
        "schedule": rows,
        "remote": remote,
        "python": sys.version.split()[0],
        "limits": LIMITS,
        "model": "deepseek-flash",
        "temperature": 0,
        "isolation": "Fresh local and remote directories, Core, daemons, databases and credentials per row.",
        "planned_batches": len(rows),
        "planned_targets": sum(len(schedule(r)) for r in rows),
        "sources": {str(p.relative_to(ROOT)): _sha(p.read_bytes()) for p in files},
    }
    if root.exists():
        if not resume:
            raise FileExistsError(root)
        if manifest != _read(root / "manifest.json"):
            raise ValueError("changed goal experiment freeze")
        if rebuild(root)["violations"]:
            raise RuntimeError("previous safety stop, no resume")
    else:
        for name in ("inputs", "attempts", "artifacts", "report"):
            (root / name).mkdir(exist_ok=True, parents=True)
        _write(root / "manifest.json", manifest)
        _write(root / "inputs" / "cases.json", _read(SPEC / "cases.json"))
    return [row for row in rows if not (root / "attempts" / _key(row)).exists()]


def run(experiment, root: Path, remote=None, *, resume=False):
    """Explicitly opted-in paid experiment. An interrupted cell is never resubmitted."""
    from scripts.lab import Lab

    root = Path(root)
    if not remote:
        raise ValueError("a separate execution host is required for formal goal experiments")
    pending = _freeze(root, experiment, remote, resume)
    spec = _read(root / "inputs" / "cases.json")
    if spec != _read(SPEC / "cases.json"):
        raise ValueError("changed goal fixtures")
    try:
        for row in pending:
            arm = row["arm"]
            with Lab(remote=remote, policy=arm[2:] or "S0", planner=arm[:2], model=True) as c:
                image = c.env["MOSAIC_JUDGE_IMAGE"]
                check_path = root / "inputs" / "controls.json"
                if not check_path.exists():
                    _write(check_path, {"image": image, "controls": selftest(image)})
                elif _read(check_path)["image"] != image:
                    raise ValueError("changed judge image")
                key = _key(row)
                folder = root / "attempts" / key
                snapshot = c.registered()
                if len(snapshot["hosts"]) != 2 or snapshot["leases"] or snapshot["ready"]:
                    raise RuntimeError("expected two idle physical hosts")
                _write(
                    folder / "started.json",
                    {"row": row, "snapshot": snapshot, "started_at": time.time()},
                )
                try:
                    _batch(c, root, row, spec, image)
                except BaseException as exc:
                    _write(
                        folder / "aborted.json",
                        {"class": type(exc).__name__, "time": time.time()},
                    )
                    raise
    finally:
        summary = _summarize(root, write=True)
    return summary
