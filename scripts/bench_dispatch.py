"""E5 traces and independent evidence reduction. Run only in a trial cluster."""

import argparse
import csv
import hashlib
import json
import math
import random
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs/M9-M11"
PROFILES = {
    "Q": (100, 64, 150),
    "I": (100, 96, 1200),
    "C": (1000, 256, 1000),
    "M": (200, 512, 1500),
    "A": (0, 0, 900),
    "J": (100, 64, 100),
}
COST_MS = 120_000


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _json(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return _sha(_json(value).encode())


def trace(workload: str, seed: int) -> list[dict]:
    """No scheduler hints beyond the public resource/placement contract."""
    requests = []
    for i in range(24):
        arrival = 0
        source = "background"
        if workload == "W1":
            codes = "I" if i < 12 else "Q"
            if i >= 12:
                arrival, source = 100 + (i - 12) * 60, "ui"
        elif workload == "W2":
            codes = "I" if i < 16 else "M" if i < 20 else "AQ"
        elif workload == "W3":
            codes = "CCCC" if i < 4 else "CCC" if i < 8 else "C"
            if i >= 8:
                arrival, source = 50 + (i - 8) * 200, "ui"
        elif workload == "W4":
            codes = "ICCIJ"
            arrival, source = 250 * i, "standard"
        else:
            raise ValueError("Unknown workload")
        steps = []
        for j, code in enumerate(codes):
            ident = code.lower() + str(j)
            needs = [] if j == 0 else [steps[-1]["id"]]
            if workload == "W4":
                if j == 1:
                    needs = []
                elif j == 4:
                    needs = ["i0", "i3"]
            nodes = ["b", "c"]
            if workload == "W3" and i < 4:
                nodes = ["b"]
            if code == "A":
                nodes = ["gateway"]
            cpu, mem, ms = PROFILES[code]
            key = f"{seed}|{workload}|{i}|{ident}".encode()
            units = 900 + int.from_bytes(hashlib.sha256(key).digest()[:8], "big") % 201
            steps.append(
                {
                    "id": ident,
                    "tool": "trial." + code,
                    "needs": needs,
                    "nodes": nodes,
                    "trace": i if workload == "W3" else i + j,
                    "profile": {
                        "cpu_m": cpu,
                        "mem_mib": mem,
                        "gpu_mib": 0,
                        "gateway_slots": int(code == "A"),
                        "input_bytes": 0,
                        "estimated_ms": ms,
                    },
                    "args": {"duration_us": ms * units, "id": ident, "needs": needs},
                }
            )
        requests.append({"i": i, "arrival_ms": arrival, "source": source, "steps": steps})
    return requests


def _expected(spec):
    # Derive reference values from the frozen fixture, not the worker package.
    assets = json.loads((SPEC / "cases.json").read_text())["assets"]
    values = [n for part in assets["N"] for n in part]
    outputs = {}
    for step in spec["steps"]:
        parents = {k: outputs[k]["sha256"] for k in step["needs"]}
        value = {
            "Q": sum(values),
            "I": _digest(assets["T"]),
            "A": {"text": "ok", "orders": _digest(assets["O"])},
            "C": [len(values), sum(values), sum(n**2 for n in values)],
            "M": 384 * 2**20,
            "J": _digest(parents),
        }[step["tool"].split(".")[1]]
        body = {"id": step["id"], "tool": step["tool"], "parents": parents, "result": value}
        outputs[step["id"]] = {"body": body, "sha256": _digest(body)}
    return outputs[spec["steps"][-1]["id"]]


def validate(spec, output) -> bool:
    try:
        return _json(output) == _json(_expected(spec))
    except (TypeError, ValueError, KeyError):
        return False


def _curve(spans):
    """Half-open local Daemon spans. Never combine timestamp origins."""
    edits = Counter()
    for start, end in spans:
        edits[start] += 1
        edits[end] -= 1
    count = 0
    series = []
    for t, delta in sorted(edits.items()):
        count += delta
        series.append([t, count])
    return series


def static_curve(specs):
    """Offline FIFO four-slot reference. Uses only frozen estimates, not observations."""
    pending = {
        (s["i"], j): (s["arrival_ms"], step) for s in specs for j, step in enumerate(s["steps"])
    }
    ready = []
    active = []
    finished = set()
    series = defaultdict(list)
    now = 0
    while pending or active or ready:
        running = []
        for end, i, step, node in active:
            if end <= now:
                finished.add((i, step["id"]))
            else:
                running.append((end, i, step, node))
        active = running
        for key, (arrival, step) in list(pending.items()):
            if arrival <= now and all((key[0], name) in finished for name in step["needs"]):
                ready.append((key[0], step))
                del pending[key]
        for i, step in ready.copy():
            node = step["nodes"][step["trace"] % len(step["nodes"])]
            used = [s["profile"] for _, _, s, n in active if n == node]
            p = step["profile"]
            if len(used) >= (2 if node == "gateway" else 4):
                continue
            if any(
                sum(a[k] for a in used) + p[k] > cap
                for k, cap in (("cpu_m", 2000), ("mem_mib", 2048))
            ):
                continue
            end = now + p["estimated_ms"]
            active.append((end, i, step, node))
            series[node].append((now, end))
            ready.remove((i, step))
        upcoming = [a for a, _ in pending.values() if a > now] + [end for end, *_ in active]
        if not upcoming:
            if pending or ready:
                raise ValueError("Trace has invalid dependencies or resources")
            break
        now = min(upcoming)
    return {node: _curve(spans) for node, spans in series.items()}


def _resources(samples):
    hosts = defaultdict(dict)
    overhead = []
    for snap in samples:
        if "overhead_ns" in snap:
            overhead.append(snap["overhead_ns"])
        for host in snap.get("hosts", []):
            sample = host.get("sample", {})
            if sample.get("free_cpu_m") is not None:
                hosts[host["host_id"]][host["snapshot_id"]] = sample
    return {
        key: {
            "samples": len(values),
            "mean_cpu_m": statistics.mean(s["cpu_m"] - s["free_cpu_m"] for s in values.values()),
            "peak_used_mem_mib": max(s["mem_mib"] - s["free_mem_mib"] for s in values.values()),
        }
        for key, values in hosts.items()
    }, statistics.mean(overhead) if overhead else None


def _check_leases(events, policy):
    active = {}
    issues = []
    for event in sorted(events, key=lambda e: e["at_ns"]):
        lid = event.get("lease_id")
        if event["type"] == "reserved":
            if lid in active:
                issues.append("DUPLICATE_RESERVE")
            active[lid] = event
            host = event["host_id"]
            family = [r["profile"] for r in active.values() if r["host_id"] == host]
            bound = 2 if host == "gateway" else 4 if policy in ("S0", "S1", "S2") else 8
            if len(family) > bound:
                issues.append("CONCURRENCY_LIMIT")
            for dim, cap in (("cpu_m", 2000), ("mem_mib", 2048), ("gateway_slots", 2)):
                if sum(p[dim] for p in family) > cap:
                    issues.append("OVER_" + dim.upper())
        elif event["type"] == "released":
            if active.pop(lid, None) is None:
                issues.append("UNMATCHED_RELEASE")
        elif event["type"] == "started" and lid not in active:
            issues.append("UNRESERVED_START")
    if active:
        issues.append("OUTSTANDING_LEASES")
    return issues


def score(specs, raw, policy):
    """Rebuild one 24-request batch from Core receipts and the frozen trace."""
    runs = {r.get("i", r.get("trial", {}).get("i")): r for r in raw["runs"]}
    events = sorted(raw["events"], key=lambda e: e["at_ns"])
    by_step = defaultdict(dict)
    for event in events:
        entry = by_step[(event["run_id"], event["step_id"])]
        entry.setdefault(event["type"], event["at_ns"])
        if event["type"] == "started":
            entry["started_lease"] = event["lease_id"]
        if event["type"] == "claimed":
            entry[event["lease_id"]] = event["at_ns"]
    first = min((r["received_ns"] for r in runs.values() if "received_ns" in r), default=0)
    latest = first
    verdicts = []
    background = []
    gateway_wait = []
    spans = defaultdict(list)
    stages = []
    problems = _check_leases(events, policy)
    if any(e.get("policy", policy) != policy for e in events + raw.get("samples", [])):
        problems.append("POLICY_MISMATCH")
    if any(r.get("trial", specs[i]) != specs[i] for i, r in runs.items() if i in range(24)):
        problems.append("TRACE_MISMATCH")
    if len(runs) != len(raw["runs"]) or set(runs) - set(range(24)):
        problems.append("UNEXPECTED_RUN")
    for spec in specs:
        i = spec["i"]
        r = runs.get(i, {})
        rid = r.get("run_id")
        origin = r.get("received_ns")
        end = r.get("completed_ns")
        if not r:
            error = "MISSING_RUN"
        elif r.get("state") != "completed":
            error = (r.get("error") or {}).get("code", r.get("state", "INCOMPLETE"))
        elif origin is None or end is None or not first <= origin <= end:
            error = "TIMING_MISSING"
        elif end - first > COST_MS * 1_000_000:
            error = "BATCH_TIMEOUT"
        elif not validate(spec, r.get("answer")):
            error = "BAD_OUTPUT"
        else:
            error = None
        steps = {s["id"]: s for s in r.get("steps", [])}
        for step in spec["steps"]:
            sid = step["id"]
            record = steps.get(sid, {})
            times = by_step[(rid, sid)]
            ready = times.get("ready")
            claim = times.get(times.get("started_lease"), times.get("claimed"))
            start = times.get("started")
            valid = all(v is not None for v in (ready, claim, start)) and ready <= claim <= start
            if error is None and not valid:
                error = "MISSING_START"
            wait = (start - ready) / 1e6 if valid else COST_MS
            if spec["source"] == "background":
                background.append(wait)
            if step["tool"] == "trial.A":
                gateway_wait.append(wait)
            else:
                a = record.get("daemon_start_ns", record.get("start_ns"))
                b = record.get("daemon_end_ns", record.get("end_ns"))
                if a is not None and b is not None and b >= a and record.get("host"):
                    spans[record["host"]].append((a, b))
                elif error is None:
                    problems.append("MISSING_DAEMON_SPAN")
            if record.get("node") and record["node"] not in step["nodes"]:
                problems.append("LOCATION_VIOLATION")
            stages.append(
                {
                    "i": i,
                    "step_id": sid,
                    "run_id": rid,
                    "node": record.get("node"),
                    "ready_to_claim_ms": (claim - ready) / 1e6 if valid else None,
                    "claim_to_start_ms": (start - claim) / 1e6 if valid else None,
                    "wait_ms": wait,
                }
            )
        if not error:
            latest = max(latest, end)
        verdicts.append(
            {
                "i": i,
                "source": spec["source"],
                "run_id": rid,
                "correct": error is None,
                "error": error,
                "arrival_ms": spec["arrival_ms"],
                "received_ns": origin,
                "completed_ns": end,
                "arrival_error_ms": (
                    origin - r.get("planned_ns", first + spec["arrival_ms"] * 1_000_000)
                )
                / 1e6
                if origin is not None
                else None,
                "cost_ms": (end - origin) / 1e6 if not error else COST_MS,
            }
        )
    good = [v["cost_ms"] for v in verdicts if v["correct"]]
    ui = [v["cost_ms"] for v in verdicts if v["source"] == "ui"]
    batch_ms = (latest - first) / 1e6 if len(good) == 24 else COST_MS
    curves = {h: _curve(pairs) for h, pairs in spans.items()}
    resource, overhead = _resources(raw.get("samples", []))
    protected = {(e["run_id"], e["step_id"]) for e in events if e.get("protected")}
    return {
        "correct": len(good),
        "total": 24,
        "batch_ms": batch_ms,
        "throughput": len(good) * 1000 / batch_ms if batch_ms else None,
        "mean_ms": statistics.mean(v["cost_ms"] for v in verdicts),
        "success_mean_ms": statistics.mean(good) if good else None,
        "ui_ms": ui,
        "ui_p95_ms": sorted(ui)[math.ceil(0.95 * len(ui)) - 1] if ui else None,
        "ui_median_ms": statistics.median(ui) if ui else None,
        "background_max_ms": max(background, default=None),
        "gateway_wait_ms": gateway_wait,
        "protected_count": len(protected),
        "violations": problems,
        "errors": dict(Counter(v["error"] for v in verdicts if v["error"])),
        "resources": resource,
        "mean_sampled_overhead_ns": overhead,
        "transfer_bytes": sum(r.get("usage", {}).get("transfer_bytes", 0) for r in runs.values()),
        "daemon_concurrency": curves,
        "max_concurrency": {h: max(n for _, n in curve) for h, curve in curves.items()},
        "verdicts": verdicts,
        "stages": stages,
    }


COMPARISONS = [
    ("W1", "S1", "S0", "ui_p95_ms", 0.80),
    ("W2", "S3", "S2", "batch_ms", 0.85),
    ("W3", "S4", "S3", "batch_ms", 0.90),
    ("W3", "S2", "S1", "background_max_ms", 0.85),
    ("W4", "S5", "S4", "mean_ms", 0.95),
]


def _bootstrap(values):
    rng = random.Random(11011)
    medians = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(10_000))
    return [medians[249], medians[9749]]


def compare(batches):
    """Never drop missing pairs, or silently treat a zero baseline as a ratio."""
    result = []
    for workload, new, old, metric, target in COMPARISONS:
        pairs = []
        for block in range(1, 7):
            a = batches.get((block, workload, new))
            b = batches.get((block, workload, old))
            pair = {
                "block": block,
                "new": a[metric] if a else None,
                "old": b[metric] if b else None,
            }
            if a and b and None not in (pair["new"], pair["old"]):
                pair["delta"] = a[metric] - b[metric]
                if b[metric]:
                    pair["ratio"] = a[metric] / b[metric]
                pair["correct"] = [a["correct"], b["correct"]]
                pair["violations"] = len(a["violations"]) + len(b["violations"])
                if workload == "W3" and b["ui_p95_ms"]:
                    pair["ui_ratio"] = a["ui_p95_ms"] / b["ui_p95_ms"]
            pairs.append(pair)
        ratios = [p["ratio"] for p in pairs if "ratio" in p]
        summary = {
            "workload": workload,
            "new": new,
            "old": old,
            "metric": metric,
            "target": target,
            "pairs": pairs,
            "ratio_count": len(ratios),
            "planned_pairs": 6,
            "supported": None,
        }
        if len(ratios) == 6:
            median = statistics.median(ratios)
            better = sum(r < 1 for r in ratios)
            summary.update(
                median=median,
                ratio_range=[min(ratios), max(ratios)],
                improved=better,
                ci95=_bootstrap(ratios),
                supported=median <= target
                and better >= 4
                and sum(p["correct"][0] for p in pairs) >= sum(p["correct"][1] for p in pairs)
                and not any(p["violations"] for p in pairs),
            )
            if all("ui_ratio" in p for p in pairs):
                ui_ratio = statistics.median(p["ui_ratio"] for p in pairs)
                summary.update(ui_ratio=ui_ratio, ui_over_20_percent=ui_ratio > 1.2)
        result.append(summary)
    return result


def _schedule(smoke, development=False):
    if development:
        return [
            {"workload": f"W{i}", "arm": "S5", "block": 0, "order": i, "seed": 10199}
            for i in range(1, 5)
        ]
    if smoke:
        return [{"workload": "W1", "arm": "S5", "block": 0, "order": 1, "seed": 10199}]
    with (SPEC / "matrix.csv").open(newline="") as f:
        rows = [
            {
                k: int(v) if k in {"block", "order", "seed"} else v
                for k, v in r.items()
                if k not in {"experiment", "item"}
            }
            for r in csv.DictReader(f)
            if r["experiment"] == "E5"
        ]
    expected = {
        (b, "W" + str(w), "S" + str(p)) for b in range(1, 7) for w in range(1, 5) for p in range(6)
    }
    if len(rows) != 144 or {(r["block"], r["workload"], r["arm"]) for r in rows} != expected:
        raise ValueError("Invalid E5 matrix coverage")
    return rows


def _slug(row):
    return f"{row['block']:02d}-{row['workload']}-{row['order']}-{row['arm']}"


def _write(path, data):
    with path.open("x") as f:
        f.write(_json(data) + "\n")


def _read(path):
    return json.loads(path.read_text())


def _inputs(specs):
    public = []
    private = []
    for s in specs:
        steps = [{k: v for k, v in step.items() if k != "args"} for step in s["steps"]]
        public.append(dict(s, steps=steps))
        private.append({"i": s["i"], "operations": [step["args"] for step in s["steps"]]})
    return {"scheduler": public, "executor": private, "offline_four_slots_ms": static_curve(specs)}


def _freeze(directory, remote, smoke, resume, development, imported, fixture=False):
    rows = _schedule(smoke, development)
    frozen = [
        "mosaic/placement.py",
        "mosaic/resources.py",
        "mosaic/load_tools.py",
        "mosaic/goals.py",
        "mosaic/daemon.py",
        "mosaic/core.py",
        "mosaic/router.py",
        "mosaic/assets.py",
        "scripts/lab.py",
        "scripts/bench_dispatch.py",
        "docs/M9-M11/cases.json",
        "docs/M9-M11/matrix.csv",
        "uv.lock",
    ]
    manifest = {
        "experiment": "E5",
        "mode": "development" if development else "smoke" if smoke else "formal",
        "source_hash_scope": "archive_time" if imported else "pre_run",
        "isolation": "external" if imported else "fixture" if fixture else "fresh_lab_per_batch",
        "planned_batches": len(rows),
        "planned_targets": 24 * len(rows),
        "remote": remote,
        "python": sys.version.split()[0],
        "schedule": rows,
        "traces": {},
        "sources": {p: _sha((ROOT / p).read_bytes()) for p in frozen},
    }
    if imported:
        manifest["original_sha256"] = {
            r["workload"]: _sha((Path(imported) / f"trial911-{r['workload']}.json").read_bytes())
            for r in rows
        }
    existing = directory.exists()
    if existing and not resume:
        raise FileExistsError(directory)
    if existing and _read(directory / "manifest.json")["mode"] != manifest["mode"]:
        raise ValueError("E5 mode mismatch")
    if not existing:
        for sub in ("inputs", "batches", "artifacts", "report"):
            (directory / sub).mkdir(parents=True)
    for row in rows:
        key = f"{row['workload']}-{row['seed']}"
        if key not in manifest["traces"]:
            specs = trace(row["workload"], row["seed"])
            files = _inputs(specs)
            manifest["traces"][key] = _digest(files)
            for kind, data in files.items():
                file = directory / "inputs" / f"{key}.{kind}.json"
                if not existing:
                    _write(file, data)
                elif _read(file) != data:
                    raise ValueError("Changed E5 trace")
    if existing:
        if _read(directory / "manifest.json") != manifest:
            raise ValueError("E5 freeze mismatch, use a new output root")
    else:
        _write(directory / "manifest.json", manifest)
    return manifest


def _summary(manifest, batches, missing, aborted):
    development = manifest["mode"] != "formal"
    short = {
        f"{b}-{w}-{a}": {
            k: v for k, v in result.items() if k not in ("verdicts", "stages", "daemon_concurrency")
        }
        for (b, w, a), result in batches.items()
    }
    return {
        "experiment": "E5",
        "mode": manifest["mode"],
        "planned_batches": manifest["planned_batches"],
        "planned_targets": manifest["planned_targets"],
        "recorded_batches": len(batches),
        "recorded_targets": len(batches) * 24,
        "formal_batches": 0 if development else len(batches),
        "correct": sum(v["correct"] for v in batches.values()),
        "missing": missing,
        "aborted": aborted,
        "violations": sum(len(v["violations"]) for v in batches.values()),
        "batches": short,
        "comparisons": [] if development else compare(batches),
    }


def _checksums(directory):
    lines = []
    for path in sorted(directory.rglob("*")):
        if path.is_file() and path.name != "SHA256SUMS":
            with path.open("rb") as f:
                digest = hashlib.file_digest(f, "sha256").hexdigest()
            lines.append(f"{digest}  {path.relative_to(directory).as_posix()}\n")
    return "".join(lines)


def verify(root: Path, *, check_index=True):
    """Read-only verification from compressed original receipts, including missing cells."""
    import gzip

    directory = Path(root) / "E5"
    if not directory.exists():
        return {
            "experiment": "E5",
            "planned_batches": 144,
            "planned_targets": 3456,
            "recorded_batches": 0,
            "recorded_targets": 0,
            "formal_batches": 0,
            "missing": [_slug(r) for r in _schedule(False)],
        }
    manifest = _read(directory / "manifest.json")
    if manifest["mode"] not in ("development", "smoke", "formal"):
        raise ValueError("Unknown E5 mode")
    rows = _schedule(manifest["mode"] == "smoke", manifest["mode"] == "development")
    if (
        rows != manifest["schedule"]
        or manifest["planned_batches"] != len(rows)
        or manifest["planned_targets"] != 24 * len(rows)
    ):
        raise ValueError("E5 schedule changed")
    for key, digest in manifest["traces"].items():
        files = {
            kind: _read(directory / "inputs" / f"{key}.{kind}.json")
            for kind in ("scheduler", "executor", "offline_four_slots_ms")
        }
        if _digest(files) != digest:
            raise ValueError("E5 trace checksum mismatch")
    batches = {}
    missing = []
    aborted = []
    for row in rows:
        slug = _slug(row)
        folder = directory / "batches" / slug
        if not (folder / "score.json").exists():
            missing.append(slug)
            if folder.exists():
                aborted.append(slug)
            continue
        specs = trace(row["workload"], row["seed"])
        key = f"{row['workload']}-{row['seed']}"
        if manifest["traces"].get(key) != _digest(_inputs(specs)):
            raise ValueError("E5 trace mismatch")
        data = (folder / "raw.json.gz").read_bytes()
        expected = _read(folder / "score.json")
        raw = gzip.decompress(data)
        if (
            "original_sha256" in manifest
            and _sha(raw) != manifest["original_sha256"][row["workload"]]
        ):
            raise ValueError(f"E5 uncompressed receipt mismatch for {slug}")
        actual = score(specs, json.loads(raw), row["arm"])
        if expected != {"raw_sha256": _sha(data), "batch": row, "score": actual}:
            raise ValueError(f"E5 receipt or score mismatch for {slug}")
        batches[(row["block"], row["workload"], row["arm"])] = actual
    summary = _summary(manifest, batches, missing, aborted)
    if check_index:
        if (directory / "SHA256SUMS").read_text() != _checksums(directory):
            raise ValueError("E5 checksum mismatch")
        if _read(directory / "report" / "summary.json") != summary:
            raise ValueError("E5 summary mismatch")
    return summary


def _index(directory, manifest, summary):
    import gzip

    with (
        (directory / "verdicts.csv").open("w", newline="") as table,
        (directory / "events.jsonl").open("w") as events,
        (directory / "decisions.jsonl").open("w") as decisions,
        (directory / "leases.jsonl").open("w") as leases,
    ):
        writer = None
        for row in manifest["schedule"]:
            slug = _slug(row)
            folder = directory / "batches" / slug
            if not (folder / "score.json").exists():
                continue
            result = _read(folder / "score.json")["score"]
            for v in result["verdicts"]:
                if writer is None:
                    writer = csv.DictWriter(table, fieldnames=["batch", *v])
                    writer.writeheader()
                writer.writerow(dict(v, batch=slug))
            raw = json.loads(gzip.decompress((folder / "raw.json.gz").read_bytes()))
            for r in raw["runs"]:
                for event in r.get("events", []):
                    events.write(_json(dict(event, batch=slug, run_id=r["run_id"])) + "\n")
            for event in raw["events"]:
                dest = (
                    leases
                    if event["type"] in ("claimed", "started", "released", "reconciled", "draining")
                    else decisions
                )
                item = _json(dict(event, batch=slug)) + "\n"
                dest.write(item)
                if event["type"] == "reserved":
                    leases.write(item)
    (directory / "report" / "summary.json").write_text(_json(summary) + "\n")
    lines = [
        "# E5 调度实验",
        "",
        f"模式为 {summary['mode']}，已记录 {summary['recorded_batches']}/{summary['planned_batches']} 批，正确交付 {summary['correct']}/{summary['recorded_targets']}。",
        "",
    ]
    if summary["mode"] != "formal":
        remote = manifest.get("remote")
        topology = f"本机与远端节点 {remote}" if remote else "本机逻辑节点"
        lines.extend(
            [
                f"开发验证仅运行 S5，种子 10199，使用{topology}。"
                "正式矩阵完成 0/144 批，各项性能收益均未验证。",
                "",
                "| 负载 | 正确数 | 整批耗时 ms | 平均周转 ms | 交互 P95 ms | 后台最长等待 ms | 保护次数 | 各主机并发峰值 |",
                "|---|---|---|---|---|---|---|---|",
            ]
        )
        for key, v in summary["batches"].items():

            def display(value):
                return "—" if value is None else f"{value:.2f}"

            peaks = "、".join(f"{k} {n}" for k, n in sorted(v["max_concurrency"].items())) or "—"
            lines.append(
                f"| {key.split('-')[1]} | {v['correct']}/24 | {v['batch_ms']:.2f} | {v['mean_ms']:.2f} | {display(v['ui_p95_ms'])} | {display(v['background_max_ms'])} | {v['protected_count']} | {peaks} |"
            )
        if manifest["source_hash_scope"] == "archive_time":
            lines.extend(
                [
                    "",
                    "本次采用开发批次结束后归档的原始回执。每份 raw.json.gz 解压后的 SHA-256 与原文件逐字节一致。清单中的源代码摘要记录归档时版本，不能据此确认运行时的全部源文件版本。",
                ]
            )
        lines.extend(
            [
                "",
                "在项目目录运行 `python -m scripts.bench_dispatch verify --out <实验根目录>` 可用原始回执重算。复测时请另建输出目录。",
            ]
        )
    else:
        lines.extend(
            [
                "| 负载 | 比较 | 指标 | 有效配对 | 比值中位数 | 95% 区间 | 改善轮数 | 门槛 | 交互 P95 代价 |",
                "|---|---|---|---|---|---|---|---|---|",
            ]
        )
        for c in summary["comparisons"]:
            state = {True: "支持", False: "未支持", None: "未验证"}[c["supported"]]
            ratio = f"{c['median']:.3f}" if "median" in c else "—"
            interval = "–".join(f"{n:.3f}" for n in c.get("ci95", [])) or "—"
            cost = f"{c['ui_ratio'] - 1:+.1%}" if "ui_ratio" in c else "—"
            if c.get("ui_over_20_percent"):
                cost = f'<span style="color:red">{cost}</span>'
            lines.append(
                f"| {c['workload']} | {c['new']}/{c['old']} | {c['metric']} | {c['ratio_count']}/6 | {ratio} | {interval} | {c.get('improved', '—')} | {state} | {cost} |"
            )
    lines.extend(
        [
            "",
            f"缺测 {len(summary['missing'])} 批，其中开始后中止 {len(summary['aborted'])} 批。记录到 {summary['violations']} 项预算或证据异常。",
            "",
            "结果仅覆盖受控双机负载。耗时单位为毫秒。CPU 和内存来自主机心跳样本，短时峰值可能落在两次采样之间。实测并发使用同一主机 Daemon 的本地起止时刻。离线四槽曲线仅用冻结画像估算。",
            "",
            "各批数值见 [summary.json](summary.json)，各目标结果见 [verdicts.csv](../verdicts.csv)。",
        ]
    )
    (directory / "report" / "README.md").write_text("\n".join(lines) + "\n")

    (directory / "SHA256SUMS").write_text(_checksums(directory))


def run(
    root: Path,
    *,
    remote=None,
    smoke=False,
    development=False,
    resume=False,
    client=None,
    limit=None,
    imported=None,
):
    import gzip

    from scripts.lab import Lab

    directory = Path(root) / "E5"
    if (development and smoke) or (imported and not development):
        raise ValueError("Import only complete development receipts using --development")
    if not (smoke or development):
        from scripts.bench_goals import require_formal

        if client is not None:
            raise ValueError("Fixture clients are restricted to development")
        require_formal(Path(root), remote)
    manifest = _freeze(directory, remote, smoke, resume, development, imported, client is not None)
    pending = [
        row for row in manifest["schedule"] if not (directory / "batches" / _slug(row)).exists()
    ]
    pending = pending if limit is None else pending[:limit]
    if not pending:
        result = verify(root, check_index=False)
        _index(directory, manifest, result)
        return result
    try:
        for row in pending:
            slug = _slug(row)
            folder = directory / "batches" / slug
            folder.mkdir()
            _write(folder / "started.json", row)
            try:
                if imported:
                    original = (Path(imported) / f"trial911-{row['workload']}.json").read_bytes()
                    raw = json.loads(original)
                else:
                    if client is not None:
                        raw = client.batch(row["workload"], row["seed"], row["arm"])
                    else:
                        with Lab(remote=remote, trial=True, policy=row["arm"]) as cluster:
                            raw = cluster.batch(row["workload"], row["seed"], row["arm"])
                    original = _json(raw).encode()
                payload = gzip.compress(original, compresslevel=4, mtime=0)
                (folder / "raw.json.gz").write_bytes(payload)
                specs = trace(row["workload"], row["seed"])
                result = score(specs, raw, row["arm"])
                _write(
                    directory / "artifacts" / f"{slug}.json",
                    [{"run_id": r["run_id"], "answer": r.get("answer")} for r in raw["runs"]],
                )
                _write(
                    folder / "score.json",
                    {"raw_sha256": _sha(payload), "batch": row, "score": result},
                )
                print(
                    slug,
                    result["correct"],
                    "of 24",
                    round(result["batch_ms"], 2),
                    "ms",
                    flush=True,
                )
                if result["violations"]:
                    raise RuntimeError(f"E5 stopped due to {result['violations'][0]}")
            except BaseException as exc:
                _write(folder / "aborted.json", {"error_type": type(exc).__name__})
                raise
    finally:
        summary = verify(root, check_index=False)
        _index(directory, manifest, summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "verify"))
    parser.add_argument("--experiment", choices=["E5"], default="E5")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--remote", help="SSH alias for node C")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--smoke", action="store_true")
    modes.add_argument("--development", action="store_true")
    parser.add_argument("--import-development", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    if args.command == "verify":
        result = verify(args.out)
    else:
        result = run(
            args.out,
            remote=args.remote,
            smoke=args.smoke,
            development=args.development,
            imported=args.import_development,
            resume=args.resume,
            limit=args.limit,
        )
    print(_json({k: v for k, v in result.items() if k != "batches"}))


if __name__ == "__main__":
    main()
