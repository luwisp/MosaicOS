"""E2 queue replay over fixed arrivals, virtual clock or pinned process workers."""

import argparse
import hashlib
import json
import math
import os
import platform
import selectors
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from mosaic.scheduler import DispatchQueue
from scripts.benchmark import check

POLICIES = ("fifo", "static", "static_aging", "mlfq")
CLASSES = ("interactive", "background")
TIMEOUT_MS = 120000


def trace(name):
    jobs = []

    def add(arrival, delay, kind, priority, sid=None):
        tid = f"{name}-{len(jobs):03}"
        jobs.append(
            {
                "task_id": tid,
                "session_id": sid or tid,
                "arrival_ms": arrival,
                "delay_ms": delay,
                "kind": kind,
                "priority": priority,
            }
        )

    if name == "W1":
        for i in range(100):
            kind = CLASSES[int(i % 5 != 0)]
            add(50 * i, [20, 300, 80, 150][i % 4], kind, 0 if i % 5 == 0 else 2, f"{kind}-{i % 3}")
    elif name == "W2":
        for i in range(20):
            for j, sid in enumerate("HIJK"):
                add(420 * i + 10 * j, 40 if j else 600, CLASSES[not j], 1, sid)
    elif name == "W3":
        for _ in range(4):
            add(0, 150, "filler", 0)
        for _ in range(8):
            add(1, 100, "background", 2)
        for i in range(200):
            add(2 + 25 * i, 120, "interactive", 0)
    else:
        raise ValueError(name)
    return jobs


# A separate OS process per slot, reusing the exact M5 delay_ms implementation.
WORKER = """
import sys,json
from mosaic.worker import _mock
print('ready',flush=True)
for line in sys.stdin:
    print(_mock(json.loads(line))['text'],flush=True)
"""


def replay(jobs, policy, slots, real=False):
    rows = {j["task_id"]: dict(j) for j in jobs}
    check(len(rows) == len(jobs) and len(rows) > 0, "duplicate or empty trace")
    check([j["arrival_ms"] for j in jobs] == sorted(j["arrival_ms"] for j in jobs), "arrival order")
    with ExitStack() as stack:
        procs = {}
        if real:
            sel = stack.enter_context(selectors.DefaultSelector())
            for slot in range(1, slots + 1):
                p = stack.enter_context(
                    subprocess.Popen(
                        [sys.executable, "-u", "-c", WORKER],
                        text=True,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                    )
                )
                stack.callback(p.terminate)
                check(p.stdout.readline().strip() == "ready", "worker failed to start")
                sel.register(p.stdout, selectors.EVENT_READ, data=slot)
                procs[slot] = p
        start = time.monotonic_ns()

        def stamp():
            return (time.monotonic_ns() - start) / 1e6 if real else now

        q = DispatchQueue(policy, max_inflight=slots, clock=lambda: now / 1000)
        running = {}
        now = 0
        i = 0
        order = []
        peak = 0
        while i < len(jobs) or running:
            target = jobs[i]["arrival_ms"] if i < len(jobs) else math.inf
            if real:
                ready = sel.select(max(0, min(TIMEOUT_MS, target) - stamp()) / 1000)
                done = [(key.data, key.fileobj.readline().strip()) for key, _ in ready]
                now = stamp()
            else:
                now = min(target, min((end for _, end in running.values()), default=math.inf))
                done = [(slot, tid) for slot, (tid, end) in running.items() if end == now]
            if now >= TIMEOUT_MS:
                break
            for slot, tid in sorted(done):
                check(tid == running.pop(slot)[0], "worker returned a different task")
                if real:
                    now = stamp()
                receipt = q.release(tid)
                rows[tid].update(ended_at=now, release_reason=receipt["release_reason"])
            while i < len(jobs) and jobs[i]["arrival_ms"] <= now:
                row = rows[jobs[i]["task_id"]]
                row.update(enqueued_at=now, arrival_error_ms=now - row["arrival_ms"])
                q.put_nowait({"op": "execute", "row": row})
                i += 1
            while True:
                if real:
                    now = stamp()
                item = q._take()
                if not item:
                    break
                r = item["row"]
                tid, slot = r["task_id"], r["slot"]
                r.update(dispatched_at=now, wait_ms=now - r["enqueued_at"])
                order.append(tid)
                check(slot not in running and 1 <= slot <= slots, "slot reuse")
                running[slot] = (tid, now + r["delay_ms"])
                peak = max(peak, len(running))
                if real:
                    procs[slot].stdin.write(
                        json.dumps({"text": tid, "delay_ms": r["delay_ms"]}) + "\n"
                    )
                    procs[slot].stdin.flush()
        for r in rows.values():
            if "ended_at" in r:
                r["turnaround_ms"] = r["ended_at"] - r["enqueued_at"]
            elif "dispatched_at" not in r and "enqueued_at" in r:
                r["wait_lower_bound_ms"] = TIMEOUT_MS - r["enqueued_at"]
        if policy == "fifo":
            check(order == list(rows)[: len(order)], "fifo inversion")
        check(len(order) == len(set(order)), "duplicate dispatch")
        data = list(rows.values())
        finished = [r for r in data if "ended_at" in r]
        duration = (
            max(r["ended_at"] for r in finished) if len(finished) == len(data) else TIMEOUT_MS
        ) - data[0]["enqueued_at"]
        waits = sorted(r["wait_ms"] for r in data if "wait_ms" in r and r["kind"] == CLASSES[0])
        bg = [r["wait_ms"] for r in data if "wait_ms" in r and r["kind"] == CLASSES[1]]
        metrics = {
            "total": len(data),
            "completed": len(finished),
            "undispatched": len(data) - len(order),
            "completion_rate": len(finished) / len(data),
            "peak": peak,
            "interactive_p95_ms": waits[math.ceil(0.95 * len(waits)) - 1] if waits else None,
            "background_max_ms": max(bg, default=None),
            "duration_ms": duration,
            "jobs_s": len(finished) * 1000 / duration if duration else None,
            "demoted": sum(1 for r in data if r.get("band", 0) > r["priority"]),
            "aged": sum(bool(r.get("age_boost")) for r in data),
            "max_arrival_error_ms": max(r.get("arrival_error_ms", 0) for r in data),
        }
        return {
            "policy": policy,
            "slots": slots,
            "mode": "process" if real else "virtual",
            "metrics": metrics,
            "rows": data,
        }


def save(path, data):
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("x") as f:
        json.dump(data, f, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
        f.write("\n")


def batch(out, w, s, policy, mode, k=0):
    jobs = json.loads((out / "traces" / f"{w}.json").read_text())
    result = replay(jobs, policy, s, real=mode != "virtual")
    result.update(workload=w, round=k, cpus=sorted(os.sched_getaffinity(0)))
    if mode != "warmup":
        save(out / mode / f"{w}-{s}-{policy}-{k}.json", result)
    m = result["metrics"]
    check(m["completion_rate"] == 1, "timeout")
    if w == "W2" and s == 1 and policy == "mlfq":
        check(m["demoted"] > 0, "no feedback")
    if w == "W3" and s == 1 and policy in ("static_aging", "mlfq"):
        check(m["aged"] > 0, "no aging")


def lane(out, w, s, k, cpu, policy=None):
    os.sched_setaffinity(0, {cpu})
    if not k:
        batch(out, w, s, policy, "warmup")
    else:
        for p in POLICIES[k - 1 :] + POLICIES[: k - 1]:
            batch(out, w, s, p, "process", k)


def summarize(out):
    samples = defaultdict(list)
    for p in sorted((out / "process").glob("*.json")):
        d = json.loads(p.read_text())
        samples[(d["workload"], d["slots"], d["policy"])].append(d["metrics"])
    results = []
    for (w, s, policy), runs in samples.items():
        check(len(runs) == 5, "incomplete policy group")
        row = {"workload": w, "slots": s, "policy": policy}
        for key in runs[0]:
            values = [r[key] for r in runs if r[key] is not None]
            row[key] = (
                {"median": statistics.median(values), "low": min(values), "high": max(values)}
                if values
                else None
            )
        refs = [
            r["interactive_p95_ms"]
            for r in samples[w, s, "fifo"]
            if r["interactive_p95_ms"] is not None
        ]
        ref = statistics.median(refs) if refs else None
        row["improvement_vs_fifo"] = 1 - row["interactive_p95_ms"]["median"] / ref if ref else None
        results.append(row)
    save(out / "summary.json", results)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def from_e1(events):
    """Use normalized attempt rows (seconds on one clock per case), preserving failures."""
    jobs, notes = [], []
    for index in range(8):
        case = f"M{index + 1:02}"
        first = [
            r
            for r in events
            if r["case_id"] == case
            and r["arm"] == "B2"
            and int(r["round"]) == 1
            and int(r["attempt"]) == 1
        ]
        eligible = [r for r in first if r.get("enqueued_at") is not None]
        if not eligible:
            notes.append([case, "missing first attempt or arrival"])
            continue
        offset = min(r["enqueued_at"] for r in eligible)
        for r in first:
            if any(r.get(k) is None for k in ("enqueued_at", "dispatched_at", "ended_at")):
                notes.append([case, r["task_id"], "missing arrival, dispatch or end"])
                continue
            if r.get("error"):
                notes.append([case, r["task_id"], str(r["error"])])
            jobs.append(
                {
                    "task_id": case + "-" + r["task_id"],
                    "session_id": case + "-" + r["session_id"],
                    "arrival_ms": 100 * index + round(1000 * (r["enqueued_at"] - offset)),
                    "delay_ms": round(1000 * (r["ended_at"] - r["dispatched_at"])),
                    "kind": r["kind"],
                    "priority": r["priority"],
                }
            )
    return sorted(jobs, key=lambda j: j["arrival_ms"]), notes


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("results/v1/E2"))
    parser.add_argument("--workloads", default="W1,W2,W3")
    parser.add_argument("--slots", default="1,4")
    parser.add_argument("--lock", type=Path)
    parser.add_argument("--e1-events", type=Path, help="JSON array of normalized E1 attempts")
    parser.add_argument("--virtual-only", action="store_true")
    parser.add_argument("--parallel", type=int, default=6)
    args = parser.parse_args()
    out = args.output
    workloads = args.workloads.split(",") if args.workloads else []
    check(args.parallel > 0, "parallel must be positive")
    slots = [int(x) for x in args.slots.split(",")]
    for w in workloads:
        save(out / "traces" / f"{w}.json", trace(w))
    if args.e1_events:
        jobs, notes = from_e1(json.loads(args.e1_events.read_text()))
        save(out / "traces" / "E1-notes.json", notes)
        check(jobs, "no E1 events with complete timings")
        save(out / "traces" / "E1.json", jobs)
        workloads.append("E1")
    paths = [
        Path(p)
        for p in (
            "mosaic/scheduler.py",
            "mosaic/worker.py",
            "scripts/benchmark.py",
            "eval/replay.py",
            "uv.lock",
        )
    ]
    cpus = sorted(os.sched_getaffinity(0))[: args.parallel]
    manifest = {
        "sources": {str(p): sha(p) for p in paths},
        "traces": {w: sha(out / "traces" / f"{w}.json") for w in workloads},
        "python": sys.version,
        "system": platform.platform(),
        "cpus": cpus,
        "slots": slots,
        "lock_sha256": sha(args.lock) if args.lock else None,
        "unit": "ms relative to first planned arrival",
        "threshold_ms": 500,
        "aging_ms": 2000,
        "timeout_ms": TIMEOUT_MS,
        "execution": "Direct DispatchQueue + mosaic.worker._mock over dedicated subprocess pipes. No session admission or network.",
        "ordering": "Per CPU lane, warm-ups discarded; round k rotates policies by k-1; independent lanes run in parallel.",
    }
    save(out / "e2.lock.json", manifest)
    configs = [(w, s) for w in workloads for s in slots]
    for w, s in configs:
        for p in POLICIES:
            batch(out, w, s, p, "virtual")
    if not args.virtual_only:

        def execute(tasks):
            groups = [tasks[i :: len(cpus)] for i in range(len(cpus))]

            def run(entry):
                cpu, group = entry
                for t in group:
                    subprocess.run(
                        [
                            sys.executable,
                            "-c",
                            "from pathlib import Path; from eval.replay import lane; import sys,json; lane(Path(sys.argv[1]), **json.loads(sys.argv[2]))",
                            str(out),
                            json.dumps(dict(t, cpu=cpu)),
                        ],
                        check=True,
                    )

            with ThreadPoolExecutor(len(cpus)) as pool:
                list(pool.map(run, zip(cpus, groups)))

        execute([{"w": w, "s": s, "k": 0, "policy": p} for w, s in configs for p in POLICIES])
        execute([{"w": w, "s": s, "k": k} for k in range(1, 6) for w, s in configs])
        summarize(out)
    with (out / "SHA256SUMS").open("x") as f:
        for p in sorted(out.rglob("*.json")):
            print(sha(p), str(p.relative_to(out)), sep="  ", file=f)


if __name__ == "__main__":
    main()
