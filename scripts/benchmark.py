"""MosaicOS M5. Temporary, private clusters only. Run from the checkout.

uv run --locked python -m scripts.benchmark --bench 3 --parallel 3
uv run --locked python -m scripts.benchmark --bench 1 --ssh azure
"""

import argparse
import hashlib
import json
import os
import platform
import random
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

import httpx

if __package__ in {"", None}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mosaic.store import Store
from scripts.cluster import ROOT, Cluster
from scripts.ssh_cluster import SSHCluster


def source_hashes(harness=False):
    files = sorted((ROOT / "mosaic").rglob("*.py")) + [
        ROOT / p
        for p in ("scripts/benchmark.py", "scripts/cluster.py", "scripts/ssh_cluster.py", "uv.lock")
    ]
    if harness:
        files.append(ROOT / "scripts/bench_harness.py")
    return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in files}


def percentile(values, p):
    ordered = sorted(values)
    x = (len(ordered) - 1) * p
    i = int(x)
    return ordered[i] + (ordered[min(i + 1, len(ordered) - 1)] - ordered[i]) * (x - i)


def stats(xs):
    return {
        "n": len(xs),
        "mean": statistics.mean(xs),
        "max": max(xs),
        **{f"p{n}": percentile(xs, n / 100) for n in (50, 95, 99)},
    }


def wait_for(fn, timeout=30, period=0.025):
    start = time.monotonic()
    while time.monotonic() < start + timeout:
        try:
            value = fn()
            if value:
                return value
        except httpx.TransportError:
            pass
        time.sleep(period)
    raise TimeoutError(f"condition {fn} took more than {timeout}s")


def check(value, msg):
    if not value:
        raise RuntimeError(str(msg))


class BenchCluster(Cluster):
    def __init__(self, data, nodes, heartbeat=3, rate=4096, core_args=()):
        super().__init__(data, heartbeat=heartbeat, core_args=("--rate", str(rate), *core_args))
        self.nodes = nodes
        self.rate = rate

    def start(self, key):
        if key == "core":
            return super().start(key)
        args = [
            sys.executable,
            "-m",
            "mosaic",
            "daemon",
            "--node",
            key,
            "--port",
            str(self.ports[key]),
            "--core",
            self.url("core"),
            "--data",
            str(self.data / key),
            "--rate",
            str(self.rate),
            "--heartbeat",
            str(self.interval),
        ]
        for name in self.nodes[key]:
            args.extend(["--agent", name])
        self.procs[key] = subprocess.Popen(
            args, cwd=ROOT, env=self.env, stdout=self.log, stderr=subprocess.STDOUT
        )


def ready(c, nodes, count):
    def probe():
        for key, p in c.procs.items():
            check(p.poll() is None, f"{key} exited with {p.returncode}")
        return len(c.api("core", "discover")) == count and all(
            c.api(n, "status")["state"] == "CONNECTED" for n in nodes
        )

    wait_for(probe, timeout=140 if isinstance(c, SSHCluster) else 40)


@contextmanager
def cluster(nodes, *, ssh=None, **kw):
    with tempfile.TemporaryDirectory(prefix="mosaic-bench-") as tmp:
        if ssh:
            c = SSHCluster(tmp, {"c": ssh})
            c.core_args = ("--rate", "4096")
        else:
            c = BenchCluster(tmp, nodes, **kw)
        try:
            c.start("core")
            for node in nodes:
                c.start(node)
            ready(c, list(nodes), sum(map(len, nodes.values())))
            yield c
        except Exception:
            print((Path(tmp) / "services.log").read_text()[-1600:], file=sys.stderr)
            raise
        finally:
            c.close()


def sqlite_rows(path, sql):
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return db.execute(sql).fetchall()


def partition_trial(c, depth, delay):
    time.sleep(delay)
    start = time.monotonic()
    c.crash_core()
    wait_for(lambda: c.api("b", "status")["state"] == "DEGRADED_LOCAL", c.interval * 3 + 8)
    detected = time.monotonic() - start
    sid = c.session("mosaic://local/bob", max_turns=depth)
    ids = []
    successes = 0
    for i in range(depth):
        task = c.send(sid, {"text": str(i)})
        ids.append(task["task_id"])
        successes += int(task["state"] == "completed" and task["result"]["text"] == str(i))
    outgoing = [
        json.loads(body)
        for (body,) in sqlite_rows(c.data / "b/daemon.db", "SELECT body FROM outbox")
    ]
    check(
        len(outgoing) == depth and set(ids) == {r["task_id"] for r in outgoing}, "outbox mismatch"
    )
    launch = time.monotonic()
    c.start("core")
    wait_for(lambda: c.api("core", "/health")["role"] == "core")
    healthy = time.monotonic()
    wait_for(lambda: c.api("b", "status")["state"] == "CONNECTED")
    recovered = time.monotonic()
    events = [e for e in c.api("b", "audit?limit=50", admin=True) if e["type"] == "network"]
    check(
        [e["state"] for e in events[:2]] == ["CONNECTED", "RECONCILING"], "missing network events"
    )
    check(c.api("b", "status")["outbox"] == 0, "unacknowledged rows")
    # Replay the full batch against a consistent SQLite backup. Never inject
    # commands into a running node or alter its database from the test driver.
    with tempfile.TemporaryDirectory(dir=c.data) as stage:
        path = Path(stage) / "copy.db"
        with (
            closing(sqlite3.connect(f"file:{c.data}/core/core.db?mode=ro", uri=True)) as src,
            closing(sqlite3.connect(path)) as dest,
        ):
            src.backup(dest)
        mirror = Store(path)
        try:
            received = {
                key for (key,) in mirror.db.execute("SELECT id FROM summaries WHERE node='b'")
            }
            inserted = mirror.merge("b", outgoing)
        finally:
            mirror.close()
    return {
        "kill_offset_s": delay,
        "loss_s": detected,
        "reconnect_s": recovered - launch,
        "healthy_to_online_s": recovered - healthy,
        "reconcile_s": events[0]["ts"] - events[1]["ts"],
        "success": successes,
        "received": len(received.intersection(ids)),
        "replay_inserted": inserted,
        "attempts": depth,
        "task_ids": ids,
    }


def bench3(args, record):
    hb, depth = record.config["heartbeat"], record.config["depth"]
    rng = random.Random(args.seed + hb * 1000 + depth)
    offsets = [rng.random() * hb for _ in range(args.repeats)]
    with cluster({"b": ["alice", "bob"]}, heartbeat=hb) as c:
        for i in range(len(record.rows), args.repeats):
            row = partition_trial(c, depth, offsets[i])
            record.batch([row])
    rows = record.rows
    return {
        **{
            key: stats([r[key] for r in rows])
            for key in ("loss_s", "reconnect_s", "healthy_to_online_s", "reconcile_s")
        },
        **{
            key: sum(r[key] for r in rows)
            for key in ("success", "received", "replay_inserted", "attempts")
        },
    }


class Recorder:
    def __init__(self, path, doc):
        self.path = path
        self.doc = doc
        self.lock = threading.Lock()

    def save(self):
        pending = self.path.with_suffix(".tmp")
        pending.write_text(
            json.dumps(self.doc, ensure_ascii=False, allow_nan=False, indent=1) + "\n"
        )
        pending.replace(self.path)


class Group:
    def __init__(self, rec, config):
        self.rec = rec
        self.config = config
        self.rows = config["rows"]

    def batch(self, rows, replace=False, every=1):
        with self.rec.lock:
            if replace:
                self.rows.clear()
            self.rows.extend(rows)
            if len(self.rows) % every == 0:
                self.rec.save()
                print(self.config["label"], len(self.rows), flush=True)


def launch(args):
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    hashes = source_hashes()
    if args.resume:
        path = Path(args.resume)
        doc = json.loads(path.read_text())
        check(doc["hashes"] == hashes, "Changed source, please start a new run")
        check(doc["benchmark"] == args.bench, "Different benchmark")
        if doc.get("complete"):
            print(path, "already complete")
            return
        for key, val in doc["params"].items():
            setattr(args, key, val)
    else:
        now = datetime.now(UTC)
        path = output / (now.strftime("%Y%m%dT%H%M%S.%fZ") + f"-b{args.bench}.json")
        configs = groups(args)
        doc = {
            "benchmark": args.bench,
            "created_utc": now.isoformat(),
            "python": platform.python_version(),
            "kernel": platform.release(),
            "hashes": hashes,
            "params": {k: v for k, v in vars(args).items() if k not in ("resume", "output")},
            "groups": [dict(v, rows=[]) for v in configs],
        }
    print(path, flush=True)
    record = Recorder(path, doc)
    record.save()

    def run(config):
        if config.get("complete"):
            return
        group = Group(record, config)
        try:
            summary = {1: bench1, 2: bench2, 3: bench3, 4: bench4}[args.bench](args, group)
            with record.lock:
                config["summary"] = summary
                config["complete"] = True
                record.save()
            print(config["label"], "complete", flush=True)
        except Exception as exc:
            with record.lock:
                config.setdefault("failures", []).append(type(exc).__name__)
                record.save()
            raise

    with ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futures = [pool.submit(run, g) for g in doc["groups"]]
        for future in as_completed(futures):
            future.result()
    doc["complete"] = True
    doc["finished_utc"] = datetime.now(UTC).isoformat()
    record.save()


def groups(args):
    if args.bench == 1:
        return [
            {"label": side + " " + mode, "remote": remote, "blocking": mode == "sync"}
            for side, remote in (("Local", False), ("SSH" if args.ssh else "Loopback relay", True))
            for mode in ("sync", "async")
        ]
    if args.bench == 2:
        return [
            {"label": f"{policy} · {n}", "policy": policy, "slots": n}
            for n in (1, 2, 4)
            for policy in ("fifo", "mlfq")
        ]
    if args.bench == 3:
        return [
            {"label": f"{h}s / {n}", "heartbeat": h, "depth": n}
            for h in (5, 3, 1)
            for n in (500, 100, 10)
        ]
    return [{"label": f"{n} agents", "agents": n} for n in (10, 25, 50)]


def echo(c, sid, blocking, i, remote):
    start = time.perf_counter()
    first = c.send(sid, {"text": str(i)}, blocking=blocking)
    issued = time.perf_counter()
    last = first
    polls = 0
    while last["state"] == "working" and time.perf_counter() - start < 30:
        if polls:
            time.sleep(0.01 if remote else 0.001)
        last = c.api("b", "tasks/" + first["task_id"])
        polls += 1
    done = time.perf_counter()
    check(last["state"] == "completed" and last["result"]["text"] == str(i), last.get("error"))
    return {
        "task_id": last["task_id"],
        "submit_ms": 1000 * (issued - start),
        "completion_ms": 1000 * (done - start),
        "polls": polls,
    }


def bench1(args, group):
    remote = group.config["remote"]
    ssh = args.ssh if remote else None
    nodes = {"b": ["alice", "bob"]}
    if remote:
        nodes["c"] = ["test", "shell"]
    while len(group.rows) < args.samples:
        # SSHCluster limits remote jobs to 300s including installation.
        # Segment longer serial measurements without including bootstrap time.
        t0 = time.monotonic()
        with cluster(nodes, ssh=ssh) as c:
            sid = c.session(
                "mosaic://c/test" if remote else "mosaic://local/bob", max_turns=10000, ttl=900
            )
            blocking = group.config["blocking"]
            for i in range(3):
                echo(c, sid, blocking, -i - 1, remote)
            while len(group.rows) < args.samples:
                sample = echo(c, sid, blocking, len(group.rows), remote)
                group.batch([sample], every=25)
                if ssh and time.monotonic() - t0 > 225:
                    break
    return {
        "submit_ms": stats([x["submit_ms"] for x in group.rows]),
        "completion_ms": stats([x["completion_ms"] for x in group.rows]),
        "req_s": len(group.rows) * 1000 / sum(x["completion_ms"] for x in group.rows),
    }


def mixed_workload(n, seed):
    jobs = [20] * (n * 7 // 10) + [300] * (n * 3 // 10)
    random.Random(seed).shuffle(jobs)
    return jobs


def bench2(args, group):
    config = group.config
    jobs = mixed_workload(args.mixed, args.seed)
    nodes = {"b": ["alice"], "c": [f"t{i}" for i in range(12)]}
    # Equal destination assignment, same arrival order, deterministic workload.
    with cluster(
        nodes, core_args=("--max-inflight", str(config["slots"]), "--policy", config["policy"])
    ) as c:
        sessions = [c.session(f"mosaic://c/{name}", max_turns=10000) for name in nodes["c"]]
        tickets = []
        for i, duration in enumerate(jobs):
            s = sessions[i % len(sessions)]
            call = c.send(
                s,
                {"text": str(i), "delay_ms": duration},
                blocking=False,
                priority=0 if duration == 20 else 2,
                timeout_ms=120000,
            )
            tickets.append(call["task_id"])
        wait_for(lambda: not c.api("core", "status")["active"], timeout=130)
        rows = []
        for i, tid in enumerate(tickets):
            r = c.api("core", "tasks/" + tid)
            check(r["state"] == "completed" and r["result"]["text"] == str(i), r.get("error"))
            rows.append(
                {
                    **{
                        k: r[k]
                        for k in ("task_id", "enqueued_at", "dispatched_at", "ended_at", "priority")
                    },
                    "effective_priority": r.get("effective_priority"),
                    "seq": i,
                    "delay_ms": jobs[i],
                    "wait_ms": 1000 * (r["dispatched_at"] - r["enqueued_at"]),
                    "response_ms": 1000 * (r["ended_at"] - r["enqueued_at"]),
                }
            )
    group.batch(rows, replace=True)
    short = [r for r in rows if r["delay_ms"] == 20]
    long = [r for r in rows if r["delay_ms"] == 300]
    return {
        "short_wait_ms": stats([r["wait_ms"] for r in short]),
        "short_response_ms": stats([r["response_ms"] for r in short]),
        "long_wait_ms": stats([r["wait_ms"] for r in long]),
        "long_promoted": sum(
            r["effective_priority"] is not None and r["effective_priority"] < 2 for r in long
        ),
        "completed": len(rows),
    }


def read_proc(pid):
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[-1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return {
        "state": f[0],
        "start": int(f[19]),
        "cpu_s": (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"),
        "rss_mib": int(f[21]) * os.sysconf("SC_PAGE_SIZE") / 2**20,
    }


def children(pid):
    result = []
    for path in Path(f"/proc/{pid}/task").glob("*/children"):
        try:
            result.extend(int(v) for v in path.read_text().split())
        except (FileNotFoundError, ProcessLookupError):
            pass
    return result


def track_tree(c, tracked):
    pending = [p.pid for p in c.procs.values()]
    seen = set()
    while pending:
        pid = pending.pop()
        info = read_proc(pid)
        if info and pid not in seen:
            tracked.add((pid, info["start"]))
            seen.add(pid)
            pending.extend(children(pid))


def cleanup_report(tracked):
    still_present = []
    for pid, start in sorted(tracked):
        proc = read_proc(pid)
        if proc and proc["start"] == start:
            still_present.append({"pid": pid, "state": proc["state"]})
    return {
        "tracked": len(tracked),
        "survivors": still_present,
        "zombies": sum(p["state"] == "Z" for p in still_present),
        "orphans": sum(p["state"] != "Z" for p in still_present),
    }


@contextmanager
def monitor(pid):
    samples = []
    stop = threading.Event()
    start = time.perf_counter()

    def sample():
        proc = read_proc(pid)
        check(proc is not None, "Core exited while measuring load")
        samples.append(
            {
                "t_s": time.perf_counter() - start,
                "cpu_s": proc["cpu_s"],
                "rss_mib": proc["rss_mib"],
            }
        )

    def sample_loop():
        while not stop.wait(0.1):
            sample()

    sample()
    thread = threading.Thread(target=sample_loop)
    thread.start()
    try:
        yield samples
    finally:
        stop.set()
        thread.join()
        sample()


def load_test(c, nodes, rounds):
    # A concurrent wave must fit the idle pool as well as the active pool.
    # Avoid evicting pooled connections while other sender threads acquire them.
    c.http.close()
    limit = 2 * sum(map(len, nodes.values())) + 1
    c.http = httpx.Client(
        trust_env=False,
        timeout=15,
        limits=httpx.Limits(max_connections=limit, max_keepalive_connections=limit),
    )
    peers = {"b": "c", "c": "d", "d": "b"}
    clients = []
    for node, names in nodes.items():
        target = peers[node]
        workers = nodes[target]
        for i, name in enumerate(names):
            sid = c.session(
                f"mosaic://{target}/{workers[i % len(workers)]}",
                source=name,
                node=node,
                max_turns=rounds,
            )
            clients.append((node, sid))

    barrier = threading.Barrier(len(clients), timeout=15)

    def send(pair):
        node, sid = pair
        barrier.wait()
        r = c.send(sid, {"text": sid, "delay_ms": 20}, node=node, blocking=False)
        return r["task_id"], sid

    tickets = []
    with ThreadPoolExecutor(len(clients)) as pool, monitor(c.procs["core"].pid) as samples:
        for i in range(rounds):
            tickets.extend((i, tid, sid) for tid, sid in pool.map(send, clients))
            wait_for(lambda: not c.api("core", "status")["active"], period=0.01)
    tasks = {
        k: json.loads(body)
        for k, body in sqlite_rows(c.data / "core/core.db", "SELECT id, body FROM tasks")
    }
    rows = []
    for wave, tid, session in tickets:
        task = tasks[tid]
        check(task["state"] == "completed" and task["result"]["text"] == session, task.get("error"))
        rows.append(
            {
                "task_id": tid,
                "wave": wave,
                "source": task["source"],
                "target": task["target"],
                **{key: task[key] for key in ("enqueued_at", "dispatched_at", "ended_at")},
            }
        )
    return rows, samples


def fault_tests(c, tracked, trials, rate):
    rows = []

    def result(kind, observed, expected, **fields):
        rows.append(
            {
                "fault": kind,
                "observed": observed,
                "expected": expected,
                "ok": observed == expected,
                **fields,
            }
        )

    def new():
        return c.session("mosaic://c/c0", source="b0", max_turns=10000)

    def worker():
        return next(a for a in c.api("b", "status")["agents"] if a["name"] == "b1")

    for _ in range(trials):
        task = c.send(new(), {"forward": ["mosaic://b/b0"], "text": "deadlock"})
        result("deadlock", task.get("error"), "DEADLOCK", task_id=task["task_id"])

        chain = [f"mosaic://{k}/{k}0" for k in "dbcdb"]
        task = c.send(new(), {"forward": chain, "forward_async": True, "text": "hop"})
        while task.get("result", {}).get("child_id"):
            task = c.final(task["result"]["child_id"])
        result(
            "hop", task.get("error"), "HOP_LIMIT", task_id=task["task_id"], hops=task["hop_count"]
        )

        sid = new()
        t0 = time.monotonic()
        issued = [c.send(sid, {"text": "rate"}, blocking=False)["task_id"] for _ in range(rate)]
        r = c.http.post(
            c.url("b") + "/v1/send",
            headers={"Authorization": "Bearer " + c.token},
            json={"session_id": sid, "payload": {"text": "overflow"}, "blocking": False},
        )
        result(
            "rate", r.json().get("code"), "RATE_LIMIT", elapsed_s=time.monotonic() - t0, ids=issued
        )
        wait_for(lambda: not c.api("core", "status")["active"])

        sid = c.session("mosaic://local/b1", source="b0")
        old = worker()["pid"]
        tid = c.send(sid, {"text": "tree", "fault": "spawn"}, blocking=False)["task_id"]
        spawned = wait_for(lambda pid=old: children(pid))
        track_tree(c, tracked)
        task = c.api("b", f"tasks/{tid}/cancel", {})
        wait_for(lambda pid=old: worker()["state"] == "RUNNING" and worker()["pid"] != pid)
        dead = all(read_proc(pid) is None for pid in [old, *spawned])
        result(
            "spawn",
            task["state"] if dead else "survivor",
            "canceled",
            task_id=tid,
            worker=old,
            children=spawned,
        )

    return rows


def bench4(args, group):
    n = group.config["agents"]
    nodes = {k: [f"{k}{i}" for i in range(n // 3 + int(j < n % 3))] for j, k in enumerate("bcd")}
    tracked = set()
    rate = max(args.rounds, 10)
    with cluster(nodes, rate=rate) as c:
        track_tree(c, tracked)
        rows, samples = load_test(c, nodes, args.rounds)
        faults = fault_tests(c, tracked, args.fault_trials, rate)
        track_tree(c, tracked)
    cleanup = cleanup_report(tracked)
    with group.rec.lock:
        group.config.update(resources=samples, faults=faults, cleanup=cleanup, rate=rate)
    group.batch(rows, replace=True)
    wall_s = samples[-1]["t_s"] - samples[0]["t_s"]
    return {
        "completed": len(rows),
        "wall_s": wall_s,
        "req_s": len(rows) / wall_s,
        "core_cpu_mean_pct": 100 * (samples[-1]["cpu_s"] - samples[0]["cpu_s"]) / wall_s,
        "core_rss_peak_mib": max(s["rss_mib"] for s in samples),
        "faults_ok": sum(r["ok"] for r in faults),
        "counts": {
            k: sum(r["ok"] and r["fault"] == k for r in faults)
            for k in ("deadlock", "hop", "rate", "spawn")
        },
        "attempts": len(faults),
        "orphans": cleanup["orphans"],
        "zombies": cleanup["zombies"],
    }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--bench", type=int, choices=[1, 2, 3, 4, 5], required=True)
    cli.add_argument("--seed", type=int, default=20261215)
    cli.add_argument("--repeats", type=int, default=10)
    cli.add_argument("--parallel", type=int, default=1)
    cli.add_argument("--resume", type=Path)
    cli.add_argument("--output", type=Path, default=ROOT / "benchmarks/results")
    cli.add_argument("--ssh", help="SSH alias for Bench-1, omit for local relay dry runs")
    cli.add_argument("--samples", type=int, default=None)
    cli.add_argument("--mixed", type=int, default=100)
    cli.add_argument("--fault-trials", type=int, default=6)
    cli.add_argument("--rounds", type=int, default=10)
    args = cli.parse_args()
    if args.samples is None:
        args.samples = 30 if args.bench == 5 else 500
    if (
        args.mixed % 10
        or min(
            args.samples, args.repeats, args.rounds, args.parallel, args.mixed, args.fault_trials
        )
        < 1
    ):
        cli.error("counts must be positive and --mixed must be a multiple of 10")
    if args.bench == 5:
        if args.resume:
            cli.error("Bench 5 is a single harness run and cannot resume")
        from scripts import bench_harness

        args.output.mkdir(parents=True, exist_ok=True)
        path = args.output / (datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ") + "-b5.json")
        hashes = source_hashes(harness=True)
        doc = bench_harness.run(samples=args.samples)
        doc.setdefault("hashes", hashes)
        doc.setdefault("python", platform.python_version())
        doc.setdefault("kernel", platform.release())
        doc["complete"] = True
        Recorder(path, doc).save()
        print(path)
    else:
        launch(args)


if __name__ == "__main__":
    main()
