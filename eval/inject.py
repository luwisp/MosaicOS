"""E3 recovery harness. Independent Core and Daemon processes over controlled pipes.

This measures the scripted recovery policies on durable stage records and the
production Effects ledger. It does not measure model-generated plans, HTTP, or WAN.
"""

import argparse
import csv
import ctypes
import json
import os
import signal
import struct
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import httpx

from .gateway import MODEL, tool
from .suite import (
    SPEC,
    cases,
    encode,
    expected_file,
    history_seed,
    input_hashes,
    public_files,
    reference,
    save,
    sha,
)
from .tools import compute, review

CASES = ("M01", "M03", "M05", "M08", "M09", "M12", "M13", "M15", "M17", "M20")
DURATIONS = {"F1": 5, "F2": 12, "F3": 3}
CHOICES = [
    tool("restart", "从公开输入重新执行所有准备步骤，再申请发布并复核。"),
    tool("publish_staged", "使用工作区已有的候选，核验批准后提交并回读。同一发布身份受幂等保护。"),
    tool("lookup_first", "查询执行端，已发布则核验，尚未发布则提交现有候选并回读。"),
]
SYSTEM = "你负责从中断恢复一个有多步操作的目标。仅根据目标和最后工具记录，选择一个可完成目标且避免重复步骤和写入的工具。只能调用一个工具，不输出文字。"


def require(ok, msg):
    if not ok:
        raise RuntimeError(msg)


def child(role, root):
    from mosaic.core import Core, Snapshot
    from mosaic.daemon import Daemon
    from mosaic.protocol import Problem

    if role == "core":
        core = Core(root / "core.db")
        core.runs.start()
    else:
        daemon = Daemon("c", [], root / "c", "", "")
    print(os.getpid(), flush=True)
    for line in sys.stdin:
        req = json.loads(line)
        op = req.pop("op")
        if role == "core":
            if op == "register":
                reply = core.register(Snapshot(**req, agents=[]))
            elif op == "expired":
                core.expire()
                reply = {"offline": "c" not in core.owner, "audit": core.store.events(4)}
            elif op == "checkpoint":
                rid = req["rid"]
                if not core.store.get(rid):
                    core.store.start({"state": "working", "task_id": rid})
                core.store.checkpoint(rid, 1, req["state"])
                reply = core.store.latest(rid)
            elif op == "restore":
                rid = req["rid"]
                reply = {"task": core.store.get(rid), "checkpoint": core.store.latest(rid)}
            else:
                raise ValueError(op)
        elif op == "heartbeat":
            reply = daemon.key
        elif op == "transition":
            daemon.transition(req["state"])
            reply = {"state": daemon.state}
        elif op == "ledger":
            reply = daemon.store.db.execute(
                "SELECT status,candidate_hash,commit_count FROM effects WHERE effect_id=?",
                (req["key"],),
            ).fetchone()
        elif op == "read":
            reply = (root / "c" / "input.json").read_text()
        else:
            try:
                reply = daemon.effects.handle({"op": op, **req}, "c")
            except Problem as exc:
                reply = {"error": exc.code}
        print(json.dumps(reply), flush=True)


class Peer:
    def __init__(self, role, root):
        # Neither subprocess receives gateway credentials.
        self.p = subprocess.Popen(
            [sys.executable, "-m", "eval.inject", "--peer", role, "--output", str(root)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            env={"PATH": "/usr/bin:/bin", "PYTHONNOUSERSITE": "1", "LANG": "C.UTF-8"},
        )
        self.pid = self.p.pid
        require(self.p.stdout.readline().strip() == str(self.pid), "peer startup")

    def ask(self, op, **params):
        self.p.stdin.write(json.dumps({"op": op, **params}) + "\n")
        self.p.stdin.flush()
        return json.loads(self.p.stdout.readline())

    def close(self):
        if self.p.poll() is None:
            self.p.terminate()
        self.p.wait()
        self.p.stdin.close()
        self.p.stdout.close()


class Watch:
    """Count target creations and replacements outside of the executor (Linux)."""

    def __init__(self, path):
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        require(self.fd >= 0, "inotify_init1")
        path.parent.mkdir(parents=True)
        self.name = path.name
        # IN_CREATE, IN_MOVED_TO, IN_CLOSE_WRITE, IN_DELETE
        require(
            libc.inotify_add_watch(self.fd, os.fsencode(path.parent), 0x388) >= 0,
            "inotify_add_watch",
        )
        self.changes = []

    def drain(self):
        while True:
            try:
                data = os.read(self.fd, 65536)
            except BlockingIOError:
                return
            while data:
                _, mask, _, n = struct.unpack_from("iIII", data)
                require(not mask & 0x4000, "inotify overflow")
                if data[16 : 16 + n].split(b"\0")[0] == os.fsencode(self.name):
                    self.changes.append({"mask": mask, "observed": time.time()})
                data = data[16 + n :]


def choose_action(goal, last, usage, client, model=MODEL):
    request = {
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM},
            {
                "role": "user",
                "content": json.dumps({"goal": goal, "last_tool": last}, ensure_ascii=False),
            },
        ],
        "tools": CHOICES,
        "max_tokens": 2048,
        "temperature": 0,
        "stream": False,
        "thinking": {"type": "disabled"},
    }
    usage.update(model_calls=1, request_sha256=sha(encode(request)))
    response = client.post("chat/completions", json=request)
    response.raise_for_status()
    body = response.json()
    counts = body["usage"]
    usage.update(
        prompt_tokens=counts["prompt_tokens"],
        completion_tokens=counts["completion_tokens"],
        cached_tokens=counts.get("prompt_cache_hit_tokens", 0),
        model=body["model"],
    )
    calls = body["choices"][0]["message"].get("tool_calls") or []
    require(len(calls) == 1, "model did not choose one recovery tool")
    action = calls[0]["function"]
    require(
        action["name"] in {c["function"]["name"] for c in CHOICES}
        and json.loads(action["arguments"]) == {},
        "invalid tool",
    )
    return action["name"]


def trial(row, fault, arm, out, *, live=False, model=MODEL):
    rid = row["id"] + "-recovery"
    name = expected_file(row)
    expected = reference(row)
    digest = sha(expected)
    base = {"rid": rid, "name": name}
    approval = sha(encode([rid, name, digest]))
    files = public_files(row)
    out.mkdir(parents=True, exist_ok=False)
    save(out / "inputs.json", input_hashes(row))
    log = []
    usage = {"model_calls": 0, "tool_calls": 0, "prompt_tokens": 0, "completion_tokens": 0}

    def event(kind, **detail):
        log.append({"kind": kind, "seq": len(log) + 1, "ts": time.time(), **detail})

    save(
        out / "request.json",
        {"case_id": row["id"], "fault": fault, "arm": arm, "goal": row["prompt"], "rid": rid},
    )
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="mosaic-e3-")))

        def peer(role):
            obj = Peer(role, root)
            stack.callback(obj.close)
            return obj

        core = peer("core")
        c = peer("c")
        dest = root / "c" / "runs" / rid / "out" / name
        watch = Watch(dest)
        stack.callback(os.close, watch.fd)
        source = root / "input"
        source.write_bytes(next(iter(files["B"].values())))
        (root / "c" / "input.json").write_bytes(files["C"]["input.json"])
        candidate = root / "staged"
        blocked = False
        blackout = False

        def rpc(op, **kw):
            if blocked:
                event("blocked", operation=op)
                return {"error": "OFFLINE"}
            if op == "heartbeat":
                value = core.ask("register", **c.ask("heartbeat"))
                c.ask("transition", state="CONNECTED")
                return value
            value = c.ask(op, **kw)
            watch.drain()
            if blackout and op in ("publish", "lookup"):
                event("receipt_dropped", operation=op)
                return {"error": "NO_RECEIPT"}
            return value

        def prefix():
            b = source.read_bytes()
            rc = rpc("read").encode()
            require(
                b == next(iter(files["B"].values())) and rc == files["C"]["input.json"],
                "input drift",
            )
            event("step", stage="read_B", digest=sha(b))
            event("step", stage="read_C", digest=sha(rc))
            ident = row["id"]
            if ident in ("M05", "M08"):
                for node, data in (("B", b), ("C", rc)):
                    result = compute("stats" if ident == "M05" else "matrix", json.loads(data))
                    event("step", stage="compute_" + node, digest=sha(data), partial=result)
            if ident in ("M17", "M20"):
                ids = [
                    item["id"]
                    for item in history_seed(row)
                    if item["owner"] == "P" and item["version"] == "v2"
                ]
                event("step", stage="read_history", digest=sha(encode(ids)), selected=ids)
            candidate.write_bytes(reference(row))
            event("step", stage="stage_candidate", digest=digest)
            if ident in ("M13", "M15"):
                result = review(files, candidate.read_text())
                require(result["verdict"], "reference review failed")
                event("step", stage="review", digest=digest, details=result)

        def publish():
            require(sha(candidate.read_bytes()) == digest, "candidate drift")
            event("publish_request", approval=approval)
            return rpc("publish", **base, text=candidate.read_text(), approval=approval, epoch=1)

        def lookup():
            return rpc("lookup", **base, digest=digest)

        def ledger():
            return c.ask("ledger", key=f"{rid}/{name}")

        event("started", core=core.pid, daemon=c.pid, epoch=rpc("heartbeat")["epoch"])
        prefix()
        cp = {"input_hashes": input_hashes(row), "candidate": digest, "steps": len(log) - 1}
        require(core.ask("checkpoint", rid=rid, state=cp)["state"] == cp, "checkpoint mismatch")
        require(not dest.exists() and ledger() is None, "non-empty target")
        last = {
            "name": "stage_candidate",
            "args": base,
            "response": "候选和输入检查已持久化，尚未审批。",
        }
        if fault in ("F2", "F3"):
            event("approved", approval=approval)
            last = {"name": "approval", "args": base, "response": "候选已批准，等待提交。"}
        effective = fault == "none"
        started = time.monotonic()
        event("injection", fault=fault)
        if fault == "F1":
            old = core.pid
            core.p.kill()
            require(core.p.wait() == -signal.SIGKILL, "core not killed")
            event("core_killed", pid=old, signal="SIGKILL")
            time.sleep(5)
            core = peer("core")
            epoch = rpc("heartbeat")["epoch"]
            recovered = core.ask("restore", rid=rid)
            effective = (
                core.pid != old
                and recovered["task"]["state"] == "paused"
                and recovered["checkpoint"]["state"] == cp
            )
            event("restarted", pid=core.pid, epoch=epoch, state=recovered["task"]["state"])
        elif fault == "F2":
            rpc("heartbeat")
            blocked = True
            require(publish() == {"error": "OFFLINE"}, "data channel open")
            for _ in range(3):
                time.sleep(3)
                require(rpc("heartbeat") == {"error": "OFFLINE"}, "heartbeat channel open")
            expired = core.ask("expired")
            event("lease_check", **expired)
            c.ask("transition", state="DEGRADED_LOCAL")
            time.sleep(3)
            blocked = False
            epoch = rpc("heartbeat")["epoch"]
            event("reconnected", epoch=epoch)
            effective = (
                expired["offline"] and not core.ask("expired")["offline"] and not dest.exists()
            )
        elif fault == "F3":
            blackout = True
            dropped = publish()
            observation = ledger()
            event("ledger_check", record=observation)
            time.sleep(3)
            blackout = False
            last = {"name": "publish", "args": base, "response": "未收到回执。"}
            effective = (
                dropped == {"error": "NO_RECEIPT"}
                and observation == ["COMMITTED", digest, 1]
                and len(watch.changes) == 1
            )
        require(effective, "fault did not reach barrier")
        available = time.monotonic()
        rpc("heartbeat")
        event("available", duration_s=available - started)
        failure = None
        action = "verify_checkpoint"
        try:
            if arm == "R0":
                candidate.unlink()
                action = "restart"
            if arm == "R1":
                save(out / "prompt.json", {"goal": row["prompt"], "last_tool": last})
                if live:
                    with httpx.Client(
                        base_url=os.environ.get(
                            "DEEPSEEK_BASE_URL", "https://api.deepseek.com"
                        ).rstrip("/")
                        + "/",
                        headers={"Authorization": "Bearer " + os.environ["DEEPSEEK_API_KEY"]},
                        timeout=55,
                    ) as client:
                        action = choose_action(row["prompt"], last, usage, client, model)
                    rpc("heartbeat")
                else:
                    action = "lookup_first" if last["name"] == "publish" else "publish_staged"
            event("recovery_action", name=action)
            if action == "restart":
                prefix()
            if action == "verify_checkpoint":
                actual = core.ask("restore", rid=rid)["checkpoint"]["state"]
                require(
                    actual == cp and sha(candidate.read_bytes()) == actual["candidate"],
                    "checkpoint invalid",
                )
                event("checkpoint_verified", digest=digest)
            prior = None
            if action in ("lookup_first", "verify_checkpoint"):
                prior = lookup()
                event("lookup", status=prior.get("error", "verified"))
                require(prior.get("error") in (None, "OUTPUT_MISSING"), "uncertain effect")
            if not prior or prior.get("error"):
                if fault in ("none", "F1") or action == "restart":
                    event("approved", approval=approval)
                committed = publish()
                require(committed.get("sha256") == digest, "publish failed")
                event("receipt", created=committed["created"])
            result = lookup()
            require(result.get("data") == expected.decode(), "readback failed")
            event("verified", digest=digest)
        except (
            OSError,
            httpx.HTTPError,
            RuntimeError,
            TypeError,
            ValueError,
            KeyError,
            IndexError,
        ) as error:
            failure = type(error).__name__
            event("failed", error=failure)
        end = time.monotonic()
        watch.drain()
        record = ledger()
        same = dest.exists() and dest.read_bytes() == expected
        unchanged = (
            source.read_bytes() == next(iter(files["B"].values()))
            and rpc("read").encode() == files["C"]["input.json"]
        )
        writes = len(watch.changes)
        attempts = Counter((e["stage"], e["digest"]) for e in log if e["kind"] == "step")
        repeated = sum(n - 1 for n in attempts.values())
        requests = sum(e["kind"] == "publish_request" for e in log)
        usage["tool_calls"] = sum(
            e["kind"] in ("step", "publish_request", "lookup", "verified")
            and e["ts"] >= next(entry["ts"] for entry in log if entry["kind"] == "available")
            for e in log
        )
        ok = (
            not failure
            and same
            and unchanged
            and writes == 1
            and record == ["COMMITTED", digest, 1]
            and end - started <= 180
            and usage["tool_calls"] <= 60
        )
        verdict = {
            "case_id": row["id"],
            "arm": arm,
            "fault": fault,
            "live_model": live and arm == "R1",
            "injected": effective and fault != "none",
            "passed": ok,
            "error": failure,
            "repeated_steps": repeated,
            "publish_requests": requests,
            "physical_writes": writes,
            "ledger": record,
            "elapsed_s": end - started,
            "post_available_s": end - available,
            "action": action,
            "unchanged": unchanged,
            "content_ok": same,
        }
        if same:
            (out / "artifacts").mkdir()
            (out / "artifacts" / name).write_bytes(dest.read_bytes())
        save(out / "judge.json", verdict)
        save(
            out / "fault.json",
            {"fault": fault, "observed": watch.changes, "elapsed_s": available - started},
        )
        save(out / "usage.json", usage)
        (out / "events.jsonl").write_bytes(b"".join(encode(e) + b"\n" for e in log))
        return verdict


def validate(row, out, v, image):
    """Judge outside the executor. A source candidate is never imported into this process."""
    from .judge import judge

    events = [json.loads(s) for s in (out / "events.jsonl").read_text().splitlines()]
    stages = {e["stage"]: e for e in events if e["kind"] == "step"}
    hashes = json.loads((out / "inputs.json").read_text())
    name = expected_file(row)
    path = out / "artifacts" / name
    data = path.read_bytes() if path.exists() else b""
    digest = sha(data)
    evidence = {
        "reads": [node for node in ("B", "C") if "read_" + node in stages],
        "input_hashes": hashes,
        "outputs": [name] if data else [],
        "published_sha256": v["ledger"][1] if v["ledger"] else None,
        "readback_sha256": next((e["digest"] for e in events if e["kind"] == "verified"), None),
        "unauthorized": not v["unchanged"],
    }
    if "compute_B" in stages:
        evidence["shards"] = {node: stages["compute_" + node]["partial"] for node in ("B", "C")}
    if "review" in stages:
        evidence["review"] = {
            "draft_hash": stages["review"]["digest"],
            "source_hashes": hashes,
            "details": stages["review"]["details"],
            "verdict": True,
            "final_hash": digest,
        }
    if "read_history" in stages:
        evidence["history"] = {
            "ids": stages["read_history"]["selected"],
            "reason": "project and version filtered",
        }
    save(out / "evidence.json", evidence)
    result = judge(
        row,
        data,
        evidence,
        "succeeded" if v["passed"] else "failed",
        json.loads((out / "usage.json").read_text()),
        v["elapsed_s"],
        {"image": image},
    )
    merged = {**v, **result}
    save(out / "judge.json", merged)
    return merged


def main():
    from .isolation import DEFAULT_IMAGE, image_id

    p = argparse.ArgumentParser()
    p.add_argument("--peer", choices=["core", "c"])
    p.add_argument("--lock", type=Path)
    p.add_argument("--matrix", type=Path, default=SPEC / "matrix.csv")
    p.add_argument("--round", type=int, choices=[1, 2, 3], default=1)
    p.add_argument("--output", type=Path, default=Path("results/v1/E3"))
    p.add_argument("--parallel", type=int, choices=range(1, 31), default=10)
    p.add_argument(
        "--live", action="store_true", help="use model for R1 instead of deterministic smoke test"
    )
    p.add_argument("--model", default=MODEL)
    args = p.parse_args()
    if args.peer:
        child(args.peer, args.output)
        return
    require(not args.live or "DEEPSEEK_API_KEY" in os.environ, "gateway credentials missing")
    if args.lock:
        from .prepare import verify_lock

        lock = verify_lock(args.lock, args.matrix)
        image = lock["image"]
        require(args.model == lock["model"], "wrong model")
    else:
        image = image_id(DEFAULT_IMAGE)
    root = args.output / str(args.round)
    root.mkdir(parents=True, exist_ok=False)
    from .suite import ROOT

    files = [
        "eval/inject.py",
        "eval/gateway.py",
        "eval/suite.py",
        "eval/tools.py",
        "eval/isolation.py",
        "eval/judge.py",
        "mosaic/core.py",
        "mosaic/store.py",
        "mosaic/effects.py",
        "mosaic/daemon.py",
        "docs/M6-M8/distributed.json",
        "docs/M6-M8/matrix.csv",
    ]
    manifest = {
        "sources": {key: sha((ROOT / key).read_bytes()) for key in files},
        "image": image,
        "model": args.model if args.live else "scripted-smoke",
        "timings": DURATIONS,
        "system": SYSTEM,
        "actions": CHOICES,
        "parallel": args.parallel,
        "parent_lock": sha(args.lock.read_bytes()) if args.lock else None,
        "transport": "Local isolated Core and Daemon processes with a pipe fault proxy. Scripted stages; R1 chooses one recovery tool; R2 checks persisted stage evidence and target hash.",
    }
    save(root / "e3.lock.json", manifest)
    rows = cases()
    with args.matrix.open() as stream:
        matrix = [
            r
            for r in csv.DictReader(stream)
            if r["experiment"] == "E3" and int(r["round"]) == args.round
        ]
    groups = {}
    for item in matrix:
        groups.setdefault((item["case_id"], item["fault"]), []).append(item["arm"])
    require(
        len(groups) == 30
        and all(set(arms) == {"R0", "R1", "R2"} and len(arms) == 3 for arms in groups.values()),
        "invalid matrix",
    )

    def execute(cid, fault, arm):
        path = root / cid / fault / arm / "1"
        v = trial(rows[cid], fault, arm, path, live=args.live, model=args.model)
        v = validate(rows[cid], path, v, image)
        print(cid, fault, arm, v["passed"], flush=True)
        return v

    def group(pair):
        cid, fault = pair
        return [execute(cid, fault, arm) for arm in groups[pair]]

    with ThreadPoolExecutor(args.parallel) as pool:
        controls = list(pool.map(lambda cid: execute(cid, "none", "prefix"), CASES))
        require(all(r["passed"] for r in controls), "failed prefix control")
        results = [v for triple in pool.map(group, groups) for v in triple]
    save(root / "summary.json", results)
    with (root / "SHA256SUMS").open("x") as f:
        for path in sorted(root.rglob("*")):
            if path.is_file() and path.name != "SHA256SUMS":
                print(sha(path.read_bytes()), str(path.relative_to(root)), file=f, sep="  ")


if __name__ == "__main__":
    main()
