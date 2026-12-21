"""Run an isolated acceptance cluster. All state and credentials are disposable."""

import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
AGENTS = {"b": ["alice", "bob"], "c": ["test:mock:gpu", "shell:cli"], "d": ["edge", "peer"]}


def wait(check, timeout=12):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                return last
        except httpx.TransportError:
            pass
        time.sleep(0.05)
    raise AssertionError(f"deadline exceeded in {check!r}; last result {last!r}")


def reserve():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Cluster:
    def __init__(self, data, heartbeat=0.35, *, core_args=()):
        self.core_args = core_args
        self.data = Path(data)
        self.interval = heartbeat
        self.token = secrets.token_hex(24)
        self.admin = secrets.token_hex(24)
        self.env = dict(os.environ, MOSAIC_TOKEN=self.token, MOSAIC_ADMIN_TOKEN=self.admin)
        self.http = httpx.Client(trust_env=False, timeout=15)
        self.ports = {}
        for key in ["core", *AGENTS]:
            port = reserve()
            while port in self.ports.values():
                port = reserve()
            self.ports[key] = port
        self.procs = {}
        self.log = (self.data / "services.log").open("ab")

    def url(self, key):
        return f"http://127.0.0.1:{self.ports[key]}"

    def start(self, key):
        args = ["--data", str(self.data / key), "--port", str(self.ports[key])]
        if key == "core":
            args = ["core", "--lease", str(3 * self.interval), *self.core_args, *args]
        else:
            args = [
                "daemon",
                "--node",
                key,
                "--heartbeat",
                str(self.interval),
                "--core",
                self.url("core"),
                "--approval-timeout",
                "3",
                *args,
            ]
            args.extend(getattr(self, "agent_args", {}).get(key, []))
            for a in getattr(self, "agents", AGENTS)[key]:
                args.extend(["--agent", a])
        self.procs[key] = subprocess.Popen(
            [sys.executable, "-m", getattr(self, "service_module", "mosaic"), *args],
            cwd=ROOT,
            env=self.env,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )

    def crash_core(self):
        p = self.procs.pop("core")
        p.kill()
        p.wait()

    def stop(self, key):
        p = self.procs.pop(key)
        p.terminate()
        try:
            p.wait(timeout=6)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

    def close(self):
        self.http.close()
        with ThreadPoolExecutor(4) as workers:
            list(workers.map(self.stop, list(self.procs)))
        self.log.close()

    def api(self, key, path, body=None, *, admin=False, status=200, method=None):
        url = self.url(key) + ("/v1/" if not path.startswith("/") else "") + path
        r = self.http.request(
            method or ("GET" if body is None else "POST"),
            url,
            json=body,
            headers={"Authorization": "Bearer " + (self.admin if admin else self.token)},
        )
        assert r.status_code == status, (key, path, r.status_code, r.text[:700])
        return r.json()

    def ready(self, timeout=25):
        def check():
            for key, p in self.procs.items():
                assert p.poll() is None, f"{key} exited with {p.returncode}"
            return len(self.api("b", "discover")) == 6 and all(
                self.api(k, "status")["state"] == "CONNECTED" for k in AGENTS
            )

        wait(check, timeout)

    def session(self, target, source="alice", node="b", **opts):
        return self.api(
            node, "sessions", dict(source=f"mosaic://local/{source}", target=target, **opts)
        )["session_id"]

    def send(self, sid, payload, node="b", **opts):
        return self.api(node, "send", dict(session_id=sid, payload=payload, **opts))

    def final(self, tid, node="b"):
        def check():
            row = self.api(node, "tasks/" + tid)
            return row if row["state"] in {"completed", "failed", "canceled"} else None

        return wait(check)

    def approval(self, tid):
        return wait(
            lambda: next(
                (a for a in self.api("core", "approvals", admin=True) if a["task_id"] == tid), None
            )
        )


def check_ipc(c):
    agents = c.api("b", "discover")
    assert {a["uri"].split("/")[2] for a in agents} == {"b", "c", "d"}
    assert len(c.api("b", "discover?capability=gpu")) == 1
    local = c.session("mosaic://local/bob")
    assert c.send(local, {"text": "本机"})["result"]["text"] == "本机"
    reverse = c.session("mosaic://local/alice", source="bob")
    job = c.send(reverse, {"text": "异步", "delay_ms": 250}, blocking=False)
    assert job["state"] == "working"
    assert c.final(job["task_id"])["result"]["text"] == "异步"
    print("M1  two Mock workers, local blocking and reverse async IPC passed", flush=True)
    remote = c.session("mosaic://any/@gpu")
    r = c.send(remote, {"text": "B→C"}, message_id="retry")
    assert r["target"].startswith("mosaic://c/test#") and r["result"]["text"] == "B→C"
    assert c.send(remote, {"text": "B→C"}, message_id="retry") == r
    conflict = c.api(
        "b",
        "send",
        {"session_id": remote, "payload": {"text": "changed"}, "message_id": "retry"},
        status=409,
    )
    assert conflict["code"] == "MESSAGE_CONFLICT"
    r = c.send(c.session("mosaic://d/edge"), {"text": "B→D", "delay_ms": 400}, blocking=False)
    assert r["state"] == "working" and c.final(r["task_id"])["result"]["text"] == "B→D"
    r = c.send(c.session("mosaic://c/test", node="d", source="peer"), {"text": "D→C"}, node="d")
    assert r["result"]["text"] == "D→C"
    card = c.api("b", "/a2a/c/test/.well-known/agent-card.json")
    assert card["preferredTransport"] == "JSONRPC"
    rpc = {
        "id": 42,
        "jsonrpc": "2.0",
        "method": "message/send",
        "params": {
            "message": {
                "role": "user",
                "messageId": "external",
                "parts": [{"kind": "text", "text": "rpc"}],
            }
        },
    }
    row = c.api("b", "/a2a/c/test", rpc)["result"]
    assert row["artifacts"][0]["parts"][0]["data"]["text"] == "rpc"
    rpc.update(method="tasks/get", params={"id": row["id"]})
    assert c.api("b", "/a2a/c/test", rpc)["result"] == row
    print("M2  3 nodes / 6 agents, GPU routing, B→C, B→D, D→C, replay and A2A passed", flush=True)
    return remote


def check_limits(c, remote):
    cycle = c.send(remote, {"text": "A→B→A", "forward": ["mosaic://b/alice"]})
    assert cycle["error"] == "DEADLOCK", cycle
    chain = [
        "mosaic://d/edge",
        "mosaic://d/peer",
        "mosaic://b/bob",
        "mosaic://b/alice",
        "mosaic://c/test",
    ]
    # Async edges do not block, but retain causal ancestry after the parent finishes.
    head = c.send(remote, {"text": "cycle", "forward": chain, "forward_async": True})
    while head.get("result", {}).get("child_id"):
        head = c.final(head["result"]["child_id"])
    assert head["error"] == "HOP_LIMIT" and head["hop_count"] == 5, head
    short = c.session("mosaic://c/test", max_turns=1)
    assert (
        c.send(short, {"text": "budget", "forward": ["mosaic://d/edge"]})["error"] == "TURN_LIMIT"
    )
    job = c.send(
        remote, {"text": "cancel", "delay_ms": 600, "forward": ["mosaic://d/edge"]}, blocking=False
    )
    child = wait(
        lambda: next(
            (a for a in c.api("core", "status")["active"] if a["parent_id"] == job["task_id"]), None
        )
    )
    assert c.api("b", "tasks/" + job["task_id"] + "/cancel", {})["state"] == "canceled"
    assert c.final(child["task_id"])["state"] == "canceled"
    wait(lambda: not c.api("d", "status")["active"] and not c.api("c", "status")["active"])
    print("M2  deadlock, hop/turn limits and cascading cancel passed", flush=True)


def check_approvals(c):
    sid = c.session("mosaic://c/shell")
    assert c.send(sid, {"argv": ["pwd"]})["result"]["level"] == "L0"
    assert c.send(sid, {"argv": ["python3", "--version"]})["result"]["level"] == "L1"
    assert c.api("core", "approvals", status=403)["code"] == "ADMIN_REQUIRED"
    for action in (False, True, None):
        # A marker file inside this run's private working directory only.
        wait(lambda: any(a["name"] == "shell" for a in c.api("b", "discover")))
        command = ["touch", "approved-" + str(action)]
        job = c.send(sid, {"argv": command}, blocking=False)
        tid = job["task_id"]
        approval = c.approval(tid)
        assert approval["argv"] == command
        assert c.api("b", "tasks/" + tid)["state"] == "input-required"
        assert any(a["state"] == "WAITING_APPROVAL" for a in c.api("c", "status")["agents"])
        if action is not None:
            c.api("core", "approvals/" + tid, {"approve": action}, admin=True)
            c.api("core", "approvals/" + tid, {"approve": True}, admin=True, status=409)
        result = c.final(tid)
        if action:
            assert result["result"]["returncode"] == 0 and result["result"]["level"] == "L2"
        else:
            assert result["error"] == ("APPROVAL_TIMEOUT" if action is None else "DENIED")
    wait(lambda: any(a["name"] == "shell" for a in c.api("b", "discover")))
    check = c.send(sid, {"argv": ["ls", "-1"]}, blocking=False)
    tid = check["task_id"]
    c.approval(tid)
    c.api("core", "approvals/" + tid, {"approve": True}, admin=True)
    listing = c.final(tid)["result"]["text"].splitlines()
    assert listing == ["approved-True"], listing
    print("M3  actual CLI: L0/L1, L2 deny/approve/timeout, only approved marker exists", flush=True)


def check_partition(c):
    existing = c.session("mosaic://local/bob")
    start = time.monotonic()
    # Force disappearance without waiting for the Core's HTTP shutdown grace period.
    proc = c.procs.pop("core")
    proc.kill()
    proc.wait()
    assert c.send(existing, {"text": "during"})["result"]["text"] == "during"
    wait(lambda: c.api("b", "status")["state"] == "DEGRADED_LOCAL", c.interval * 3 + 4)
    elapsed = time.monotonic() - start
    assert len(c.api("b", "discover")) == 2
    denied = c.api(
        "b", "sessions", {"source": "mosaic://local/alice", "target": "mosaic://c/test"}, status=503
    )
    assert denied["code"] == "OFFLINE"
    sid = c.session("mosaic://local/bob")
    first = c.send(sid, {"text": "offline"}, message_id="same")
    assert first == c.send(sid, {"text": "offline"}, message_id="same")
    job = c.send(sid, {"text": "also offline"}, blocking=False)
    assert c.final(job["task_id"])["result"]["text"] == "also offline"
    assert c.api("b", "status")["outbox"] >= 2
    c.start("core")
    c.ready()
    assert c.api("b", "status")["outbox"] == 0
    summaries = c.api("core", "summaries")
    for key in (first["task_id"], job["task_id"]):
        assert sum(r["task_id"] == key for r in summaries) == 1
    states = [
        e["state"] for e in reversed(c.api("b", "audit", admin=True)) if e["type"] == "network"
    ]
    assert states[-3:] == ["DEGRADED_LOCAL", "RECONCILING", "CONNECTED"], states
    assert (
        c.send(c.session("mosaic://c/test"), {"text": "restored"})["result"]["text"] == "restored"
    )
    print(
        f"M3  Core killed, degraded in {elapsed:.2f}s (heartbeat {c.interval}s), local IPC, "
        "reconnect, unique summaries and remote recovery passed",
        flush=True,
    )


def exercise(c):
    try:
        c.start("core")
        for key in AGENTS:
            c.start(key)
        c.ready()
        remote = check_ipc(c)
        check_limits(c, remote)
        check_approvals(c)
        check_partition(c)
    except BaseException:
        c.log.flush()
        print((c.data / "services.log").read_text()[-4000:], file=sys.stderr)
        raise
    finally:
        c.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="mosaic-demo-") as d:
        exercise(Cluster(d))
