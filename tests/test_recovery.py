import json
import signal
import subprocess
import sys
from pathlib import Path

import httpx
import pytest
from a2a import types as a2a
from a2a.client import A2ACardResolver
from a2a.client.transports.jsonrpc import JsonRpcTransport

from mosaic.protocol import Problem
from mosaic.store import Store
from scripts.cluster import Cluster, wait


def test_durable_outbox_lost_ack_and_restart(tmp_path):
    db = tmp_path / "daemon.db"
    local = Store(db)
    local.start({"task_id": "l-a", "state": "working"}, local=True)
    local.start({"task_id": "l-b", "state": "working"}, local=True)
    local.end("l-a", "completed", result={"text": "private result"})
    local.close()
    recovered = Store(db)
    assert recovered.get("l-b")["error"] == "RESTARTED"
    assert recovered.get("l-a")["state"] == "completed"
    records = recovered.outgoing()
    assert len(records) == 2 and all("result" not in r for r in records)
    core = Store(tmp_path / "core.db")
    assert core.merge("b", records) == 2
    assert core.merge("b", records) == 0
    with pytest.raises(Problem, match="immutable"):
        core.merge("b", [{"task_id": "l-c"}, {"task_id": "l-b", "state": "completed"}])
    assert len(core.summaries()) == 2
    recovered.acknowledge(["l-a", "l-b"])
    assert recovered.outgoing() == []
    core.close()
    recovered.close()


@pytest.fixture
def pair(tmp_path):
    c = Cluster(tmp_path, heartbeat=0.25)
    try:
        for key in ("core", "b", "c"):
            c.start(key)
        wait(lambda: len(c.api("b", "discover")) == 4)
        yield c
    finally:
        c.close()


def test_lease_loss_fences_orphan_without_interrupting_local_ipc(pair):
    c = pair
    sid = c.session("mosaic://c/test")
    job = c.send(sid, {"text": "slow", "fault": "spawn"}, blocking=False)
    wait(lambda: job["task_id"] in c.api("c", "status")["active"])
    old = c.api("c", "status")["agents"][0]["pid"]
    children_file = Path(f"/proc/{old}/task/{old}/children")
    child = wait(lambda: children_file.read_text().strip())
    p = c.procs["c"]
    p.send_signal(signal.SIGSTOP)
    try:
        assert c.final(job["task_id"])["error"] == "LEASE_EXPIRED"
        assert len(c.api("b", "discover")) == 2
        assert c.send(c.session("mosaic://local/bob"), {"text": "ok"})["state"] == "completed"
    finally:
        p.send_signal(signal.SIGCONT)
    wait(lambda: not Path(f"/proc/{child}").exists() and not Path(f"/proc/{old}").exists())
    # On the first post-expiry heartbeat the daemon learns about the revoked
    # job. Wait for the replacement instance, not just a renewed node lease.
    wait(lambda: any(a["name"] == "test" and a["pid"] != old for a in c.api("b", "discover")))
    err = c.api("b", "send", {"session_id": sid, "payload": {"text": "stale"}}, status=409)
    assert err["code"] == "STALE_INSTANCE"


def test_timeout_restart_and_cli_commands(pair):
    c = pair

    def cli(*args):
        result = subprocess.run(
            [sys.executable, "-m", "mosaic", "--url", c.url("b"), *args],
            env=c.env,
            check=True,
            capture_output=True,
            timeout=8,
        )
        return json.loads(result.stdout)

    assert len(cli("ipc_discover", "mock")) == 3
    assert cli("control", "bob", "suspend")["state"] == "SUSPENDED"
    assert cli("control", "bob", "resume")["state"] == "RUNNING"
    session = cli("ipc_create_session", "alice", "mosaic://local/bob")["session_id"]
    r = cli("ipc_send_sync", session, "--text", "probe", "--message-id", "x")
    assert r["result"]["text"] == "probe"
    task = cli("ipc_send_async", session, "--text", "xyz")
    assert cli("ipc_poll", task["task_id"])["state"] == "completed"
    result = c.send(session, {"text": "hang", "fault": "hang"}, timeout_ms=150)
    assert result["error"] == "TIMEOUT"
    wait(lambda: not c.api("b", "status")["active"])
    c.stop("b")
    c.start("b")
    wait(lambda: c.api("b", "status"))
    assert cli("ipc_send_sync", session, "--text", "probe", "--message-id", "x") == r
    assert c.api("b", "tasks/" + r["task_id"]) == r


async def test_official_sdk_round_trip_and_cancel(pair):
    c = pair
    async with httpx.AsyncClient(
        trust_env=False, headers={"Authorization": f"Bearer {c.token}"}
    ) as http:
        card = await A2ACardResolver(http, c.url("b") + "/a2a/c/test").get_agent_card()
        transport = JsonRpcTransport(http, agent_card=card)
        params = a2a.MessageSendParams.model_validate(
            {
                "message": {
                    "role": "user",
                    "messageId": "sdk",
                    "parts": [{"kind": "text", "text": "sdk"}],
                },
                "configuration": {"blocking": True},
            }
        )
        answer = await transport.send_message(params)
        assert answer.artifacts[0].parts[0].root.data["text"] == "sdk"
        params.configuration.blocking = False
        params.message.parts = [
            a2a.Part(root=a2a.DataPart(data={"text": "delayed", "delay_ms": 4000}))
        ]
        params.message.message_id = "cancel"
        params.message.context_id = answer.context_id
        pending = await transport.send_message(params)
        assert pending.status.state == a2a.TaskState.working
        canceled = await transport.cancel_task(a2a.TaskIdParams(id=pending.id))
        assert canceled.status.state == a2a.TaskState.canceled
        assert (
            await transport.get_task(a2a.TaskQueryParams(id=pending.id))
        ).status == canceled.status


def test_disconnected_gate_and_repeated_command_id(pair):
    c = pair
    c.stop("core")
    wait(lambda: c.api("c", "status")["state"] == "DEGRADED_LOCAL")
    sid = c.session("mosaic://local/shell", node="c", source="test")
    args = {"argv": ["mkdir", "one-only"]}

    def submit():
        return c.send(sid, args, node="c", message_id="once", blocking=False)

    task = submit()["task_id"]
    wait(lambda: c.api("c", "approvals", admin=True))
    marker = c.data / "c" / "work" / "one-only"
    assert not marker.exists()
    assert (
        c.api("c", "approvals/" + task, {"approve": True}, status=403)["code"] == "ADMIN_REQUIRED"
    )
    assert not marker.exists()
    c.api("c", "approvals/" + task, {"approve": True}, admin=True)
    final = c.final(task, node="c")
    assert final["result"]["returncode"] == 0 and marker.is_dir()
    assert submit() == final
    assert not c.api("c", "approvals", admin=True)
    assert sum(e["type"] == "approval_decided" for e in c.api("c", "audit", admin=True)) == 1
