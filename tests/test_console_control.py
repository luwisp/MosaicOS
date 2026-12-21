import asyncio
import json

import pytest
from pydantic import ValidationError

from mosaic.core import Core, NodeKey
from mosaic.events import Events
from mosaic.gate import Gate, GateError
from mosaic.protocol import AgentSpec
from scripts.cluster import ROOT, wait
from scripts.m4_demo import Demo


async def test_stale_dispatch_never_holds_slot(tmp_path):
    core = Core(tmp_path / "core.db", max_inflight=1)
    key = NodeKey(node="c", boot="test")
    core.owner["c"] = key.boot
    queue = core.queues["c"]
    queue.put_nowait({"op": "execute", "row": {"task_id": "gone", "session_id": "s"}})
    pulling = asyncio.create_task(core.pull(key))
    await asyncio.sleep(0)
    queue.put_nowait({"op": "cancel", "task_id": "done"})
    assert (await pulling)["op"] == "cancel"
    assert not queue._running
    core.store.close()


async def test_configurable_gate_deny_and_reprompt():
    audit = []
    gate = Gate(1, audit.append, ROOT / "examples/policy.json")

    async def run(*args):
        return await gate.authorize("t", "source", "target", {"argv": list(args)})

    assert await run("git", "status") == "L0"
    assert await run("pytest", "-q") == "L1"
    for args in [("rm", "-rf", "/"), ("cat", "~/.ssh/key"), ("/usr/bin/sudo", "pwd")]:
        with pytest.raises(GateError) as error:
            await run(*args)
        assert error.value.code == "DENIED_BY_POLICY"
        assert not gate.pending()
    assert [e["type"] for e in audit] == ["policy_allow", *(["policy_deny"] * 3)]
    first = asyncio.create_task(run("touch", "demo"))
    await asyncio.sleep(0)
    previous = gate.pending()[0]["approval_id"]
    gate.decide("t", True, "op", previous)
    assert await first == "L2"
    second = asyncio.create_task(gate.tool("t", "source", "target", "unlisted", {"file": "new"}))
    await asyncio.sleep(0)
    with pytest.raises(GateError):
        gate.decide("t", True, "op", previous)
    gate.decide("t", False, "op", gate.pending()[0]["approval_id"])
    with pytest.raises(GateError) as err:
        await second
    assert err.value.code == "DENIED"


@pytest.mark.parametrize("key", ["MOSAIC_ADMIN_TOKEN", "LD_PRELOAD", "DEEPSEEK_API_KEY"])
def test_agent_cannot_request_privileged_or_foreign_credentials(key):
    with pytest.raises(ValidationError):
        AgentSpec(name="one", kind="codex", env_allowlist=[key])


async def test_events_filter_redact_and_continue():
    bus = Events("b")
    bus.secrets = ("only-known-to-admin",)
    stream = bus.stream(node="c", task_id="T", types="output_delta,checkpoint")
    await anext(stream)
    for node, tid in [("a", "T"), ("c", "other"), ("c", "T")]:
        bus.emit(
            {
                "node": node,
                "task_id": tid,
                "type": "output_delta",
                "text": "only-known-to-admin password=foo",
                "argv": ["secret"],
                "args": {"x": "secret"},
                "target": "mosaic://c/a",
            }
        )
    data = await anext(stream)
    assert "secret" not in data and "admin" not in data and "foo" not in data
    assert "session/update" in data and '"task_id": "T"' in data and '"node": "c"' in data
    uid = data.splitlines()[0][4:]
    await stream.aclose()
    assert not bus.listeners
    bus.emit({"type": "checkpoint", "step": 2})
    replay = bus.stream(last_id=uid)
    await anext(replay)
    assert '"step": 2' in await anext(replay)
    await replay.aclose()


def acp(c, method, params=None):
    return c.api("b", "acp", {"jsonrpc": "2.0", "id": 2, "method": method, "params": params or {}})


def test_acp_sse_control_and_auth(live_cluster):
    with live_cluster() as c:
        assert acp(c, "initialize")["result"]["protocolVersion"] == 1
        assert acp(c, "bad")["error"]["code"] == -32601
        sessions = acp(c, "session/list")["result"]["sessions"]
        test = next(s["sessionId"] for s in sessions if s["title"] == "test")
        assert acp(c, "session/new", {"_meta": {"target": test}})["result"]["sessionId"] == test
        for suffix in ["/v1/events/stream", "/hub/v1/events/stream"]:
            assert c.http.get(c.url("b") + suffix).status_code == 401
        for path in ["/hub/v1/approvals", "/hub/v1/audit"]:
            assert c.api("b", path, status=403)["code"] == "ADMIN_REQUIRED"
        control = "/hub/v1/nodes/c/agents/shell/"
        assert c.api("b", control + "suspend", {}, status=403)["code"] == "ADMIN_REQUIRED"
        assert c.api("b", control + "suspend", {}, admin=True)["state"] == "SUSPENDED"
        assert c.api("b", control + "resume", {}, admin=True)["state"] == "RUNNING"
        with c.http.stream(
            "GET",
            c.url("b") + "/hub/v1/events/stream?node=c&types=output_delta",
            headers={"Authorization": "Bearer " + c.token},
            timeout=5,
        ) as stream:
            lines = stream.iter_lines()
            assert next(lines).startswith(":")
            req = {"sessionId": test, "prompt": [{"type": "text", "text": "roundtrip"}]}
            tid = acp(c, "session/prompt", req)["result"]["taskId"]
            data = json.loads(next(line[6:] for line in lines if line.startswith("data: ")))
            assert data["acp"]["params"]["update"]["content"]["text"] == "roundtrip"
            assert data["task_id"] == tid
            assert c.final(tid)["state"] == "completed"
        req["_meta"] = {"payload": {"text": "stop", "delay_ms": 5000}}
        tid = acp(c, "session/prompt", req)["result"]["taskId"]
        assert (
            acp(c, "session/cancel", {"sessionId": test, "_meta": {"taskId": tid}})["result"] == {}
        )
        assert c.final(tid)["state"] == "canceled"


def test_release_on_approval_and_acp_permission(tmp_path):
    c = Demo(tmp_path, {})
    c.core_args = ("--max-inflight", "1", "--release-on-approval")
    try:
        c.launch()
        sid = c.session("mosaic://c/shell")
        tid = c.send(sid, {"argv": ["touch", "proof"]}, blocking=False)["task_id"]
        prompt = c.approval(tid)
        assert c.api("core", "tasks/" + tid)["last_step"] == 0
        other = c.send(c.session("mosaic://c/test"), {"text": "slot released"}, timeout_ms=1500)
        assert other["state"] == "completed"
        answer = {
            "jsonrpc": "2.0",
            "id": "stale",
            "result": {
                "_meta": {"taskId": tid},
                "outcome": {"outcome": "selected", "optionId": "allow_once"},
            },
        }
        assert c.api("b", "acp", answer, admin=True, status=409)["code"] == "APPROVAL_NOT_FOUND"
        answer["id"] = prompt["approval_id"]
        assert c.api("b", "acp", answer, status=403)["code"] == "ADMIN_REQUIRED"
        assert not (tmp_path / "c/proof").exists()
        assert c.api("b", "acp", answer, admin=True) == {"ok": True}
        assert c.final(tid)["state"] == "completed" and (tmp_path / "c/proof").exists()
        wait(
            lambda: any(e["type"] == "approval_decided" for e in c.api("core", "audit", admin=True))
        )
        blocked = c.send(c.session("mosaic://local/review"), {"text": "sudo pwd"})
        assert blocked["error"] == "DENIED_BY_POLICY"
        assert not c.api("b", "approvals", admin=True)
    finally:
        c.close()
