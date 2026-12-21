import asyncio
import json
import os
from pathlib import Path

import pytest

from mosaic.pool import Pool, PoolError


@pytest.fixture
async def pool(tmp_path):
    p = Pool(tmp_path)
    try:
        yield p
    finally:
        await p.close()


# Exercise the real launcher, stdio MCP server, gate round trip and HTTP client.
# Only the paid model processes are replaced, with their recorded JSONL shapes.
HARNESS = r"""#!/usr/bin/env python3
import json
import os
import subprocess
import sys
from pathlib import Path

def emit(**event):
    print(json.dumps(event), flush=True)

argv = sys.argv
env = os.environ
assert env["CUSTOM_SETTING"] == "visible"
assert not {"MOSAIC_TOKEN", "MOSAIC_ADMIN_TOKEN", "NODE_OPTIONS", "UNLISTED"}.intersection(env)
assert "model-secret" not in repr(argv)
assert "daemon-secret" not in repr(argv)
assert Path("workdir_marker").exists()
prompt = sys.stdin.read()
assert "continue" in prompt and '"step": 3' in prompt and '"done": 2' in prompt
codex = argv[1] == "exec"
if codex:
    assert env["CODEX_API_KEY"] == "model-secret" and "DEEPSEEK_API_KEY" not in env
    assert env["CODEX_HOME"] == env["HOME"]
    assert argv[argv.index("--sandbox")+1] == "read-only"
    assert "shell_tool" in argv and "--ignore-user-config" in argv
    prefix = "mcp_servers.mosaic."
    cfg = {k[len(prefix):]:json.loads(v) for s in argv if s.startswith(prefix)
           for k,v in [s.split("=",1)]}
    relay = cfg["env.MOSAIC_BRIDGE_SOCKET"]
    emit(type="item.completed", item={"type": "command_execution", "status":"completed"})
else:
    assert env["DEEPSEEK_API_KEY"] == "model-secret" and "CODEX_API_KEY" not in env
    assert argv[1] == "headless" and env["DSH_PERMISSION_MODE"] == "read-only"
    patches = json.loads(Path(argv[argv.index("--patch")+1]).read_text())
    disabled = {p["id"] for p in patches if p.get("disabled")}
    assert {"tool-bash", "tool-pwsh", "tool-fs", "tool-subagent", "tool-workflow"} <= disabled
    cfg = patches[-1]["insert"][0]["config"]
    assert cfg["serverName"] == "mosaic"
    relay = cfg["env"]["MOSAIC_BRIDGE_SOCKET"]
    emit(type="thinking", text="private-reasoning")
    emit(type="tool_call", tool="mcp__mosaic__discover", callId="a")
print("model-secret private-stderr", file=sys.stderr, flush=True)
cmd = [cfg["command"], *cfg["args"]]
call = {"id":1, "method":"tools/call", "params":{"name":"discover", "arguments":{}}}
reply = subprocess.check_output(cmd, input=json.dumps(call).encode()+b"\n",
                                env={"MOSAIC_BRIDGE_SOCKET":relay})
entry = json.loads(reply)["result"]
assert not entry["isError"] and "mosaic://remote/build" in entry["content"][0]["text"]
if codex:
    emit(type="item.completed", item={"type":"agent_message","text":"done"})
    emit(type="turn.completed", usage={"input_tokens":22,"output_tokens":3})
else:
    emit(type="status", phase="step_end", usage={"inputTokens":20, "cacheReadTokens":2,
                                               "outputTokens":3})
    emit(type="text", text="done")
    emit(type="final", text="done")
"""


@pytest.mark.parametrize("kind", ["codex", "dsh"])
async def test_harness_preflight_relay_and_resume(pool, tmp_path, monkeypatch, kind):
    monkeypatch.setenv("UNLISTED", "forbidden")
    directory = tmp_path / "repo"
    directory.mkdir()
    (directory / "workdir_marker").touch()
    exe = tmp_path / kind
    exe.write_text(HARNESS)
    exe.chmod(0o700)
    requests = []
    events = []

    async def handle(reader, writer):
        requests.append(await reader.readuntil(b"\r\n\r\n"))
        writer.write(b'HTTP/1.0 200 OK\r\n\r\n[{"uri":"mosaic://remote/build"}]')
        await writer.drain()
        writer.close()

    approved = False

    async def callback(event):
        events.append(event)
        if event["event"] == "tool_call":
            assert event["tool"] == "discover" and event["args"] == {}
            assert not requests
            return {"approved": approved, "error": "DENIED_BY_POLICY"}
        return {}

    async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        env = {
            "CUSTOM_SETTING": "visible",
            "MOSAIC_TOKEN": "daemon-secret",
            "MOSAIC_ADMIN_TOKEN": "admin-secret",
            "NODE_OPTIONS": "unsafe",
            "MOSAIC_URL": f"http://127.0.0.1:{port}",
            f"MOSAIC_{kind.upper()}_BIN": str(exe),
            "CODEX_API_KEY": "model-secret",
            "DEEPSEEK_API_KEY": "model-secret",
        }
        await pool.start("model", kind, directory, env=env)
        task = {"text": "continue", "resume_from": {"step": 3, "state": {"done": 2}}}
        with pytest.raises(PoolError) as exc:
            await asyncio.wait_for(pool.run("model", task, callback), 10)
        assert exc.value.code == "DENIED_BY_POLICY" and not requests
        approved = True
        events.clear()
        result = await asyncio.wait_for(pool.run("model", task, callback), 10)
    assert len(requests) == 1
    assert b"GET /v1/discover HTTP/1.1" in requests[0]
    assert b"Authorization: Bearer daemon-secret" in requests[0]
    assert result["text"] == "done" and result["usage"] == {
        "prompt_tokens": 22,
        "completion_tokens": 3,
    }
    kinds = [e["event"] for e in events]
    assert kinds.count("tool_call") == 1
    assert kinds[0] == "tool_notice"
    assert kinds[-3:] == ["checkpoint", "output_delta", "final"]
    assert events[-3]["step"] == 4
    assert "private-" not in repr(events) and "secret" not in repr(events)


async def test_pty_requires_approval_and_never_invokes_shell(pool, tmp_path):
    await pool.start("shell", "dsh", env={"MOSAIC_DSH_MODE": "pty", "MOSAIC_TOKEN": "internal"})
    args = {"text": "touch sideeffect"}
    with pytest.raises(PoolError) as exc:
        await pool.run("shell", args)
    assert exc.value.code == "DENIED_BY_POLICY"
    assert not (tmp_path / "sideeffect").exists()
    events = []

    async def callback(event):
        events.append(event)
        return {"approved": True}

    result = await pool.run("shell", {"text": "echo '$(touch sideeffect)'"}, callback)
    assert result["text"].strip() == "$(touch sideeffect)"
    assert not (tmp_path / "sideeffect").exists()
    assert [e["event"] for e in events] == ["tool_call", "output_delta", "final"]
    assert events[0]["args"] == {"argv": ["echo", "$(touch sideeffect)"]}
    assert "MOSAIC_" not in (await pool.run("shell", {"text": "env"}, callback))["text"]


async def test_cli_streams_stdout_stderr_and_recovers_from_callback_error(pool):
    await pool.start("cli", "cli", env={"CUSTOM_SETTING": "yes", "MOSAIC_ADMIN_TOKEN": "no"})
    events = []

    async def callback(event):
        events.append(event)

    result = await pool.run(
        "cli",
        {
            "argv": [
                "python3",
                "-c",
                "import sys,os; print(os.environ['CUSTOM_SETTING']); print('err',file=sys.stderr)",
            ]
        },
        callback,
    )
    assert {e["stream"] for e in events[:-1]} == {"stdout", "stderr"}
    assert result["text"].strip() == "yes" and result["stderr"].strip() == "err"
    assert "MOSAIC_" not in (await pool.run("cli", {"argv": ["env"]}))["text"]

    async def error(event):
        raise RuntimeError("callback failed")

    with pytest.raises(RuntimeError, match="callback failed"):
        await pool.run("cli", {"argv": ["echo", "first"]}, error)
    assert (await pool.run("cli", {"argv": ["echo", "second"]}))["text"].strip() == "second"


async def test_cancel_reaps_detached_descendants_and_private_home(pool, tmp_path):
    exe = tmp_path / "codex-fixture"
    exe.write_text("""#!/usr/bin/env python3
import os, json, subprocess, time
from pathlib import Path
home = Path(os.environ["CODEX_HOME"])
assert (home / "auth.json").read_text() == "example"
assert not (home / "config.toml").exists()
detached = subprocess.Popen(["sleep", "30"], start_new_session=True)
print(json.dumps({"type":"item.completed","item":{"type":"agent_message",
    "text":json.dumps([os.getpid(),detached.pid,str(home)])}}),flush=True)
time.sleep(30)
""")
    exe.chmod(0o700)
    (tmp_path / "auth.json").write_text("example")
    (tmp_path / "config.toml").touch()
    env = {"MOSAIC_CODEX_BIN": str(exe), "CODEX_HOME": str(tmp_path)}
    info = await pool.start("dev", "codex", env=env)
    started = asyncio.get_running_loop().create_future()

    async def callback(event):
        if event["event"] == "output_delta":
            started.set_result(json.loads(event["text"]))

    task = asyncio.create_task(pool.run("dev", {"text": "wait"}, callback))
    pid, detached, home = await asyncio.wait_for(started, 5)
    assert os.getpgid(pid) == info["pid"] and os.getpgid(detached) != info["pid"]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert all(not Path(f"/proc/{p}").exists() for p in (pid, detached, info["pid"]))
    assert not Path(home).exists()
    assert (tmp_path / "auth.json").read_text() == "example"


@pytest.mark.parametrize("kind", ["dsh", "codex"])
async def test_no_silent_fallback_without_model_credentials(pool, kind):
    await pool.start("model", kind)
    with pytest.raises(PoolError) as exc:
        await pool.run("model", {"text": "pwd"})
    assert exc.value.code == "MISSING_CREDENTIALS"
