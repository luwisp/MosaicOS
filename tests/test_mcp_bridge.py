import asyncio
import json
import sys
from pathlib import Path

import pytest

from mosaic import mcp_bridge as bridge

TASK_ARGS = {"session_id": "c-session", "payload": {"argv": ["pwd"]}}
TOOLS = [
    ("discover", {"capability": "build"}, "GET", "/v1/discover?capability=build", None),
    (
        "create_session",
        {"target": "mosaic://b/test", "ttl": 15},
        "POST",
        "/v1/sessions",
        {"source": "mosaic://local/dev", "target": "mosaic://b/test", "ttl": 15},
    ),
    (
        "send_sync",
        TASK_ARGS,
        "POST",
        "/v1/send",
        {**TASK_ARGS, "parent_id": "c-task", "blocking": True},
    ),
    (
        "send_async",
        TASK_ARGS,
        "POST",
        "/v1/send",
        {**TASK_ARGS, "parent_id": "c-task", "blocking": False},
    ),
    ("poll_task", {"task_id": "t"}, "GET", "/v1/tasks/t", None),
    ("cancel_task", {"task_id": "t"}, "POST", "/v1/tasks/t/cancel", {}),
    ("state_get", {"ns": "local:n", "key": "k"}, "GET", "/v1/state/local%3An/k", None),
    (
        "state_put",
        {"ns": "n", "key": "k", "value": [1], "expected_version": 0},
        "PUT",
        "/v1/state/n/k",
        {"actor": "dev", "value": [1], "expected_version": 0},
    ),
    (
        "memory_put",
        {"scope": "session", "owner": "s", "key": "k", "content": "好"},
        "PUT",
        "/v1/memory/session/s/k",
        {"content": "好", "tags": []},
    ),
    (
        "memory_query",
        {"scope": "persistent", "owner": "global", "q": "a b", "tag": "C++"},
        "GET",
        "/v1/memory/query?scope=persistent&owner=global&q=a+b&tag=C%2B%2B",
        None,
    ),
    (
        "complete_step",
        {"run_id": "coord-1", "step_id": "s1", "summary": "done", "artifacts": ["a.py"]},
        "POST",
        "/hub/v1/coordinator/runs/coord-1/steps/s1/complete",
        {
            "summary": "done",
            "artifacts": ["a.py"],
            "handoff_data": {},
            "actor": "dev",
            "task_id": "c-task",
        },
    ),
]


async def test_stdio_handshake_and_ten_http_calls():
    requests = []

    async def handle(reader, writer):
        method, url, _ = (await reader.readline()).decode().split()
        headers = {}
        while line := (await reader.readline()).strip():
            key, value = line.decode().split(": ", 1)
            headers[key.lower()] = value
        body = await reader.readexactly(int(headers.get("content-length", 0)))
        requests.append((method, url, json.loads(body) if body else None, headers["authorization"]))
        code = b"409 Conflict" if url == "/v1/state/n/k" else b"200 OK"
        writer.write(b"HTTP/1.0 " + code + b'\r\n\r\n{"ok":true}')
        await writer.drain()
        writer.close()

    def frame(seq, method, **params):
        obj = {"jsonrpc": "2.0", "id": seq, "method": method, "params": params}
        return json.dumps(obj).encode() + b"\n"

    frames = [
        frame(0, "initialize", protocolVersion="2025-06-18"),
        b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n',
        frame(1, "tools/list"),
        b"bad JSON\n",
        b"x" * (bridge.MAX_REQUEST + 1) + frame(999, "tools/call", name="discover"),
        *(
            frame(i, "tools/call", name=name, arguments=args)
            for i, (name, args, *_) in enumerate(TOOLS, start=2)
        ),
    ]
    async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            str(Path(bridge.__file__)),
            env={
                "MOSAIC_TOKEN": "normal",
                "MOSAIC_URL": f"http://127.0.0.1:{port}",
                "MOSAIC_AGENT": "dev",
                "MOSAIC_PARENT_TASK_ID": "c-task",
            },
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        output, _ = await asyncio.wait_for(proc.communicate(b"".join(frames)), 10)
    assert proc.returncode == 0
    init, listed, bad, large, *replies = map(json.loads, output.splitlines())
    assert init["result"]["serverInfo"]["name"] == "mosaic"
    assert init["result"]["protocolVersion"] == "2025-06-18"
    assert [t["name"] for t in listed["result"]["tools"]] == [t[0] for t in TOOLS]
    assert bad["error"]["code"] == large["error"]["code"] == -32700
    assert requests == [(*t[2:], "Bearer normal") for t in TOOLS]
    assert [r["id"] for r in replies if r["result"]["isError"]] == [9]


@pytest.mark.parametrize(
    "parent, session, link",
    [
        ("l-parent", "l-child", "parent_id"),
        ("c-parent", "c-child", "parent_id"),
        ("l-parent", "c-child", "origin_task_id"),
        ("c-parent", "l-child", "origin_task_id"),
    ],
)
def test_lineage(parent, session, link):
    args = {**TASK_ARGS, "session_id": session}
    _, _, body = bridge.route("send_sync", args, "dev", parent)
    assert body == {**args, link: parent, "blocking": True}


@pytest.mark.parametrize(
    "name,args",
    [
        ("approve", {"task_id": "t"}),
        ("state_get", {"ns": "..", "key": "a"}),
        ("cancel_task", {"task_id": "../agents/a/terminate"}),
        ("create_session", {"target": "mosaic://b/test", "source": "mosaic://c/other"}),
        ("send_sync", {**TASK_ARGS, "parent_id": "forged"}),
        ("send_sync", {**TASK_ARGS, "session_id": 3}),
        ("state_put", {"actor": "forged", "ns": "local:k", "key": "k", "value": 4}),
    ],
)
def test_reject_invalid_calls(name, args):
    with pytest.raises(ValueError):
        bridge.route(name, args, "dev", "c-parent")
