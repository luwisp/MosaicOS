"""Tests for dynamic Agent CRUD (Daemon + Core) and OpenAI-compatible LlmAdapter."""

import asyncio
import http.server
import json
import threading

import httpx
import pytest
import uvicorn

from mosaic.api import build
from mosaic.core import Core
from mosaic.daemon import Daemon
from mosaic.protocol import AgentSpec, AgentUpdate

TOKEN = "test-mosaic-token-123456"
ADMIN = "test-mosaic-admin-123456"


class _FakeOpenAIHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        msgs = body.get("messages") or []
        user_text = msgs[-1]["content"] if msgs else ""
        sys_text = msgs[0]["content"] if len(msgs) > 1 and msgs[0]["role"] == "system" else ""
        reply = {
            "id": "chatcmpl-test",
            "model": body.get("model", "fake-model"),
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": f"[{body.get('model')}|{sys_text}] echo: {user_text}",
                    },
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 5, "completion_tokens": 7, "total_tokens": 12},
        }
        raw = json.dumps(reply).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@pytest.fixture
def fake_openai_url():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FakeOpenAIHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}/v1"
    finally:
        server.shutdown()
        server.server_close()


async def test_daemon_agent_crud_and_llm_execution(tmp_path, fake_openai_url):
    daemon = Daemon(
        "localnode",
        [AgentSpec(name="seed", kind="mock", tags=["general"])],
        tmp_path,
        "http://127.0.0.1:18101",
        TOKEN,
    )
    await daemon.start()
    try:
        # Add an llm agent dynamically
        added = await daemon.add_agent(
            AgentSpec(
                name="fastllm",
                kind="llm",
                tags=["coding", "fast"],
                description="Fast local coding model",
                model="qwen2.5-coder:7b",
                base_url=fake_openai_url,
                system_prompt="be concise",
            )
        )
        assert added["name"] == "fastllm"
        assert added["kind"] == "llm"
        assert added["state"] == "RUNNING"
        assert added["description"] == "Fast local coding model"
        assert (tmp_path / "agents.json").is_file()

        # Execute a real task on the llm agent via pool
        res = await daemon.pool.run("fastllm", {"text": "hello world"})
        assert res["text"] == "[qwen2.5-coder:7b|be concise] echo: hello world"
        assert res.get("model") == "qwen2.5-coder:7b"

        # Metadata-only update should not restart worker
        old_pid = added["pid"]
        updated = await daemon.update_agent(
            "fastllm",
            AgentUpdate(description="Updated description", tags=["coding", "review"]),
        )
        assert updated["pid"] == old_pid
        assert updated["description"] == "Updated description"
        assert "review" in updated["tags"]

        # Model change should restart worker with new config
        updated2 = await daemon.update_agent(
            "fastllm",
            AgentUpdate(model="gemini-2.5-flash"),
        )
        assert updated2["pid"] != old_pid
        res2 = await daemon.pool.run("fastllm", {"text": "ping"})
        assert res2["text"] == "[gemini-2.5-flash|be concise] echo: ping"

        # Remove agent
        removed = await daemon.remove_agent("fastllm")
        assert removed == {"name": "fastllm", "removed": True}
        assert "fastllm" not in daemon.specs
    finally:
        await daemon.close()


async def test_core_remote_agent_manage_over_pull(tmp_path):
    core = Core(tmp_path / "core.db")
    core_app = build(core, TOKEN, ADMIN)
    core_cfg = uvicorn.Config(core_app, host="127.0.0.1", port=0, log_level="error")
    core_srv = uvicorn.Server(core_cfg)
    core_task = asyncio.create_task(core_srv.serve())
    while not core_srv.started:
        await asyncio.sleep(0.05)
    core_port = core_srv.servers[0].sockets[0].getsockname()[1]
    core_url = f"http://127.0.0.1:{core_port}"

    daemon = Daemon(
        "edge",
        [AgentSpec(name="alpha", kind="mock", tags=["init"])],
        tmp_path / "edge",
        "http://127.0.0.1:18102",
        TOKEN,
        core=core_url,
        heartbeat=0.5,
    )
    await daemon.start()
    try:
        await asyncio.wait_for(daemon.connected.wait(), timeout=5)
        async with httpx.AsyncClient(
            base_url=core_url,
            headers={"Authorization": f"Bearer {ADMIN}"},
            trust_env=False,
        ) as client:
            r = await client.post(
                "/v1/nodes/edge/agents",
                json={
                    "name": "beta",
                    "kind": "mock",
                    "tags": ["qa"],
                    "description": "QA specialist",
                },
            )
            assert r.status_code == 200, r.text
            assert r.json()["name"] == "beta"
            assert r.json()["description"] == "QA specialist"

            r2 = await client.patch(
                "/v1/nodes/edge/agents/beta",
                json={"description": "Senior QA", "tags": ["qa", "fast"]},
            )
            assert r2.status_code == 200, r2.text
            assert r2.json()["description"] == "Senior QA"

            await asyncio.sleep(0.3)
            topo = (await client.get("/v1/status")).json()
            edge_agents = {a["name"]: a for a in topo["nodes"][0]["agents"]}
            assert "beta" in edge_agents
            assert edge_agents["beta"]["description"] == "Senior QA"

            r3 = await client.delete("/v1/nodes/edge/agents/beta")
            assert r3.status_code == 200, r3.text
            assert r3.json()["removed"] is True
    finally:
        await daemon.close()
        core_srv.should_exit = True
        await core_task
