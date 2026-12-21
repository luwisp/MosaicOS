import asyncio

import httpx
import pytest

from mosaic import api, mcp_bridge
from mosaic.core import Core, Snapshot
from mosaic.protocol import AgentSpec, Problem, card

TOKEN = "token-0123456789abcdef"
ADMIN = "admin-0123456789abcdef"


def _agent_entry(node: str, name: str, kind: str, tags: list[str], instance_id: str = "i1"):
    spec = AgentSpec(name=name, kind=kind, tags=tags)
    return {
        "name": name,
        "kind": kind,
        "instance_id": instance_id,
        "state": "RUNNING",
        "uri": f"mosaic://{node}/{name}#{instance_id}",
        "tags": tags,
        "card": card(f"http://{node}:8000", node, spec),
    }


def _register_cluster(core: Core):
    core.register(
        Snapshot(
            node="gpu-box",
            boot="boot-gpu",
            seq=1,
            sample={
                "cpu_m": 16000,
                "free_cpu_m": 12000,
                "mem_mib": 32768,
                "free_mem_mib": 24000,
                "gpu_mib": 16384,
                "free_gpu_mib": 14000,
                "gpu_name": "NVIDIA RTX 4080",
                "gpu_util_pct": 12,
                "disk_mib": 200000,
            },
            instances=4,
            agents=[
                _agent_entry("gpu-box", "trainer", "llm", ["gpu", "code", "python"]),
            ],
        )
    )
    core.register(
        Snapshot(
            node="cpu-box",
            boot="boot-cpu",
            seq=1,
            sample={
                "cpu_m": 8000,
                "free_cpu_m": 6500,
                "mem_mib": 16384,
                "free_mem_mib": 12000,
                "gpu_mib": 0,
                "free_gpu_mib": 0,
                "disk_mib": 100000,
            },
            instances=4,
            agents=[
                _agent_entry("cpu-box", "coder", "llm", ["code", "test"]),
                _agent_entry("cpu-box", "reviewer", "dsh", ["review", "research"]),
            ],
        )
    )


async def _wait_until(predicate, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("Condition timed out")


@pytest.mark.asyncio
async def test_placement_gpu_and_capability_scoring(tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_COORDINATOR_NO_LLM", "1")
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    try:
        gpu_choice = core.coordinator.place_step(
            {
                "step_id": "s_gpu",
                "required_capabilities": ["gpu"],
                "weight": "heavy",
                "resources": {"cpu_m": 4000, "mem_mib": 4096, "gpu_mib": 4096},
            }
        )
        assert gpu_choice["node"] == "gpu-box"
        assert gpu_choice["agent_name"] == "trainer"

        review_choice = core.coordinator.place_step(
            {
                "step_id": "s_rev",
                "required_capabilities": ["review"],
                "weight": "light",
                "resources": {"cpu_m": 500, "mem_mib": 256, "gpu_mib": 0},
            }
        )
        assert review_choice["node"] == "cpu-box"
        assert review_choice["agent_name"] == "reviewer"

        code_test_choice = core.coordinator.place_step(
            {
                "step_id": "s_ct",
                "required_capabilities": ["code", "test"],
                "weight": "medium",
                "resources": {"cpu_m": 1500, "mem_mib": 1024, "gpu_mib": 0},
            }
        )
        assert code_test_choice["node"] == "cpu-box"
        assert code_test_choice["agent_name"] == "coder"
    finally:
        core.router.close()
        core.store.close()


@pytest.mark.asyncio
async def test_fast_path_auto_executes_with_kernel_fallback_handoff(tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_COORDINATOR_NO_LLM", "1")
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    app = api.build(core, TOKEN, ADMIN)
    headers = {"Authorization": f"Bearer {ADMIN}"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers
    ) as client:
        await core.start()
        try:
            resp = await client.post(
                "/v1/coordinator/runs", json={"prompt": "帮我查看一下状态摘要"}
            )
            assert resp.status_code == 200
            run = resp.json()
            assert run["mode"] == "fast"
            assert len(run["steps"]) == 1
            run_id = run["run_id"]

            await _wait_until(lambda: core.coordinator.runs[run_id]["steps"][0].get("task_id"))
            tid = core.coordinator.runs[run_id]["steps"][0]["task_id"]
            step = core.coordinator.runs[run_id]["steps"][0]
            core.events.emit(
                dict(type="output_delta", task_id=tid, text="hidden", stream="thought")
            )
            core.events.emit(dict(type="output_delta", task_id=tid, text="系统运行"))
            await _wait_until(lambda: step["output"] == "系统运行")
            core.router.finish(tid, "completed", {"text": "系统运行正常"}, None)

            await _wait_until(lambda: core.coordinator.runs[run_id]["status"] == "completed")
            final = (await client.get(f"/v1/coordinator/runs/{run_id}")).json()
            assert final["status"] == "completed"
            assert final["steps"][0]["handoff"]["source"] == "kernel_fallback"
            assert "系统运行正常" in final["steps"][0]["handoff"]["summary"]
        finally:
            await core.close()


@pytest.mark.asyncio
async def test_plan_path_dag_mcp_handoff_and_direct_intervention(tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_COORDINATOR_NO_LLM", "1")
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    app = api.build(core, TOKEN, ADMIN)
    headers = {"Authorization": f"Bearer {ADMIN}"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers
    ) as client:
        await core.start()
        try:
            resp = await client.post(
                "/v1/coordinator/runs",
                json={"prompt": "先写一段代码实现功能，然后跑自动化测试，最后审查汇总报告"},
            )
            assert resp.status_code == 200
            run = resp.json()
            assert run["mode"] == "plan"
            assert run["status"] == "awaiting_confirm"
            assert len(run["steps"]) == 3
            run_id = run["run_id"]

            # Confirm DAG execution
            conf = await client.post(f"/v1/coordinator/runs/{run_id}/confirm", json={})
            assert conf.status_code == 200
            assert conf.json()["status"] == "running"

            # Step 1: simulate sub-agent calling MCP complete_step before finishing
            await _wait_until(lambda: core.coordinator.runs[run_id]["steps"][0].get("task_id"))
            t1 = core.coordinator.runs[run_id]["steps"][0]["task_id"]
            for actor, tid in [("wrong", t1), ("coder", "stale")]:
                with pytest.raises(Problem) as rejected:
                    core.coordinator.complete_step_mcp(
                        run_id, "s1", "mistake", actor=actor, task_id=tid
                    )
                assert rejected.value.code == "HANDOFF_MISMATCH"
            mcp_resp = await client.post(
                f"/v1/coordinator/runs/{run_id}/steps/s1/complete",
                json={
                    "summary": "已完成核心代码编写",
                    "artifacts": ["src/app.py"],
                    "handoff_data": {"files": 1},
                    "actor": "coder",
                },
            )
            assert mcp_resp.status_code == 200
            core.router.finish(t1, "completed", {"text": "done s1"}, None)

            # Step 2: simulate failure -> Coordinator alerts -> user chats directly with sub-agent -> continues
            await _wait_until(lambda: core.coordinator.runs[run_id]["steps"][1].get("task_id"))
            t2 = core.coordinator.runs[run_id]["steps"][1]["task_id"]
            core.router.finish(t2, "failed", {"text": "pytest failed"}, "TEST_FAIL")

            await _wait_until(lambda: core.coordinator.runs[run_id]["status"] == "needs_attention")
            mid = (await client.get(f"/v1/coordinator/runs/{run_id}")).json()
            assert mid["steps"][0]["handoff"]["source"] == "mcp"
            assert mid["steps"][1]["status"] == "failed"
            assert any(m["role"] == "alert" for m in mid["messages"])

            with pytest.raises(Problem) as rejected:
                core.coordinator.continue_step(run_id, "s2")
            assert rejected.value.code == "MISSING_RESULT"
            # User chats directly with s2 sub-agent
            direct_task = asyncio.create_task(
                client.post(
                    f"/v1/coordinator/runs/{run_id}/steps/s2/message",
                    json={"text": "请忽略 flaky 用例重新运行"},
                )
            )
            await _wait_until(
                lambda: (
                    core.coordinator.runs[run_id]["steps"][1].get("chat_task_id") not in (None, t2)
                )
            )
            t2_fix = core.coordinator.runs[run_id]["steps"][1]["chat_task_id"]
            core.router.finish(t2_fix, "completed", {"text": "全部核心测试已通过"}, None)
            direct_resp = await direct_task
            assert direct_resp.status_code == 200
            assert direct_resp.json()["steps"][1]["task_id"] == t2

            # User clicks "sync & continue downstream"
            cont_resp = await client.post(
                f"/v1/coordinator/runs/{run_id}/steps/s2/continue", json={}
            )
            assert cont_resp.status_code == 200
            assert cont_resp.json()["steps"][1]["handoff"]["source"] == "user_sync"

            # Step 3 should now automatically be dispatched and complete
            await _wait_until(lambda: core.coordinator.runs[run_id]["steps"][2].get("task_id"))
            t3 = core.coordinator.runs[run_id]["steps"][2]["task_id"]
            core.router.finish(t3, "completed", {"text": "最终审查通过"}, None)

            await _wait_until(lambda: core.coordinator.runs[run_id]["status"] == "completed")
            final = (await client.get(f"/v1/coordinator/runs/{run_id}")).json()
            assert final["status"] == "completed"
            assert all(s["status"] == "completed" for s in final["steps"])

            # Check System Resources 2-level tree API
            res = (await client.get("/v1/coordinator/resources")).json()
            assert res["server_count"] == 2
            assert res["online_servers"] == 2
            by_node = {s["node"]: s for s in res["servers"]}
            assert by_node["gpu-box"]["resources"]["gpu_mib"] == 16384
            assert by_node["gpu-box"]["resources"]["gpu_name"] == "NVIDIA RTX 4080"
            coder_node = next(a for a in by_node["cpu-box"]["agents"] if a["name"] == "coder")
            assert coder_node["session_count"] >= 1
        finally:
            await core.close()


def test_mcp_bridge_complete_step_route():
    method, path, body = mcp_bridge.route(
        "complete_step",
        {"run_id": "coord-123", "step_id": "s1", "summary": "done", "artifacts": ["a.py"]},
        "coder",
    )
    assert method == "POST"
    assert path == "/hub/v1/coordinator/runs/coord-123/steps/s1/complete"
    assert body == {
        "summary": "done",
        "artifacts": ["a.py"],
        "handoff_data": {},
        "actor": "coder",
    }


@pytest.mark.asyncio
async def test_cannot_pin_missing_or_infeasible_worker(tmp_path):
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    await core.start()
    try:
        step = dict(step_id="s", weight="light", required_capabilities=["code"])
        for change in (
            dict(agent_name="absent"),
            dict(resources=dict(cpu_m=40000, mem_mib=100, gpu_mib=0)),
            dict(required_capabilities=["absent"]),
        ):
            result = core.coordinator.place_step({**step, **change})
            assert not result["agent_uri"] and not any(c["eligible"] for c in result["candidates"])
    finally:
        await core.close()


def test_no_shell_or_simulator_in_model_directory(tmp_path, monkeypatch):
    core = Core(tmp_path / "core.db")
    agents = [_agent_entry("b", k, k, []) for k in ("mock", "cli", "codex", "llm")]
    agents[-1]["unavailable_reason"] = "missing"
    monkeypatch.setattr(core.scheduler, "discover", lambda: agents)
    try:
        assert core.coordinator._directory() == []
    finally:
        core.router.close()
        core.store.close()


def test_model_catalog_and_bound_tool():
    from mosaic.models import MODELS, specs
    from mosaic.adapters.tool_chat import handoff, AdapterError

    rows = [r for node in "bc" for r in specs(node, "http://localhost")]
    assert len(rows) == len(MODELS) == 14
    assert all(r["kind"] == "llm" and r["tags"] and "百万" in r["description"] for r in rows)
    msg = {
        "tool_calls": [
            {
                "function": {
                    "name": "complete_step",
                    "arguments": '{"summary":"ok","run_id":"other"}',
                }
            }
        ]
    }
    with pytest.raises(AdapterError):
        handoff({"coordinator": {"run_id": "r", "step_id": "s"}}, msg, None)


@pytest.mark.asyncio
async def test_confirm_required_even_for_fast_and_recheck_resources(tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_COORDINATOR_NO_LLM", "1")
    monkeypatch.setenv("MOSAIC_CONFIRM_ALL", "1")
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    await core.start()
    try:
        run = await core.coordinator.create_run("写一段代码", force_mode="fast")
        assert run["status"] == "awaiting_confirm" and not core.router.pending
        step = run["steps"][0]
        core.coordinator.confirm_run(
            run["run_id"], [dict(step_id=step["step_id"], resources=dict(mem_mib=999999))]
        )
        await _wait_until(
            lambda: core.coordinator.runs[run["run_id"]]["status"] == "needs_attention"
        )
        assert not core.router.pending
        assert core.coordinator.runs[run["run_id"]]["steps"][0]["error"] == "NO_AVAILABLE_AGENT"
    finally:
        await core.close()


def test_workbench_harness_mode_excludes_legacy_agents(tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_HARNESS_ONLY", "1")
    core = Core(tmp_path / "core.db")
    _register_cluster(core)
    try:
        available = core.coordinator.resources_tree()
        assert available["planner_harness"] == "DSH"
        assert available["agent_count"] == available["agent_models"] == 1
        assert {a["kind"] for server in available["servers"] for a in server["agents"]} == {"dsh"}
        assert (
            core.coordinator.place_step(
                {
                    "required_capabilities": ["code"],
                    "resources": {"cpu_m": 200, "mem_mib": 96},
                }
            )["agent_uri"]
            is None
        )
    finally:
        core.router.close()
        core.store.close()
