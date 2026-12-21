"""HTTP endpoints for the Central Coordinator workbench and System Resources tree."""

from typing import Literal

from fastapi import Query, Request
from pydantic import Field

from .protocol import Name, Strict


class CreateRunReq(Strict):
    prompt: str = Field(min_length=1, max_length=32768)
    force_mode: Literal["fast", "plan"] | None = None


class StepPatch(Strict):
    step_id: Name
    title: str | None = Field(default=None, max_length=256)
    instruction: str | None = Field(default=None, max_length=16384)
    required_capabilities: list[str] | None = None
    weight: Literal["light", "medium", "heavy"] | None = None
    resources: dict | None = None
    assigned_agent: str | None = None


class ConfirmRunReq(Strict):
    steps: list[StepPatch] | None = None


class ChatMessageReq(Strict):
    text: str = Field(min_length=1, max_length=16384)


class ContinueStepReq(Strict):
    summary: str | None = Field(default=None, max_length=16384)


class CompleteStepReq(Strict):
    task_id: Name | None = None
    summary: str = Field(min_length=1, max_length=16384)
    artifacts: list[str] = Field(default_factory=list)
    handoff_data: dict = Field(default_factory=dict)
    actor: str | None = None


def install(app, core):
    @app.get("/v1/coordinator/runs")
    async def list_coordinator_runs(limit: int = Query(30, ge=1, le=200)):
        return {"runs": core.coordinator.list_runs(limit)}

    @app.post("/v1/coordinator/runs")
    async def create_coordinator_run(body: CreateRunReq):
        return await core.coordinator.create_run(body.prompt, force_mode=body.force_mode)

    @app.get("/v1/coordinator/runs/{run_id}")
    async def get_coordinator_run(run_id: Name):
        return core.coordinator.get_run(run_id)

    @app.post("/v1/coordinator/runs/{run_id}/confirm")
    async def confirm_coordinator_run(run_id: Name, body: ConfirmRunReq | None = None):
        steps = [s.model_dump() for s in body.steps] if body and body.steps else None
        return core.coordinator.confirm_run(run_id, steps_override=steps)

    @app.post("/v1/coordinator/runs/{run_id}/cancel")
    async def cancel_coordinator_run(run_id: Name):
        return core.coordinator.cancel_run(run_id)

    @app.post("/v1/coordinator/runs/{run_id}/message")
    async def message_coordinator(run_id: Name, body: ChatMessageReq):
        return await core.coordinator.message_coordinator(run_id, body.text)

    @app.post("/v1/coordinator/runs/{run_id}/steps/{step_id}/message")
    async def message_step_agent(run_id: Name, step_id: Name, body: ChatMessageReq):
        return await core.coordinator.message_step_agent(run_id, step_id, body.text)

    @app.post("/v1/coordinator/runs/{run_id}/steps/{step_id}/continue")
    async def continue_step(run_id: Name, step_id: Name, body: ContinueStepReq | None = None):
        return core.coordinator.continue_step(run_id, step_id, body.summary if body else None)

    @app.post("/v1/coordinator/runs/{run_id}/steps/{step_id}/complete")
    async def complete_step(run_id: Name, step_id: Name, body: CompleteStepReq, request: Request):
        if not request.state.privileged and not body.task_id:
            from .protocol import Problem

            raise Problem("HANDOFF_MISMATCH", "交接需要当前任务标识")
        return core.coordinator.complete_step_mcp(
            run_id,
            step_id,
            body.summary,
            artifacts=body.artifacts,
            handoff_data=body.handoff_data,
            actor=body.actor,
            task_id=body.task_id,
        )

    @app.get("/v1/coordinator/resources")
    async def coordinator_resources():
        return core.coordinator.resources_tree()
