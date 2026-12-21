"""ACP v1 subset over same-origin JSON-RPC and SSE.

The URI selects a running instance. _meta carries Mosaic task handles, priority
and non-text payloads. The HTTP prompt returns a handle for asynchronous use.
"""

from typing import Literal

import httpx
from pydantic import Field, TypeAdapter, ValidationError

from .protocol import URI, Decision, Name, Payload, Problem, Send, Session, Strict
from .scheduler import ScheduleError


async def route(daemon, method, params):
    if method == "initialize":
        return {
            "protocolVersion": 1,
            "agentCapabilities": {"sessionCapabilities": {"list": {}}},
            "agentInfo": {"name": "mosaic", "version": "0.5.0"},
        }
    if method == "session/list":
        return {
            "sessions": [
                {"sessionId": a["uri"], "title": a["name"], "cwd": "/", "_meta": a}
                for a in await daemon.discover()
            ]
        }
    meta = params.get("_meta", {})
    if not isinstance(meta, dict):
        raise TypeError
    if method == "session/new":
        target = TypeAdapter(URI).validate_python(meta["target"])
        agent = next((a for a in await daemon.discover() if a["uri"] == target), None)
        if not agent:
            raise Problem("AGENT_UNAVAILABLE", "No such running instance")
        return {"sessionId": agent["uri"]}
    target = TypeAdapter(URI).validate_python(params["sessionId"])
    if method == "session/cancel":
        tid = TypeAdapter(Name).validate_python(meta["taskId"])
        job = await daemon.query(tid)
        if job["target"] != target:
            raise Problem("WRONG_TARGET", "Not a task of this session")
        await daemon.query(tid, True)
        return {}
    prompt = params["prompt"]
    if not isinstance(prompt, list) or any(
        part["type"] != "text" or not isinstance(part["text"], str) for part in prompt
    ):
        raise TypeError
    payload = Payload.model_validate(
        meta.get("payload", {"text": "\n".join(p["text"] for p in prompt)})
    )
    local = [a["uri"] for a in daemon.refresh() if a["state"] == "RUNNING"]
    if not local:
        raise Problem("INVALID_SOURCE", "No running local agent")
    source = meta.get("source") or next((u for u in local if u != target), local[0])
    session = await daemon.session(Session(source=source, target=target))
    call = Send(
        session_id=session["session_id"],
        payload=payload,
        blocking=False,
        priority=meta.get("priority", 1),
        timeout_ms=meta.get("timeout_ms", 120000),
    )
    row = await daemon.send(call)
    return {"taskId": row["task_id"], "contextId": row["session_id"]}


async def handle(daemon, body):
    rid = body.get("id")
    envelope = {"id": rid, "jsonrpc": "2.0"}

    def error(code, message, name="INVALID_REQUEST"):
        return dict(envelope, error={"code": code, "message": message, "data": {"code": name}})

    method = body.get("method")
    if body.get("jsonrpc") != "2.0" or not isinstance(method, str):
        return error(-32600, "Invalid request")
    if method not in {
        "initialize",
        "session/list",
        "session/new",
        "session/prompt",
        "session/cancel",
    }:
        return error(-32601, "Unknown method")
    try:
        if not isinstance(body.get("params", {}), dict):
            raise TypeError
        result = await route(daemon, method, body.get("params", {}))
        return dict(envelope, result=result)
    except (ValueError, TypeError, KeyError, ValidationError):
        return error(-32602, "Invalid parameters", "INVALID_PARAMS")
    except (Problem, ScheduleError) as exc:
        return error(-32000, str(exc), exc.code)


class PermissionChoice(Strict):
    outcome: Literal["selected"]
    optionId: Literal["allow_once", "reject_once"]


class PermissionContext(Strict):
    taskId: Name


class PermissionResult(Strict):
    outcome: PermissionChoice
    meta: PermissionContext = Field(alias="_meta")


class PermissionResponse(Strict):
    jsonrpc: Literal["2.0"]
    id: Name
    result: PermissionResult


async def permission(daemon, body, authorization):
    """Resolve a single permission request. Bind both the task and prompt ID."""
    try:
        reply = PermissionResponse.model_validate(body)
    except ValidationError as exc:
        raise Problem("INVALID_DECISION", "Expected a permission choice and task ID") from exc
    tid = reply.result.meta.taskId
    choice = Decision(
        approval_id=reply.id, actor="acp", approve=reply.result.outcome.optionId == "allow_once"
    )
    if tid.startswith("l-"):
        daemon.decide(tid, choice)
    else:
        daemon.online()
        try:
            response = await daemon.client.post(
                f"/v1/approvals/{tid}",
                json=choice.model_dump(),
                headers={"Authorization": authorization},
                timeout=5,
            )
        except httpx.HTTPError as exc:
            raise Problem("OFFLINE", "Core connection failed") from exc
        if response.is_error:
            raise Problem(
                response.json().get("code", "CORE_ERROR"), "Core rejected the permission response"
            )
    return {"ok": True}
