"""Constrained single-turn harness. Only the current step can submit a result."""

import json
import uuid
from mosaic import mcp_bridge
from .base import AdapterError

COMPLETE = {
    "type": "function",
    "function": {
        "name": "complete_step",
        "description": "提交本步骤的完整最终结果。将下游需要的字段放在 handoff_data。",
        "parameters": {
            "type": "object",
            "properties": {
                "summary": {
                    "type": "string",
                    "description": "完整交付内容，包括要求的正文、数据或代码。",
                },
                "handoff_data": {"type": "object", "description": "供下游使用的字段，可为空。"},
            },
            "required": ["summary"],
        },
    },
}


def handoff(request, message, emit):
    meta = request["coordinator"]
    calls = message.get("tool_calls") or []
    if not calls:
        # Keep a plain reply distinguishable from a real tool invocation.
        return None
    try:
        (call,) = calls
        fn = call["function"]
        if fn["name"] != "complete_step":
            raise ValueError
        args = json.loads(fn["arguments"])
        if not isinstance(args, dict) or set(args) - {"summary", "handoff_data"}:
            raise ValueError
        args.update(run_id=meta["run_id"], step_id=meta["step_id"])
        mcp_bridge.validate("complete_step", args)
        if not args["summary"].strip() or len(args["summary"]) > 16384:
            raise ValueError
    except (ValueError, KeyError, TypeError) as e:
        raise AdapterError("INVALID_TOOL_CALL", "Invalid complete_step") from e
    cid = uuid.uuid4().hex
    result = emit(dict(event="tool_call", tool="complete_step", call_id=cid, args=args))
    if not result or not result.get("approved"):
        raise AdapterError((result or {}).get("error") or "TOOL_DENIED", "交接未获批准")
    result = mcp_bridge.call_tool("complete_step", args, request["task_id"])
    emit(
        dict(
            event="tool_notice",
            tool="complete_step",
            call_id=cid,
            status="failed" if result["isError"] else "completed",
        )
    )
    if result["isError"]:
        raise AdapterError("HANDOFF_FAILED", "交接未确认")
    return args["summary"]
