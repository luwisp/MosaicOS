"""Mosaic MCP stdio server. Only the supervising worker needs a daemon token."""

import http.client
import json
import os
import socket
import sys
from urllib.parse import quote, urlencode, urlsplit

MAX_REQUEST = 256 * 1024
MAX_REPLY = 2 * 1024 * 1024

_STRING = {"type": "string"}
_INT = {"type": "integer"}
_MEMORY = {"scope": {"enum": ["session", "persistent"], "type": "string"}, "owner": _STRING}
_STATE = {"ns": _STRING, "key": _STRING}
_SEND = {
    "session_id": _STRING,
    "payload": {
        "type": "object",
        "description": "Use text for model/mock agents, argv for CLI agents. Provide only one.",
        "properties": {"text": _STRING, "argv": {"type": "array", "items": _STRING}},
        "additionalProperties": False,
    },
    "timeout_ms": _INT,
    "priority": {"type": "integer", "minimum": 0, "maximum": 2},
    "message_id": _STRING,
}


def _tool(description, properties, *required):
    return {
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": list(required),
            "additionalProperties": False,
        },
    }


TOOLS = {
    "discover": _tool("List Mosaic agents and their URIs.", {"capability": _STRING}),
    "create_session": _tool(
        "Start a bounded session targeting a mosaic://node/agent URI. Source is automatic.",
        {"target": _STRING, "ttl": {"type": "number"}, "max_turns": _INT},
        "target",
    ),
    "send_sync": _tool("Submit a task and wait for its result.", _SEND, "session_id", "payload"),
    "send_async": _tool("Submit a task and return its ID.", _SEND, "session_id", "payload"),
    "poll_task": _tool("Get task status and result.", {"task_id": _STRING}, "task_id"),
    "cancel_task": _tool("Cancel an active task.", {"task_id": _STRING}, "task_id"),
    "state_get": _tool("Read a versioned JSON value.", _STATE, "ns", "key"),
    "state_put": _tool(
        "Write JSON, optionally using CAS (expected_version=0 for create only).",
        {**_STATE, "value": {}, "expected_version": _INT},
        "ns",
        "key",
        "value",
    ),
    "memory_put": _tool(
        "Store a session or persistent memory.",
        {
            **_MEMORY,
            "key": _STRING,
            "content": _STRING,
            "tags": {"type": "array", "items": _STRING},
        },
        "scope",
        "owner",
        "key",
        "content",
    ),
    "memory_query": _tool(
        "Find memories by keyword or tag.",
        {**_MEMORY, "q": _STRING, "tag": _STRING},
        "scope",
        "owner",
    ),
    "complete_step": _tool(
        "Report structured step completion and handoff data to the Mosaic coordinator for downstream steps.",
        {
            "run_id": _STRING,
            "step_id": _STRING,
            "summary": _STRING,
            "artifacts": {"type": "array", "items": _STRING},
            "handoff_data": {"type": "object"},
        },
        "run_id",
        "step_id",
        "summary",
    ),
}


def validate(name, args, tools=None):
    tools = TOOLS if tools is None else tools
    if not isinstance(name, str) or name not in tools or not isinstance(args, dict):
        raise ValueError("unknown tool or invalid arguments")
    spec = tools[name]["inputSchema"]
    if args.keys() - spec["properties"].keys() or not args.keys() >= set(spec["required"]):
        raise ValueError(f"invalid arguments for {name}")
    for key, value in args.items():
        field = spec["properties"][key]
        expected = field.get("type")
        if (
            (expected == "string" and not isinstance(value, str))
            or (expected == "integer" and type(value) is not int)
            or (expected == "number" and type(value) not in (int, float))
            or (expected == "array" and not isinstance(value, list))
            or (expected == "object" and not isinstance(value, dict))
            or ("enum" in field and value not in field["enum"])
        ):
            raise ValueError(f"invalid argument {key}")
    if name.startswith("send_"):
        payload = args["payload"]
        if payload.keys() not in ({"text"}, {"argv"}):
            raise ValueError("provide exactly one of text or argv")
        if not 1 <= args.get("timeout_ms", 30000) <= 600000:
            raise ValueError("invalid timeout")


def _segment(text):
    if not isinstance(text, str) or not text or text in (".", "..") or "/" in text:
        raise ValueError("invalid path segment")
    return quote(text, safe="")


def route(name, args, agent, parent=None):
    validate(name, args)
    if name in ("discover", "memory_query"):
        path = "discover" if name == "discover" else "memory/query"
        return "GET", f"/v1/{path}" + ("?" + urlencode(args) if args else ""), None
    if name == "create_session":
        return "POST", "/v1/sessions", {"source": f"mosaic://local/{agent}", **args}
    if name.startswith("send_"):
        data = {**args, "blocking": name == "send_sync"}
        if parent:
            same_scope = parent.startswith("l-") == args["session_id"].startswith("l-")
            data["parent_id" if same_scope else "origin_task_id"] = parent
        return "POST", "/v1/send", data
    if name in ("poll_task", "cancel_task"):
        path = "/v1/tasks/" + _segment(args["task_id"])
        if name == "cancel_task":
            return "POST", path + "/cancel", {}
        return "GET", path, None
    if name == "complete_step":
        path = (
            f"/hub/v1/coordinator/runs/{_segment(args['run_id'])}"
            f"/steps/{_segment(args['step_id'])}/complete"
        )
        body = {
            "summary": args["summary"],
            "artifacts": args.get("artifacts", []),
            "handoff_data": args.get("handoff_data", {}),
            "actor": agent,
        }
        if parent:
            body["task_id"] = parent
        return "POST", path, body
    if name.startswith("state_"):
        path = f"/v1/state/{_segment(args['ns'])}/{_segment(args['key'])}"
        if name == "state_get":
            return "GET", path, None
        return "PUT", path, {"actor": agent, **{k: v for k, v in args.items() if k not in _STATE}}
    path = "/v1/memory/" + "/".join(_segment(args[k]) for k in ("scope", "owner", "key"))
    return "PUT", path, {"content": args["content"], "tags": args.get("tags", [])}


def call_tool(name, args, parent=None):
    method, path, body = route(name, args, os.environ["MOSAIC_AGENT"], parent)
    url = urlsplit(os.environ["MOSAIC_URL"])
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ValueError("invalid daemon URL")
    # No proxy or redirects. The destination and identity come from the worker.
    connection = (
        http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    )
    timeout = args.get("timeout_ms", 30000) / 1000 + 5 if name == "send_sync" else 10
    client = connection(url.hostname, url.port, timeout=min(605, timeout))
    try:
        client.request(
            method,
            url.path.rstrip("/") + path,
            None if body is None else json.dumps(body, allow_nan=False),
            {
                "Authorization": "Bearer " + os.environ["MOSAIC_TOKEN"],
                "Content-Type": "application/json",
            },
        )
        response = client.getresponse()
        data = response.read(MAX_REPLY + 1)
        if len(data) > MAX_REPLY:
            raise ValueError("daemon response too large")
        return {"isError": response.status >= 300, "text": data.decode("utf-8", "replace")}
    finally:
        client.close()


def _relay(name, args, tools=None):
    validate(name, args, tools)
    address = os.environ.get("MOSAIC_BRIDGE_SOCKET")
    if not address:
        # Also usable as a standalone MCP server by a trusted local operator.
        return call_tool(name, args, os.environ.get("MOSAIC_PARENT_TASK_ID"))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.connect(address)
        conn.sendall(json.dumps({"tool": name, "args": args}, allow_nan=False).encode() + b"\n")
        conn.shutdown(socket.SHUT_WR)
        with conn.makefile("rb") as reply:
            return json.loads(reply.readline(6 * MAX_REPLY + 1024))


WORKSPACE_TOOLS = {
    "workspace_read": _tool(
        "Read a UTF-8 file in the current session workspace.", {"name": _STRING}, "name"
    ),
    "workspace_write": _tool(
        "Write a UTF-8 file in the current session workspace.",
        {"name": _STRING, "content": _STRING},
        "name",
        "content",
    ),
}
SCOPED_HANDOFF = _tool(
    "Deliver this step to its downstream agent.",
    {"summary": _STRING, "handoff_data": {"type": "object"}},
    "summary",
)


def respond(request):
    if not isinstance(request, dict):
        return {
            "jsonrpc": "2.0",
            "id": None,
            "error": {"code": -32600, "message": "Invalid Request"},
        }
    if "id" not in request:
        return None
    base = {"jsonrpc": "2.0", "id": request["id"]}
    params = request.get("params") or {}
    if not isinstance(params, dict):
        return {**base, "error": {"code": -32602, "message": "Invalid params"}}
    names = os.getenv("MOSAIC_BRIDGE_TOOLS")
    tools = TOOLS
    if names is not None:
        catalog = {**WORKSPACE_TOOLS, "complete_step": SCOPED_HANDOFF}
        tools = {name: catalog[name] for name in names.split(",") if name in catalog}
    match request.get("method"):
        case "initialize":
            version = params.get("protocolVersion")
            result = {
                "protocolVersion": version
                if version in ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
                else "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mosaic", "version": "0.4.0"},
            }
        case "ping":
            result = {}
        case "tools/list":
            result = {"tools": [{"name": k, **v} for k, v in tools.items()]}
        case "tools/call":
            try:
                if params["name"] not in tools:
                    raise ValueError("tool outside scope")
                reply = _relay(params["name"], params.get("arguments", {}), tools)
                result = {
                    "content": [{"type": "text", "text": reply["text"]}],
                    "isError": reply["isError"],
                }
            except (KeyError, ValueError, TypeError, OSError, http.client.HTTPException):
                result = {
                    "content": [
                        {"type": "text", "text": "Invalid tool call or unavailable daemon"}
                    ],
                    "isError": True,
                }
        case _:
            return {**base, "error": {"code": -32601, "message": "Method not found"}}
    return {**base, "result": result}


def main():
    while line := sys.stdin.buffer.readline(MAX_REQUEST + 1):
        try:
            if len(line) > MAX_REQUEST:
                # Discard the complete frame. A valid JSON suffix must never
                # be interpreted as a second, independent tool request.
                while line and not line.endswith(b"\n"):
                    line = sys.stdin.buffer.readline(MAX_REQUEST + 1)
                raise ValueError("request too large")
            response = respond(json.loads(line))
        except ValueError:
            response = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "Parse error"},
            }
        if response:
            print(json.dumps(response, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
