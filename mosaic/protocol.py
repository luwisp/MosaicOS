"""Mosaic extensions over A2A 0.3 JSON-RPC. The wire types come from a2a-sdk."""

from typing import Annotated, Literal
from uuid import uuid4

from a2a import types as a2a
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StringConstraints,
    model_validator,
)

Name = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,63}$")]
Arg = Annotated[str, StringConstraints(max_length=4096, pattern=r"^[^\x00]*$")]
URI = Annotated[
    str, StringConstraints(max_length=256, pattern=r"^mosaic://[\w.-]+/@?[\w.-]+(#[\w.-]+)?$")
]
FINAL = {"completed", "failed", "canceled", "rejected"}


class Problem(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


StateName = Annotated[str, StringConstraints(min_length=1, max_length=160, pattern=r"^[\w:.-]+$")]
Scope = Literal["session", "persistent"]
Priority = Annotated[int, Field(ge=0, le=2, strict=True)]


class StatePut(Strict):
    value: JsonValue
    actor: str = Field(min_length=1, max_length=256)
    expected_version: int | None = Field(None, ge=0, strict=True)


class Checkpoint(Strict):
    step: int = Field(ge=0, strict=True)
    state: JsonValue = Field(validation_alias=AliasChoices("state", "state_json"))
    attempt: int | None = Field(None, ge=1)


class MemoryPut(Strict):
    content: str = Field(max_length=65536)
    tags: list[Annotated[str, StringConstraints(min_length=1, max_length=128)]] = Field(
        default_factory=list, max_length=64
    )


EnvVarName = Annotated[str, StringConstraints(pattern=r"^[A-Z_][A-Z_0-9]*$")]
RESERVED_ENV = {
    "MOSAIC_ADMIN_TOKEN",
    "PATH",
    "HOME",
    "BASH_ENV",
    "ENV",
    "NODE_OPTIONS",
    "SHELLOPTS",
}


class AgentSpec(Strict):
    name: Name
    kind: Literal["mock", "cli", "codex", "dsh", "llm", "opencode", "claude"] = "mock"
    tags: list[Name] = Field(default_factory=list, max_length=32)
    description: str | None = Field(None, max_length=512)
    model: str | None = Field(None, max_length=128)
    base_url: str | None = Field(None, max_length=256)
    api_key_env: EnvVarName | None = None
    system_prompt: str | None = Field(None, max_length=4096)

    workdir: str | None = Field(None, min_length=1)
    env_allowlist: list[EnvVarName] = Field(default_factory=list, max_length=64)

    @model_validator(mode="after")
    def safe_env(self):
        keys = list(self.env_allowlist)
        if self.api_key_env:
            keys.append(self.api_key_env)
        for key in keys:
            if key in RESERVED_ENV or key.startswith(("LD_", "PYTHON", "DYLD_")):
                raise ValueError(f"Reserved environment variable: {key}")
            if (key.startswith("CODEX_") and self.kind != "codex") or (
                key.startswith("DEEPSEEK_") and self.kind not in {"dsh", "llm"}
            ):
                raise ValueError("Credential belongs to a different adapter")
        return self


class AgentUpdate(Strict):
    kind: Literal["mock", "cli", "codex", "dsh", "llm", "opencode", "claude"] | None = None
    tags: list[Name] | None = Field(None, max_length=32)
    description: str | None = Field(None, max_length=512)
    model: str | None = Field(None, max_length=128)
    base_url: str | None = Field(None, max_length=256)
    api_key_env: EnvVarName | None = None
    system_prompt: str | None = Field(None, max_length=4096)
    workdir: str | None = Field(None, min_length=1)
    env_allowlist: list[EnvVarName] | None = Field(None, max_length=64)


class Payload(Strict):
    text: str | None = Field(None, max_length=16384)
    argv: list[Arg] | None = Field(None, min_length=1, max_length=64)
    delay_ms: int = Field(0, ge=0, le=300_000)
    steps: (
        Annotated[int, Field(ge=1, le=1000, strict=True)]
        | Annotated[
            list[Annotated[str, StringConstraints(max_length=16384)]],
            Field(min_length=1, max_length=1000),
        ]
        | None
    ) = None
    fault: Literal["crash", "hang", "spawn"] | None = None
    forward: list[URI] = Field(default_factory=list, max_length=32)
    forward_async: bool = False

    @model_validator(mode="after")
    def check(self):
        if isinstance(self.steps, list) and self.text is None and self.argv is None:
            self.text = ""
        if (self.text is None) == (self.argv is None):
            raise ValueError("Provide either text or argv")
        if self.argv and (
            not self.argv[0]
            or self.steps
            or self.delay_ms
            or self.fault
            or self.forward
            or self.forward_async
        ):
            raise ValueError("CLI jobs accept only a non-empty argv")
        return self

    def body(self):
        return self.model_dump(exclude_none=True, exclude_defaults=True)


class Session(Strict):
    source: URI
    target: URI
    ttl: float = Field(300, gt=0, le=86400)
    max_turns: int = Field(32, ge=1, le=10000)


class Send(Strict):
    session_id: Name
    payload: Payload
    timeout_ms: int = Field(30000, ge=1, le=600_000)
    message_id: str = Field(default_factory=lambda: uuid4().hex, min_length=1, max_length=128)
    blocking: bool = True
    parent_id: Name | None = None
    origin_task_id: Name | None = None
    priority: Priority = 1


class Trigger(Strict):
    kind: Literal["timer", "dependency"]
    session_id: Name
    payload: Payload
    priority: Priority = 2
    interval_s: float | None = Field(None, gt=0)
    next_run_at: float | None = Field(None, ge=0)
    after_task_id: Name | None = None
    on_state: Literal["completed", "failed", "canceled", "rejected"] = "completed"

    @model_validator(mode="after")
    def valid(self):
        if self.kind == "timer":
            if self.interval_s is None or self.after_task_id is not None:
                raise ValueError("Timers require interval_s and no dependency")
        elif not self.after_task_id or self.interval_s is not None or self.next_run_at is not None:
            raise ValueError("Dependencies require after_task_id and no timer")
        return self


class Decision(Strict):
    approve: bool = Field(strict=True)
    actor: Name = "operator"
    approval_id: Name | None = None


def node_of(uri: str) -> str:
    return uri.split("/")[2]


def name_of(uri: str) -> str:
    return uri.split("/")[3].split("#")[0]


def dump(obj: BaseModel):
    return obj.model_dump(mode="json", by_alias=True, exclude_none=True)


def card(url: str, node: str, spec: AgentSpec) -> dict:
    default_desc = {
        "mock": "Mock text and fault injection",
        "cli": "Policy-gated argv execution",
        "codex": "Codex CLI with Mosaic MCP",
        "opencode": "OpenCode with Mosaic MCP",
        "claude": "Claude Code with Mosaic MCP",
        "dsh": "DeepSeek Harness or controlled PTY",
        "llm": f"OpenAI-compatible LLM ({spec.model or 'default'})",
    }[spec.kind]
    desc = (spec.description or "").strip() or default_desc
    return dump(
        a2a.AgentCard(
            name=spec.name,
            description=desc,
            version="0.3.0",
            url=f"{url}/a2a/{node}/{spec.name}",
            capabilities=a2a.AgentCapabilities(streaming=False),
            defaultInputModes=["application/json", "text/plain"]
            if spec.kind != "cli"
            else ["application/json"],
            defaultOutputModes=["application/json"],
            skills=[a2a.AgentSkill(id=spec.kind, name=spec.kind, description=desc, tags=spec.tags)],
            securitySchemes={"token": {"type": "http", "scheme": "bearer"}},
            security=[{"token": []}],
        )
    )


def rpc_send(call: Send) -> dict:
    message = a2a.Message(
        role=a2a.Role.user,
        messageId=call.message_id,
        contextId=call.session_id,
        parts=[a2a.Part(root=a2a.DataPart(data=call.payload.body()))],
    )
    return dump(
        a2a.SendMessageRequest(
            id=call.message_id,
            params=a2a.MessageSendParams(
                message=message,
                configuration=a2a.MessageSendConfiguration(blocking=call.blocking),
                metadata={
                    "timeout_ms": call.timeout_ms,
                    "parent_id": call.parent_id,
                    **({"origin_task_id": call.origin_task_id} if call.origin_task_id else {}),
                    "priority": call.priority,
                },
            ),
        )
    )


def decode_send(params: a2a.MessageSendParams, session_id: str) -> Send:
    msg = params.message
    if msg.role != a2a.Role.user or len(msg.parts) != 1 or msg.task_id:
        raise Problem("INVALID_MESSAGE", "Expected one user text or data part, without taskId")
    part = msg.parts[0].root
    if isinstance(part, a2a.TextPart):
        payload = {"text": part.text}
    elif isinstance(part, a2a.DataPart):
        payload = part.data
    else:
        raise Problem("INVALID_MESSAGE", "File parts are unsupported")
    meta = params.metadata or {}
    return Send(
        session_id=session_id,
        message_id=msg.message_id,
        payload=payload,
        timeout_ms=meta.get("timeout_ms", 30000),
        parent_id=meta.get("parent_id"),
        origin_task_id=meta.get("origin_task_id"),
        priority=meta.get("priority", 1),
        blocking=not params.configuration or params.configuration.blocking is not False,
    )


def rpc_query(tid: str, cancel=False) -> dict:
    model = a2a.CancelTaskRequest if cancel else a2a.GetTaskRequest
    return dump(model(id=uuid4().hex, params={"id": tid}))


def task_wire(row: dict) -> dict:
    meta = {k: v for k, v in row.items() if k not in {"task_id", "session_id", "state", "result"}}
    state = row["state"]
    if state == "paused":
        meta["mosaic_state"] = "paused"
        state = "input-required"
    task = a2a.Task(
        id=row["task_id"],
        contextId=row["session_id"],
        metadata=meta,
        status=a2a.TaskStatus(state=a2a.TaskState(state)),
    )
    if row.get("result") is not None:
        task.artifacts = [
            a2a.Artifact(
                artifactId=task.id, parts=[a2a.Part(root=a2a.DataPart(data=row["result"]))]
            )
        ]
    return dump(task)


def read_task(data: dict | a2a.Task) -> dict:
    task = a2a.Task.model_validate(data)
    row = dict(
        task.metadata or {},
        task_id=task.id,
        session_id=task.context_id,
        state=task.status.state.value,
    )
    if row.pop("mosaic_state", None) == "paused":
        row["state"] = "paused"
    if task.artifacts:
        parts = task.artifacts[0].parts
        if not parts or not isinstance(parts[0].root, a2a.DataPart):
            raise Problem("INVALID_RESULT", "Expected one A2A DataPart")
        row["result"] = parts[0].root.data
    return row
