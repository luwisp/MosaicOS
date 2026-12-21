"""Only model-writable fields. Placement and safety steps belong to the compiler."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from .protocol import Name, Problem


class StrictIR(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


Ref = Annotated[str, Field(min_length=1, max_length=80)]
Port = Ref | Annotated[list[Ref], Field(min_length=1, max_length=8)]


class Step(StrictIR):
    id: Name
    tool: Name
    inputs: dict[Name, Port] = Field(alias="in", min_length=1, max_length=8)
    args: dict[Name, str | int] = Field(default_factory=dict, max_length=4)


class Delivery(StrictIR):
    ref: Ref
    mode: Literal["answer", "private", "shared"]
    format: Literal["json", "py"]


class PlanIR(StrictIR):
    kind: Literal["plan"]
    steps: list[Step] = Field(min_length=1, max_length=24)
    deliver: list[Delivery] = Field(min_length=1, max_length=1)


class Stop(StrictIR):
    kind: Literal["clarify", "unsupported"]
    message: str = Field(min_length=1, max_length=512)


_PROPOSAL = TypeAdapter(Annotated[PlanIR | Stop, Field(discriminator="kind")])


def parse_plan(obj) -> PlanIR:
    try:
        proposal = _PROPOSAL.validate_python(obj)
    except ValidationError as exc:
        # Neither model text nor raw input values belong in the audit log.
        raise Problem("INVALID_PLAN", "计划结构不合法，检查字段、步骤数量和引用格式") from exc
    if isinstance(proposal, Stop):
        if proposal.kind == "clarify":
            raise Problem("NEEDS_INPUT", "请补全目标和所需附件")
        raise Problem("UNSUPPORTED", "可用工具暂不支持此目标")
    return proposal


def dependency(ref):
    if ref.startswith("asset:"):
        return None
    if not ref.endswith(".out"):
        raise Problem("INVALID_PLAN", "引用必须指向步骤的 out 端口")
    return ref[:-4]


def topology(plan: PlanIR):
    """Stable topological order, independent of proposal order or particular IDs."""
    by_id = {step.id: step for step in plan.steps}
    if len(by_id) != len(plan.steps):
        raise Problem("INVALID_PLAN", "步骤 ID 重复")
    edges = {}
    for step in plan.steps:
        deps = {
            dependency(ref)
            for port in step.inputs.values()
            for ref in (port if isinstance(port, list) else [port])
        }
        deps.discard(None)
        if not deps <= by_id.keys():
            raise Problem("INVALID_PLAN", "引用了不存在的步骤")
        edges[step.id] = sorted(deps)
    pending = set(by_id)
    ordered = []
    while pending:
        ready = sorted(key for key in pending if pending.isdisjoint(edges[key]))
        if not ready:
            raise Problem("INVALID_PLAN", "步骤之间存在循环依赖")
        ordered.extend((by_id[key], edges[key]) for key in ready)
        pending.difference_update(ready)
    final = dependency(plan.deliver[0].ref)
    if final not in by_id:
        raise Problem("INVALID_PLAN", "交付引用不存在")
    used = {final}
    for step, deps in reversed(ordered):
        if step.id in used:
            used.update(deps)
    if used != by_id.keys():
        raise Problem("INVALID_PLAN", "计划包含未用于交付的步骤")
    return ordered
