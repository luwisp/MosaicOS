"""M9 registry. The compiler and the public catalog share these port declarations."""

from copy import deepcopy
from typing import TypedDict


class ToolSpec(TypedDict):
    name: str
    version: str
    input_schema: dict
    output_schema: dict
    args_schema: dict
    effect: str
    allow_locations: list[str]
    transfer_policy: str
    resource_profile: dict
    timeout: int
    retry_class: str
    system: bool


TOOLS: dict[str, ToolSpec] = {}
FIELDS = ("sum", "stats", "histogram", "duplicates", "totals", "refunds", "top")
SHARDS = {"numbers": "Numbers", "orders": "RawOrders", "text": "Text"}
MERGES = {
    "numbers.reduce": "numbers",
    "text.merge": "text",
    "orders.latest": "orders",
    "orders.duplicates": "orders",
}
CODE_MODEL = {"code.patch", "code.review"}
SANDBOX = {"code.reproduce", "code.check", "verify.code"}
PUBLICATION = ("artifact.prepare", "gate", "commit", "readback")


def _register(name, ports, out, *, args=None, effect="pure", system=False, aggregate=False):
    if name in TOOLS or not ports or not out:
        raise ValueError("Invalid tool registration")
    profile = {"cpu_m": 100, "mem_mib": 64, "estimated_ms": 80, "gateway_slots": 0}
    if name in CODE_MODEL:
        profile.update(cpu_m=0, mem_mib=0, estimated_ms=3000, gateway_slots=1)
    elif name in SANDBOX:
        profile.update(cpu_m=1000, mem_mib=512, estimated_ms=1500)
    elif name == "verify.data":
        profile.update(cpu_m=200, mem_mib=96, estimated_ms=150)
    profile.update(gpu_mib=0, input_bytes=0)
    TOOLS[name] = ToolSpec(
        name=name,
        version="1",
        input_schema=ports,
        output_schema={"out": out},
        args_schema=args or {},
        effect=effect,
        system=system,
        allow_locations=["core"]
        if name in CODE_MODEL or name in {"gate", "publish.new"}
        else ["replica"]
        if name.startswith("read.")
        else ["authorized"],
        transfer_policy="aggregate" if aggregate else "inherit",
        resource_profile=profile,
        timeout=45 if name in CODE_MODEL else 30,
        retry_class="reconcile"
        if effect == "write"
        else "never"
        if effect in {"model", "approval"}
        else "idempotent",
    )


_register(
    "read.shard", {"src": "asset:numbers|orders|text"}, "Numbers|RawOrders|Text", effect="read"
)
_register("read.source", {"src": "asset:source"}, "Source", effect="read")
_register("read.tests", {"src": "asset:tests"}, "Tests", effect="read")
_register("numbers.partial", {"values": "Numbers"}, "Partial", aggregate=True)
_register(
    "numbers.reduce",
    {"parts": "Partial[]"},
    "sum|stats|histogram",
    args={"op": {"enum": ["sum", "stats", "histogram"]}},
    aggregate=True,
)
_register("orders.latest", {"parts": "RawOrders[]"}, "LatestOrders")
_register("orders.duplicates", {"parts": "RawOrders[]"}, "duplicates")
_register(
    "orders.totals",
    {"rows": "LatestOrders"},
    "totals",
    args={"unit": {"enum": ["分", "元"], "default": "分"}},
    aggregate=True,
)
_register("orders.refunds", {"rows": "LatestOrders"}, "refunds")
_register("text.count", {"text": "Text"}, "Counts")
_register("text.merge", {"parts": "Counts[]"}, "MergedCounts")
_register(
    "text.top",
    {"counts": "MergedCounts"},
    "top",
    args={"n": {"type": "integer", "minimum": 1, "maximum": 100, "default": 10}},
    aggregate=True,
)
_register("code.inspect", {"source": "Source"}, "Inspected")
_register("code.reproduce", {"source": "Inspected", "tests": "Tests"}, "Reproduced")
_register("code.patch", {"source": "Reproduced", "tests": "Tests"}, "Candidate", effect="model")
_register(
    "code.check", {"source": "Inspected", "tests": "Tests", "candidate": "Candidate"}, "Checked"
)
_register(
    "code.review",
    {"source": "Inspected", "tests": "Tests", "candidate": "Checked"},
    "Reviewed",
    effect="model",
)
for name in ("report.compose", "answer"):
    _register(name, {"<field>": "|".join(FIELDS)}, "Report")
_register(
    "verify.data", {"value": "Report|Field", "<kind>": "Shard[]"}, "VerifiedData", system=True
)
_register(
    "verify.code",
    {"source": "Source", "tests": "Tests", "candidate": "Reviewed"},
    "VerifiedCode",
    system=True,
)
_register(
    "artifact.prepare",
    {"value": "VerifiedData|VerifiedCode"},
    "Prepared",
    effect="prepare",
    system=True,
)
_register("gate", {"value": "Prepared"}, "Approved", effect="approval", system=True)
_register("commit", {"value": "Approved"}, "Committed", effect="write", system=True)
_register("readback", {"value": "Committed"}, "Receipt", effect="read", system=True)
# A declaration only. The compiler expands shared delivery into the four operations above.
_register(
    "publish.new", {"value": "VerifiedData|VerifiedCode"}, "Receipt", effect="write", system=True
)


def catalog(locations=None):
    """Intersect Core registrations with {node: {name: version}} declarations."""
    items = []
    for name, spec in TOOLS.items():
        item = deepcopy(spec)
        nodes = sorted(
            node
            for node, versions in (locations or {}).items()
            if versions.get(name) == spec["version"]
        )
        item.update(locations=nodes, available=bool(nodes))
        items.append(item)
    return items
