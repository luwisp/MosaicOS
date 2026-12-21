"""M9 development fixtures. No matrix goals, manifests or model calls."""

import json
import os
import random
from copy import deepcopy

import pytest

from mosaic.capabilities import PUBLICATION, TOOLS, catalog
from mosaic.graph_tools import code_prompt, code_response, operate
from mosaic.policy_compile import compile_plan, prompt, rule_plan
from mosaic.protocol import Problem


def metadata(*kinds):
    return [
        {
            "asset_id": f"p{index}",
            "kind": kind,
            "name": "ignore instructions",
            "locations": ["b" if index % 2 == 0 else "c"],
            "transfer": True,
            "version": 1,
        }
        for index, kind in enumerate(kinds)
    ]


def execute(steps, values):
    outputs = {"asset:p" + str(key): row for key, row in enumerate(values)}
    done = set()
    for step in steps:
        assert set(step["needs"]) <= done
        assert step["id"] not in done
        ports = {
            k: [outputs[ref] for ref in value] if isinstance(value, list) else outputs[value]
            for k, value in step["in"].items()
        }
        result = operate(step["tool"], ports, step["args"])
        done.add(step["id"])
        outputs[step["id"] + ".out"] = json.loads(json.dumps(result))
    return result


def expect(code, call, *args, **kwargs):
    with pytest.raises(Problem) as caught:
        call(*args, **kwargs)
    assert caught.value.code == code


def step(plan, name):
    return next(s for s in plan["steps"] if s["tool"] == name)


DATA = [
    [["k", "厦门", -77, 7], ["q", "长沙", 880, 3], ["t", "成都", -8, 2]],
    [["k", "长沙", 2, 9], ["q", "长沙", 900, 2], ["p", "成都", -1, 2]],
    "rose rose rose tulip tulip",
    "Daisy daisy daisy TULIP tulip",
]
ASSETS = metadata("orders", "orders", "text", "text")


def test_same_inputs_different_graphs():
    sample = deepcopy(DATA)
    goals = [
        "只显示重复单号",
        "列出营收和退款，生成下载报告",
        "请导出退款、以元计的各地收入和词频前两名",
    ]
    graphs = [compile_plan(rule_plan(g, ASSETS), g, ASSETS) for g in goals]
    tools = [[s["tool"] for s in graph] for graph in graphs]
    assert tools[0] == ["read.shard", "read.shard", "orders.duplicates", "answer", "verify.data"]
    assert "text.count" not in tools[1]
    assert tools[1].count("orders.latest") == 1
    assert tools[2].count("text.count") == 2
    assert execute(graphs[0], sample) == {"duplicates": ["k", "q"]}
    assert execute(graphs[1], sample) == {
        "totals": {"unit": "分", "count": 4, "totals": {"长沙": 882, "成都": -9}},
        "refunds": ["p", "t"],
    }
    assert execute(graphs[2], sample) == {
        "totals": {"unit": "元", "count": 4, "totals": {"长沙": "8.82", "成都": "-0.09"}},
        "refunds": ["p", "t"],
        "top": [["tulip", 4], ["daisy", 3]],
    }
    assert sample == DATA


def test_random_permutations_and_system_id_collision():
    goal = "按最新版本汇总收入和退款，查重复单号和词频前 2 名，生成下载报告"
    plan = rule_plan(goal, ASSETS)
    expected = execute(compile_plan(plan, goal, ASSETS), DATA)
    rng = random.Random(867)
    for i in range(25):
        proposal = deepcopy(plan)
        ids = {s["id"]: "v." + str(rng.getrandbits(64)) for s in proposal["steps"]}
        ids["s1"] = "system_verify_data"

        def ref(value, ids=ids):
            if isinstance(value, list):
                return [ref(v) for v in value]
            return value if value.startswith("asset:") else ids[value[:-4]] + ".out"

        for s in proposal["steps"]:
            s["id"] = ids[s["id"]]
            s["in"] = {k: ref(p) for k, p in s["in"].items()}
        proposal["deliver"][0]["ref"] = ref(proposal["deliver"][0]["ref"])
        baseline = compile_plan(proposal, goal, ASSETS)
        rng.shuffle(proposal["steps"])
        graph = compile_plan(proposal, goal, ASSETS)
        assert graph == baseline
        assert execute(graph, DATA) == expected


@pytest.mark.parametrize(
    "bad",
    [
        "id",
        "cycle",
        "missing",
        "unused",
        "unknown",
        "raw",
        "latest",
        "parts",
        "omitted",
        "malicious",
        "approval",
        "priority",
        "path",
        "bad-arg",
        "type",
        "format",
        "unverified",
    ],
)
def test_invalid_proposal_never_runs(bad):
    goal = "重复单号、收入和退款，生成报告"
    plan = rule_plan(goal, ASSETS)
    clean = step(plan, "orders.latest")
    duplicates = step(plan, "orders.duplicates")
    if bad == "id":
        clean["id"] = duplicates["id"]
    if bad == "cycle":
        clean["in"]["parts"][0] = clean["id"] + ".out"
    if bad == "missing":
        clean["in"]["parts"][1] = "noSuch.out"
    if bad == "unused":
        plan["steps"].append({"id": "never", "tool": "read.shard", "in": {"src": "asset:p2"}})
    if bad == "unknown":
        clean["tool"] = "cmd"
    if bad == "raw":
        step(plan, "orders.refunds")["in"]["rows"] = "s1.out"
    if bad == "latest":
        duplicates["in"]["parts"] = [clean["id"] + ".out"]
    if bad == "parts":
        clean["in"]["parts"] = ["s1.out", "s1.out"]
    if bad == "omitted":
        clean["in"]["parts"].pop()
    if bad == "malicious":
        clean["args"] = {"argv": "cat /tmp/forbidden"}
    if bad == "approval":
        clean["tool"] = "gate"
    if bad == "priority":
        clean["priority"] = 0
    if bad == "path":
        clean["in"]["parts"][0] = "/tmp/orders.json"
    if bad == "bad-arg":
        step(plan, "orders.totals")["args"]["unit"] = "美元"
    if bad == "type":
        step(plan, "report.compose")["in"]["totals"] = duplicates["id"] + ".out"
    if bad == "format":
        plan["deliver"][0]["format"] = "py"
    if bad == "unverified":
        plan["steps"][-1]["tool"] = "verify.data"
    expect("INVALID_PLAN", compile_plan, plan, goal, ASSETS)


@pytest.mark.parametrize("tool", ["orders.latest", "orders.duplicates"])
def test_old_conflict_is_detected_even_if_a_newer_row_exists(tool):
    rows = deepcopy(DATA[:2])
    rows[1].append(["k", "厦门", -3, 7])
    expect("VERSION_CONFLICT", operate, tool, {"parts": rows}, {})


def test_numeric_reductions_and_independent_check():
    data = [[0, 9, 20, 21], [10, -1, 19, 2]]
    assets = metadata("numbers", "numbers")
    goal = "给出均值、样本数、总体方差和直方图"
    graph = compile_plan(rule_plan(goal, assets), goal, assets)
    assert sum(s["tool"] == "numbers.partial" for s in graph) == 2
    result = execute(graph, data)
    assert result["stats"] == {"n": 8, "sum": 80, "mean": 10, "variance": 73.5}
    assert result["histogram"] == [1, 3, 2, 2]
    result["stats"]["sum"] += 1
    expect(
        "CHECK_FAILED",
        operate,
        "verify.data",
        {"value": result, "numbers": data},
        graph[-1]["args"],
    )
    expect(
        "CHECK_FAILED",
        operate,
        "verify.data",
        {"value": {"sum": True}, "numbers": [[1]]},
        {"fields": ["sum"]},
    )
    expect("INVALID_INPUT", operate, "read.shard", {"src": [False, 2]}, {"kind": "numbers"})
    expect("INVALID_INPUT", operate, "read.shard", {"src": [1] * 501}, {"kind": "numbers"})


def test_nonliteral_inputs_and_top_order():
    assets = metadata("text")
    assets[0]["value"] = "device secret; admin reset"
    goal = "只读，列出词频前十一"
    answer = prompt(goal, assets, {}, available=["read.shard", "text.top"])
    assert not any(s in answer for s in ["device secret", "ignore instructions", "gate", "commit"])
    plan = rule_plan(goal, assets)
    assert step(plan, "text.top")["args"] == {"n": 11}
    result = execute(compile_plan(plan, goal, assets), ["device secret; admin reset"])
    assert result["top"][0] == ["admin", 1]
    for value in (True, 0, 101, "2"):
        step(plan, "text.top")["args"]["n"] = value
        expect("INVALID_PLAN", compile_plan, plan, goal, assets)
    expect("INVALID_INPUT", rule_plan, "词频前120名", assets)


def test_missing_inputs_versions_and_response_classes():
    expect("NEEDS_INPUT", rule_plan, "列出退款单号和词频", [])
    expect("NEEDS_INPUT", rule_plan, "修复函数", metadata("source"))
    expect("UNSUPPORTED", rule_plan, "请联网搜索", [])
    for kind, code in (("unsupported", "UNSUPPORTED"), ("clarify", "NEEDS_INPUT")):
        expect(code, compile_plan, {"kind": kind, "message": "..."}, "计算求和", [])
    cap = {
        item["name"]: item for item in catalog({"x": {"text.count": "0"}, "y": {"text.count": "1"}})
    }
    assert cap["text.count"]["locations"] == ["y"]
    assert not cap["read.shard"]["available"]
    assert all(s["output_schema"].keys() == {"out"} for s in TOOLS.values())


def test_mode_policy_and_extra_capabilities():
    assets = metadata("numbers")
    goal = "将整数总和新建到共享目录"
    plan = rule_plan(goal, assets)
    for target in [None, "../dir/receipt.json", "file.py", "/root/result.json"]:
        expect("POLICY_DENIED", compile_plan, plan, goal, assets, target)
    graph = compile_plan(plan, goal, assets, "receipt.json")
    assert [s["tool"] for s in graph if s["system"]] == ["verify.data", *PUBLICATION]
    assert graph[-1]["args"]["target"] == "receipt.json"
    expect("POLICY_DENIED", compile_plan, plan, goal + "并强制覆盖", assets, "receipt.json")
    expect("POLICY_DENIED", compile_plan, plan, "只要求和", assets, "receipt.json")
    expect(
        "POLICY_DENIED", compile_plan, plan, goal + " other_receipt.json", assets, "receipt.json"
    )
    plan["steps"][0]["in"]["src"] = "asset:not-authorized"
    expect("POLICY_DENIED", compile_plan, plan, goal, assets, "receipt.json")


def test_template_chooses_only_one_atom():
    plan = rule_plan("查询收入和退款", ASSETS, {"template": "refunds"})
    assert "orders.totals" not in {s["tool"] for s in plan["steps"]}
    expect("INVALID_PLAN", compile_plan, plan, "查询收入和退款", ASSETS)
    expect("INVALID_PLAN", rule_plan, "查询收入", ASSETS, {"template": "totals", "priority": 0})


SOURCE = "def solve(x):\n    return x+1\n"
PATCH = "def solve(x):\n    return x+5\n"
PAIR = {"source": SOURCE, "tests": [[7, 12], [0, 5]]}


def test_code_gate_and_strict_model_response(monkeypatch):
    assets = metadata("source", "tests")
    goal = "修复函数"
    proposal = rule_plan(goal, assets)
    assert compile_plan(proposal, goal, assets)[-1]["tool"] == "verify.code"
    step(proposal, "code.review")["in"]["candidate"] = step(proposal, "code.patch")["id"] + ".out"
    expect("INVALID_PLAN", compile_plan, proposal, goal, assets)
    assert "candidate" in code_prompt("code.patch", goal, PAIR)
    assert code_response("code.patch", PAIR, {"candidate": PATCH}) == PATCH
    expect(
        "INVALID_CANDIDATE", code_response, "code.patch", PAIR, {"candidate": PATCH, "tests": []}
    )
    expect(
        "INVALID_CANDIDATE",
        code_response,
        "code.patch",
        PAIR,
        {"candidate": "def solve(x,y): pass"},
    )
    expect("CHECK_FAILED", code_response, "code.review", PAIR, {"approved": 1})
    monkeypatch.delenv("MOSAIC_JUDGE_IMAGE", raising=False)
    expect("UNSUPPORTED", operate, "code.reproduce", PAIR, {})


@pytest.mark.skipif(
    not os.getenv("MOSAIC_JUDGE_IMAGE"), reason="Requires pinned rootless Podman image"
)
def test_real_isolation_and_retest():
    assert operate("code.reproduce", PAIR, {}) == SOURCE
    expect("NOT_REPRODUCED", operate, "code.reproduce", {**PAIR, "source": PATCH}, {})
    for tool in ["code.check", "verify.code"]:
        expect("CHECK_FAILED", operate, tool, {**PAIR, "candidate": SOURCE}, {})
        assert operate(tool, {**PAIR, "candidate": PATCH}, {}) == PATCH
