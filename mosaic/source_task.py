"""Isolated repair workspace for a user-supplied solve(x) function."""

import ast
import asyncio
import json
import os
import re

from .effects import sha
from .protocol import Problem

PROJECT = {
    "id": "python-repair",
    "title": "Python 函数修复",
    "kind": "repair",
    "example": "修复按 4 项分组时遗失最后一组的问题，测试通过后给我审批。",
    "sample": {
        "b": "def solve(x):\n    return [x[i:i+4] for i in range(0, len(x)-3, 4)]\n",
        "c": [[[1, 2], [[1, 2]]], [[], []], [[1, 2, 3, 4, 5], [[1, 2, 3, 4], [5]]]],
    },
}


def enabled():
    return (
        os.getenv("MOSAIC_RUN_MODEL") == "deepseek-flash"
        and bool(os.getenv("DEEPSEEK_API_KEY"))
        and bool(re.fullmatch("[a-f0-9]{64}", os.getenv("MOSAIC_JUDGE_IMAGE", "")))
    )


def check_inputs(data):
    if not enabled():
        raise Problem("WORKSPACE_DISABLED", "Model and pinned sandbox required")
    if not data or set(data) != {"b", "c"} or len(json.dumps(data)) > 16000:
        raise Problem("INVALID_INPUT", "Supply source b and tests c within 16KB")
    if (
        not isinstance(data["b"], str)
        or not isinstance(data["c"], list)
        or not 0 < len(data["c"]) <= 50
        or any(not isinstance(x, list) or len(x) != 2 for x in data["c"])
    ):
        raise Problem("INVALID_INPUT", "Expected Python source and [input,expected] pairs")
    try:
        body = ast.parse(data["b"]).body
        if not any(
            isinstance(n, ast.FunctionDef) and n.name == "solve" and len(n.args.args) == 1
            for n in body
        ):
            raise Problem("INVALID_INPUT", "Expected solve(x)")
    except (SyntaxError, ValueError, RecursionError) as exc:
        raise Problem("INVALID_INPUT", "Invalid source") from exc
    return os.environ["MOSAIC_JUDGE_IMAGE"]


async def operate(daemon, job):
    from eval.isolation import check_public

    op = job["op"]
    inputs = job["inputs"]
    source = inputs["b"]
    candidate = job.get("text", source)
    if op == "inspect":
        return {"source": source, "sha256": sha(source)}
    if op == "verify":
        candidate = daemon.effects.handle(dict(job, op="lookup"), daemon.node)["data"]
    files = {
        "B": {"solution.py": source.encode()},
        "C": {"input.json": json.dumps(inputs["c"]).encode()},
    }
    check = await asyncio.to_thread(check_public, files, candidate.encode(), job["image"])
    output = {
        "actual": check["detail"],
        "expected": "passed",
        "returncode": int(not check["passed"]),
        "sha256": sha(candidate),
    }
    if op == "draft":
        if not check["passed"]:
            raise Problem("CHECK_FAILED", "Candidate failed public tests")
        output["candidate"] = candidate
    elif op == "review":
        output["valid"] = check["passed"]
    return output
