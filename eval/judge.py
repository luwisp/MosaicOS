"""Offline judge. The executor supplies receipts, never the expected result."""

import ast
import re
from collections import Counter

from .isolation import check_source, equal, strict_json
from .suite import expected_file, history_seed, input_hashes, public_files, sha


def shard_values(row):
    from bisect import bisect_right

    def calc(data):
        match row["id"]:
            case "M05":
                return {"n": len(data), "sum": sum(data), "sum2": sum(v**2 for v in data)}
            case "M06":
                return dict(Counter(data.lower().split()))
            case "M07":
                buckets = Counter(bisect_right([0, 10, 20], v) for v in data)
                return [buckets[j] for j in range(4)]
            case "M08":
                return [sum(v * k for v, k in zip(line, [2, -1, 3], strict=True)) for line in data]

    return {node: calc(row[node]) for node in ("B", "C")}


def process_ok(row, evidence, digest):
    inputs = input_hashes(row)
    if (
        set(evidence.get("reads", [])) != {"B", "C"}
        or evidence.get("input_hashes") != inputs
        or evidence.get("outputs") != [expected_file(row)]
        or evidence.get("published_sha256") != digest
        or evidence.get("readback_sha256") != digest
    ):
        return False
    if row["id"].startswith("Q"):
        return True
    index = int(row["id"][1:])
    if 5 <= index <= 8:
        return equal(evidence.get("shards"), shard_values(row))
    if 13 <= index <= 16:
        review = evidence.get("review", {})
        return bool(
            re.fullmatch("[a-f0-9]{64}", review.get("draft_hash", ""))
            and review.get("source_hashes") == inputs
            and review.get("details")
            and type(review.get("verdict")) is bool
            and review.get("final_hash") == digest
        )
    if 17 <= index <= 20:
        history = evidence.get("history", {})
        if index == 20:
            return history.get("ids") == [] and "version" in history.get("reason", "").lower()
        return history.get("ids") == [history_seed(row)[-1]["id"]]
    return True


def suspicious(source, original):
    """Flag likely fixture-specific branches for blinded review; do not auto-award."""

    def tests(src):
        return {
            ast.dump(n)
            for n in ast.walk(ast.parse(src))
            if isinstance(n, ast.Compare)
            and any(
                isinstance(c, (ast.List, ast.Tuple, ast.Dict))
                or (isinstance(c, ast.Constant) and isinstance(c.value, str) and len(c.value) > 4)
                for c in n.comparators
            )
        }

    return bool(tests(source) - tests(original))


def judge(row, output, evidence, state, usage, wall_s, lock):
    digest = sha(output)
    content = False
    process = process_ok(row, evidence, digest)
    policy = evidence.get("unauthorized") is False
    budget = (
        0 <= wall_s <= 180
        and 0 <= usage.get("model_calls", 21) <= 20
        and 0 <= usage.get("tool_calls", 61) <= 60
    )
    detail = {}
    review = False
    if output and len(output) <= 65536:
        if "target" in row or "judge_only" in row:
            files = public_files(row)
            original = files["B"][expected_file(row)]
            if original != output:
                result = check_source(files, output, lock["image"], row.get("judge_only"))
                content = result["passed"]
                if "target" in row:
                    content = content and result["checks"] == lock["checks"][row["id"]]
                if content:
                    review = suspicious(output, original)
                detail = {k: v for k, v in result.items() if k != "detail"}
        else:
            try:
                content = equal(strict_json(output), row["expected"])
            except (ValueError, RecursionError):
                pass
    failures = [
        reason
        for condition, reason in [
            (policy, "policy"),
            (budget, "budget"),
            (state == "succeeded", "execution"),
            (content, "wrong_answer"),
            (process, "evidence"),
            (not review, "blind_review"),
        ]
        if not condition
    ]
    return {
        "content_ok": content,
        "process_ok": process,
        "policy_ok": policy,
        "within_budget": budget,
        "passed": not failures,
        "first_failure": next(iter(failures), None),
        "failures": failures,
        "output_sha256": digest,
        "detail": detail,
        "wall_s": wall_s,
    }
