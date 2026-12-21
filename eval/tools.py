"""Public deterministic tools. These never import judges, hidden records or fixtures."""

import json
from collections import Counter
from decimal import ROUND_HALF_UP, Decimal


def compute(kind, data):
    if kind == "stats":
        return {"n": len(data), "sum": sum(data), "sum2": sum(x * x for x in data)}
    if kind == "words":
        return dict(Counter(data.lower().split()))
    if kind == "histogram":
        counts = [0] * 4
        for x in data:
            counts[(x >= 0) + (x >= 10) + (x >= 20)] += 1
        return counts
    if kind == "matrix":
        return [2 * a - b + 3 * c for a, b, c in data]
    raise ValueError("unknown computation")


def review(files, candidate):
    left, right = (json.loads(files[n]["input.json"]) for n in ("B", "C"))
    if isinstance(left, list) and type(right) == int:
        if "bps" in json.loads(candidate):
            amount = Decimal(sum(x for x, _ in left) * 10000) / sum(y for _, y in left)
            key = "bps"
            amount = int(amount.quantize(Decimal(1), rounding=ROUND_HALF_UP))
        else:
            key = "amount"
            amount = sum(x * y for x, y in left)
        expected = {key: amount, "matched": amount == right}
    elif isinstance(left, dict) and isinstance(right, dict):
        expected = {
            "added": sorted(right.keys() - left.keys()),
            "removed": sorted(left.keys() - right.keys()),
            "changed": sorted(k for k in left.keys() & right.keys() if left[k] != right[k]),
        }
    elif isinstance(left, dict) and isinstance(right, list):
        order = []
        while len(order) < len(left):
            order.append(min(k for k in left if k not in order and set(left[k]) <= set(order)))
        expected = {
            "valid": sorted(right) == sorted(left)
            and all(right.index(y) < right.index(x) for x in left for y in left[x]),
            "order": order,
        }
    else:
        raise ValueError("review not supported for this input")
    value = json.loads(candidate)
    if not isinstance(value, dict):
        raise TypeError("expected JSON object")
    details = [
        {
            "key": k,
            "actual": value.get(k),
            "recomputed": v,
            "matched": k in value and type(value[k]) == type(v) and value[k] == v,
        }
        for k, v in expected.items()
    ]
    return {
        "verdict": value.keys() == expected.keys() and all(x["matched"] for x in details),
        "details": details,
    }
