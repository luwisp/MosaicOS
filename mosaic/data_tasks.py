"""Deterministic operators for the two-shard task workspace."""

import json
import re
from collections import Counter
from statistics import mean, pvariance

from .protocol import Problem

DATA_WORKSPACES = [
    {
        "id": "numbers",
        "kind": "aggregate",
        "title": "分片数值分析",
        "example": "汇总两端数据，计算样本数、均值和总体方差。",
        "sample": {"b": [1, 3, 5], "c": [7, 9]},
    },
    {
        "id": "orders",
        "kind": "review",
        "title": "跨机订单核对",
        "example": "合并两地订单，按单号去重并复核各地区收入，金额用分。",
        "sample": {
            "b": [["a", "北京", 120, 1], ["b", "广州", 70, 1]],
            "c": [["a", "北京", 150, 2], ["c", "广州", 10, 1]],
        },
    },
    {
        "id": "text",
        "kind": "aggregate",
        "title": "文本词频",
        "example": "合并两台机器的词频，取前 3 名。",
        "sample": {"b": "Mosaic OS agent", "c": "os process Agent agent"},
    },
]


def config(spec):
    ws = spec.workspace_id
    if ws not in {x["id"] for x in DATA_WORKSPACES}:
        if spec.inputs is not None:
            raise Problem("INVALID_INPUT", "This workspace uses a registered snapshot")
        return None
    goal = spec.goal
    data = spec.inputs
    if not data or set(data) != {"b", "c"} or len(json.dumps(data)) > 16000:
        raise Problem("INVALID_INPUT", "需要 b、c 两份输入，合计最多 16 KB")
    if ws == "text":
        if not all(isinstance(s, str) and s.strip() for s in data.values()):
            raise Problem("INVALID_INPUT", "两份输入都应为非空字符串")
        top = re.search(r"(?:前|top)\s*(\d+)", goal, re.IGNORECASE)
        n = int(top[1]) if top and len(top[1]) < 5 else 10
        if not 1 <= n <= 100:
            raise Problem("INVALID_INPUT", "词频排名范围为 1–100")
        return {"op": "words", "n": n}
    if not all(isinstance(s, list) and 0 < len(s) <= 500 for s in data.values()):
        raise Problem("INVALID_INPUT", "每端需要 1–500 条记录")
    records = data["b"] + data["c"]
    if ws == "orders":
        if not all(
            isinstance(x, list)
            and len(x) == 4
            and all(isinstance(t, str) and 0 < len(t) <= 64 for t in x[:2])
            and all(type(t) == int and abs(t) <= 10**12 for t in x[2:])
            for x in records
        ):
            raise Problem("INVALID_INPUT", "订单行应为 [单号, 地区, 整数分, 整数版本]")
        seen = {}
        for key, area, amount, version in records:
            old = seen.setdefault((key, version), (area, amount))
            if old != (area, amount):
                raise Problem("VERSION_CONFLICT", "同一订单版本存在不同内容")
        return {"op": "orders", "unit": "元" if "元" in goal else "分"}
    if not all(type(x) == int and abs(x) <= 10**9 for x in records):
        raise Problem("INVALID_INPUT", "数值列表只接受绝对值不超过十亿的整数")
    op = "stats" if re.search("平均|均值|方差|统计|mean|variance", goal, re.IGNORECASE) else "sum"
    if "直方图" in goal or "分桶" in goal:
        op = "histogram"
    return {"op": op}


def shard(rule, x):
    kind = rule["op"]
    if kind == "words":
        return dict(Counter(x.lower().split()))
    if kind == "orders":
        current = {}
        for key, area, amount, version in x:
            if key not in current or version > current[key][2]:
                current[key] = [area, amount, version]
        return current
    if kind == "histogram":
        return [
            sum(lo <= v < hi for v in x)
            for lo, hi in [(-(10**10), 0), (0, 10), (10, 20), (20, 10**10)]
        ]
    return {"n": len(x), "sum": sum(x), "sum2": sum(v * v for v in x)}


def combine(rule, parts):
    kind = rule["op"]
    if kind == "orders":
        merged = {}
        for part in parts:
            for key, item in part.items():
                if key not in merged or item[2] > merged[key][2]:
                    merged[key] = item
        totals = Counter()
        for area, amount, _ in merged.values():
            totals[area] += amount
        return money(rule, len(merged), totals)
    if kind == "words":
        counts = Counter()
        for part in parts:
            counts.update(part)
        return [
            list(pair) for pair in sorted(counts.items(), key=lambda t: (-t[1], t[0]))[: rule["n"]]
        ]
    if kind == "histogram":
        return [sum(pair) for pair in zip(*parts, strict=True)]
    n, s, sq = (sum(p[key] for p in parts) for key in ["n", "sum", "sum2"])
    if kind == "sum":
        return {"sum": s}
    return {"n": n, "sum": s, "mean": s / n, "variance": (sq * n - s * s) / (n * n)}


def money(rule, n, totals):
    from decimal import Decimal

    if rule["unit"] == "元":
        totals = {k: f"{Decimal(v) / 100:.2f}" for k, v in totals.items()}
    return {"unit": rule["unit"], "count": n, "totals": dict(totals)}


def reference(rule, data):
    """Second implementation reads the unpartitioned input instead of worker summaries."""
    kind = rule["op"]
    if kind == "words":
        counts = Counter((data["b"] + " " + data["c"]).lower().split())
        return [[w, counts[w]] for w in sorted(counts, key=lambda k: (-counts[k], k))[: rule["n"]]]
    values = data["b"] + data["c"]
    if kind == "orders":
        latest = {x[0]: x for x in sorted(values, key=lambda t: t[3])}
        return money(
            rule,
            len(latest),
            {
                k: sum(v[2] for v in latest.values() if v[1] == k)
                for k in {x[1] for x in latest.values()}
            },
        )
    if kind == "histogram":
        from bisect import bisect_right

        h = Counter(bisect_right([0, 10, 20], x) for x in values)
        return [h[i] for i in range(4)]
    if kind == "sum":
        return {"sum": sum(values)}
    return {
        "n": len(values),
        "sum": sum(values),
        "mean": mean(values),
        "variance": pvariance(values),
    }
