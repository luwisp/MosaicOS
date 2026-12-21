"""Recompute paired statistics from archived E1 verdicts, also when a batch is partial."""

import argparse
import json
import math
import random
import statistics as stats
from pathlib import Path

from .runner import read_verified
from .suite import cases, save, sha

ARMS = ("B0", "B1", "B2")


def comparison(deltas):
    if not deltas:
        return None
    rng = random.Random(20261220)
    groups = [
        [delta for case, delta in deltas.items() if case.startswith(prefix)]
        for prefix in ("Q", "M")
    ]
    sampled = sorted(
        sum(sum(rng.choices(g, k=len(g))) for g in groups if g) / len(deltas) for _ in range(10000)
    )
    return {
        "n": len(deltas),
        "delta_pp": 100 * stats.mean(deltas.values()),
        "ci95_pp": [100 * sampled[249], 100 * sampled[9749]],
    }


def mcnemar(plus, minus):
    n = plus + minus
    return min(1, 2 * sum(math.comb(n, i) for i in range(min(plus, minus) + 1)) / (2**n))


def paired(rows, left="B2", right="B0"):
    deltas = {
        k: int(v[left]["passed"]) - int(v[right]["passed"])
        for k, v in rows.items()
        if left in v and right in v
    }
    if not deltas:
        return None
    wins = list(deltas.values()).count(1)
    losses = list(deltas.values()).count(-1)
    both = sum(rows[k][left]["passed"] and rows[k][right]["passed"] for k in deltas)
    common = [
        (rows[k][left]["wall_s"], rows[k][right]["wall_s"])
        for k in deltas
        if rows[k][left]["passed"] and rows[k][right]["passed"]
    ]
    return dict(
        **comparison(deltas),
        both=both,
        only_left=wins,
        only_right=losses,
        neither=len(deltas) - wins - losses - both,
        mcnemar_p=mcnemar(wins, losses),
        matched_wall_s=[stats.median(v) for v in zip(*common)] if common else None,
    )


def summarize(rows, arm, prices):
    selected = {key: value[arm] for key, value in rows.items() if arm in value}

    def band(keys):
        n = sum(k in selected for k in keys)
        passes = sum(int(selected[k]["passed"]) for k in keys if k in selected)
        count = len(keys)
        return {
            "passed": passes,
            "valid": n,
            "total": count,
            "bounds": [passes / count, (passes + count - n) / count],
        }

    all_ids = list(cases())
    result = {
        prefix: band([k for k in all_ids if k.startswith(prefix)]) for prefix in ("Q", "M", "")
    }
    result["all"] = result.pop("")
    for i in range(1, 21, 4):
        result[f"M{i:02}-M{i + 3:02}"] = band([f"M{j:02}" for j in range(i, i + 4)])
    wall = sorted(r["wall_s"] for r in selected.values())
    usage = [r["usage"] for r in selected.values()]

    def total(key):
        return (
            sum(x[key] for x in usage)
            if usage and all(x.get(key) is not None for x in usage)
            else None
        )

    totals = {
        key: total(key)
        for key in [
            "model_calls",
            "tool_calls",
            "prompt_tokens",
            "completion_tokens",
            "cached_tokens",
        ]
    }
    cost = None
    if prices and None not in totals.values():
        cost = (
            (totals["prompt_tokens"] - totals["cached_tokens"]) * prices["input"]
            + totals["cached_tokens"] * prices["cached"]
            + totals["completion_tokens"] * prices["output"]
        ) / 1_000_000
    passed = result["all"]["passed"]
    return {
        "groups": result,
        "median_s": stats.median(wall) if wall else None,
        "p95_s": wall[math.ceil(0.95 * len(wall)) - 1] if wall else None,
        "timeouts": sum(v.get("state") == "timed_out" for v in selected.values()),
        "usage": totals,
        "cost": cost,
        "cost_per_pass": cost / passed if cost is not None and passed else None,
    }


def load_round(root, verify):
    rows = {}
    for key in cases():
        rows[key] = {}
        for cycle in (2, 1):
            folders = {
                a: sorted((root / key / "none" / a).glob(f"{cycle}-*/sha256.json")) for a in ARMS
            }
            if any(folders.values()):
                break
        for arm, paths in folders.items():
            if len(paths) > 1:
                raise ValueError(f"duplicate {key}:{arm}")
            if not paths:
                continue
            folder = paths[0].parent
            verdict = (
                read_verified(folder) if verify else json.loads((folder / "judge.json").read_text())
            )
            if verdict["arm"] != arm or verdict["case_id"] != key:
                raise ValueError("mismatched key")
            if verdict.get("invalid") or "blind_review" in verdict.get("failures", []):
                continue
            verdict["usage"] = json.loads((folder / "usage.json").read_text())
            rows[key][arm] = verdict
    return rows


def generate(root, lock, verify):
    if (root / "experiment.lock.json").read_bytes() != lock.read_bytes():
        raise ValueError("wrong lock")
    frozen = json.loads(lock.read_text())
    if sha((root / "matrix.csv").read_bytes()) != frozen["sources"]["docs/M6-M8/matrix.csv"]:
        raise ValueError("matrix changed")
    prices = frozen.get("config", {}).get("prices_per_million")
    rounds = {}
    diffs = {}
    for n in range(1, 4):
        path = root / "E1" / str(n)
        if not path.is_dir():
            continue
        rows = load_round(path, verify)
        complete = all(set(v) == set(ARMS) for v in rows.values())
        rounds[n] = {
            "complete": complete,
            "arms": {a: summarize(rows, a, prices) for a in ARMS},
            "matched": {
                "B2-B0": paired(rows),
                "B1-B0": paired(rows, "B1", "B0"),
                "B2-B1": paired(rows, "B2", "B1"),
            },
            "per_case": {k: {a: r["passed"] for a, r in v.items()} for k, v in rows.items()},
        }
        if complete:
            for key, v in rows.items():
                diffs.setdefault(key, []).append(int(v["B2"]["passed"]) - int(v["B0"]["passed"]))
    return {
        "rounds": rounds,
        "all_rounds_paired": comparison({k: stats.mean(v) for k, v in diffs.items()}),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("results/v1/report"))
    parser.add_argument("--root", type=Path, default=Path("results/v1"))
    args = parser.parse_args()
    report = generate(args.root, args.lock, args.verify)
    args.output.mkdir(parents=True, exist_ok=True)
    save(args.output / "summary.json", report)
    lines = [
        "# MosaicOS E1 配对实验",
        "",
        "首轮为主结果。未完成批次仅列进度，区间为未决题全部失败或全部通过的边界。",
    ]
    for n, group in report["rounds"].items():
        lines += [
            "",
            f"## 第 {n} 轮 · " + ("完整" if group["complete"] else "未完成"),
            "",
            "|组别|有效记录|Q 通过|M 通过|合计通过|通过率边界|P95 秒|每通过题成本|",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for arm, s in group["arms"].items():
            v = s["groups"]
            all_ = v["all"]
            lo, hi = all_["bounds"]
            lines.append(
                f"|{arm}|{all_['valid']}/60|{v['Q']['passed']}/40|{v['M']['passed']}/20|{all_['passed']}/60|{lo:.1%}–{hi:.1%}|{s['p95_s'] if s['p95_s'] is not None else 'NA'}|{s['cost_per_pass'] if s['cost_per_pass'] is not None else 'NA'}|"
            )
        if group["complete"]:
            s = group["matched"]["B2-B0"]
            lines += [
                "",
                f"B2 − B0 差值 {s['delta_pp']:.2f} 个百分点，95% 配对重采样区间 {s['ci95_pp']}，双侧精确 McNemar p={s['mcnemar_p']:.4g}。",
            ]
    (args.output / "README.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
