"""Objective benchmark runner for real BigCodeBench-Hard tasks (v0.1.4).

Compares 3 single-agent baselines (light / medium / heavy) against MosaicOS
multi-agent collaboration using the official executable unittest suites.
"""

import argparse
import json
import re
import subprocess
import sys
import tempfile
import time
import os
from pathlib import Path

import httpx

LOG_PATH = Path(os.environ.get("MOSAIC_LIVE_LOG") or "mosaic-live.log")
DATA_PATH = Path("artifacts_bench/bigcodebench_hard_10.json")
OUT_PATH = Path("artifacts_bench/bigcodebench_results.json")

RELAY_RE = re.compile(
    r"^#(\d+)\s+(\S+)(?:\s+\[anthropic\])?\s+输入\s+(\d+)\s+输出\s+(\d+)\s+参考\s+¥([0-9.]+)"
)
CODE_BLOCK_RE = re.compile(r"```(?:python|py)?\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)


def load_cluster_conn():
    lines = LOG_PATH.read_text(encoding="utf-8").splitlines()
    url = next(l.strip() for l in lines if l.startswith("http://127.0.0.1:"))
    token = next(l.split("=", 1)[1].strip() for l in lines if l.startswith("MOSAIC_TOKEN="))
    return url, token


def parse_relay_rows():
    rows = []
    for line in LOG_PATH.read_text(encoding="utf-8").splitlines():
        m = RELAY_RE.match(line.strip())
        if m:
            rows.append(
                {
                    "index": int(m.group(1)),
                    "model": m.group(2),
                    "input": int(m.group(3)),
                    "output": int(m.group(4)),
                    "cost_cny": float(m.group(5)),
                }
            )
    return rows


def extract_code(text: str, entry_point: str = "task_func") -> str:
    blocks = CODE_BLOCK_RE.findall(text or "")
    # Prefer the last block defining entry_point
    for block in reversed(blocks):
        if f"def {entry_point}" in block:
            return block.strip()
    if blocks:
        return blocks[-1].strip()
    # Fallback: if text itself contains def entry_point
    if f"def {entry_point}" in (text or ""):
        idx = text.find("import ")
        if idx == -1 or idx > text.find(f"def {entry_point}"):
            idx = text.find(f"def {entry_point}")
        return text[idx:].strip()
    return ""


def grade_official(task: dict, candidate_code: str) -> tuple[bool, str]:
    if not candidate_code.strip():
        return False, "NO_CODE_EXTRACTED"
    entry = task["entry_point"]
    if f"def {entry}" not in candidate_code:
        return False, f"MISSING_DEF_{entry}"
    # Include prompt imports safely before candidate code so missing standard imports don't unfairly fail
    # while candidate definitions override any stub.
    harness = (
        candidate_code
        + "\n\n"
        + task["test"]
        + "\nif __name__ == '__main__':\n"
        + "    import unittest\n"
        + "    unittest.main(verbosity=0)\n"
    )
    with tempfile.TemporaryDirectory(prefix="bcb-grade-") as tmp:
        try:
            proc = subprocess.run(
                [sys.executable, "-c", harness],
                capture_output=True,
                text=True,
                timeout=20,
                cwd=tmp,
            )
            if proc.returncode == 0:
                return True, "PASS"
            tail = (proc.stderr or proc.stdout or "").strip().splitlines()
            return False, (tail[-1] if tail else f"EXIT_{proc.returncode}")[:180]
        except subprocess.TimeoutExpired:
            return False, "TEST_TIMEOUT"


def build_single_prompt(task: dict) -> str:
    return (
        "请完成以下 Python 编程任务，直接输出完整可运行的 Python 代码（放在一个 ```python 代码块内，"
        "包含所有必要的 import 语句和完整的函数实现，不要省略任何细节）。\n\n"
        f"{task['complete_prompt'].strip()}"
    )


def build_mosaic_prompt(task: dict) -> str:
    return (
        "请协作完成以下 Python 编程任务（需包含完整 import 与可直接运行的单文件实现）：\n"
        "1) 先实现满足全部规格与异常要求的完整 Python 代码；\n"
        "2) 再由另一位负责审查的代理独立检查边界条件、返回值格式、异常类型与资源清理，"
        "并在最终交接摘要（summary）中输出完整、最终修订后的可运行 Python 代码（放在一个 ```python 代码块内）。\n\n"
        f"{task['complete_prompt'].strip()}"
    )


def run_single(client: httpx.Client, task: dict, target_uri: str, label: str, timeout_s: int = 180):
    prompt = build_single_prompt(task)
    before_rows = parse_relay_rows()
    before_idx = before_rows[-1]["index"] if before_rows else 0
    t0 = time.monotonic()

    sess = client.post(
        "/v1/sessions",
        json={"source": "mosaic://b/dsh-qwen", "target": target_uri, "ttl": 600, "max_turns": 20},
        timeout=30,
    )
    sess.raise_for_status()
    sid = sess.json()["session_id"]
    sent = client.post(
        "/v1/send",
        json={
            "session_id": sid,
            "payload": {"text": prompt},
            "timeout_ms": timeout_s * 1000,
            "blocking": False,
        },
        timeout=30,
    )
    sent.raise_for_status()
    tid = sent.json()["task_id"]

    row_task = {}
    deadline = time.monotonic() + timeout_s + 5
    while time.monotonic() < deadline:
        row_task = client.get(f"/v1/tasks/{tid}", timeout=30).json()
        if row_task.get("state") in ("completed", "failed", "canceled", "rejected"):
            break
        time.sleep(1.5)
    else:
        # Cancel hung task to avoid bleeding into the next run
        client.post(f"/v1/tasks/{tid}/cancel", timeout=15)

    wall_s = round(time.monotonic() - t0, 2)
    text = str((row_task.get("result") or {}).get("text") or "")
    code = extract_code(text, task["entry_point"])
    passed, detail = grade_official(task, code)
    after_rows = [r for r in parse_relay_rows() if r["index"] > before_idx]

    return {
        "task_id": task["task_id"],
        "mode": label,
        "run_id": tid,
        "status": row_task.get("state"),
        "passed": passed,
        "detail": detail,
        "wall_s": wall_s,
        "relay_calls": len(after_rows),
        "input_tokens": sum(r["input"] for r in after_rows),
        "output_tokens": sum(r["output"] for r in after_rows),
        "cost_cny": round(sum(r["cost_cny"] for r in after_rows), 5),
        "steps": [
            {
                "step_id": "s1",
                "agent": target_uri.split("/")[-1],
                "node": target_uri.split("/")[2],
                "status": row_task.get("state"),
            }
        ],
    }


def run_mosaic(client: httpx.Client, task: dict, timeout_s: int = 240):
    prompt = build_mosaic_prompt(task)
    before_rows = parse_relay_rows()
    before_idx = before_rows[-1]["index"] if before_rows else 0
    t0 = time.monotonic()

    r = client.post("/hub/v1/coordinator/runs", json={"prompt": prompt}, timeout=60)
    if r.status_code >= 400:
        return {
            "task_id": task["task_id"],
            "mode": "mosaic",
            "run_id": "",
            "status": f"HTTP_{r.status_code}",
            "passed": False,
            "detail": r.text[:160],
            "wall_s": round(time.monotonic() - t0, 2),
            "relay_calls": 0,
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_cny": 0.0,
            "steps": [],
        }

    run = r.json()
    rid = run["run_id"]
    if run.get("status") == "awaiting_confirm":
        cf = client.post(f"/hub/v1/coordinator/runs/{rid}/confirm", json={}, timeout=30)
        cf.raise_for_status()

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        run = client.get(f"/hub/v1/coordinator/runs/{rid}", timeout=30).json()
        if run.get("status") in ("completed", "failed", "canceled", "needs_attention"):
            break
        time.sleep(1.5)
    else:
        client.post(f"/hub/v1/coordinator/runs/{rid}/cancel", timeout=15)

    wall_s = round(time.monotonic() - t0, 2)
    steps = run.get("steps") or []
    # Extract code from last step backwards (preferring reviewed/final code)
    code = ""
    step_summaries = []
    for s in steps:
        agent_short = (s.get("assigned_agent") or "").split("/")[-1].split("#")[0]
        step_summaries.append(
            {
                "step_id": s["step_id"],
                "weight": s.get("weight"),
                "node": s.get("assigned_node"),
                "agent": agent_short,
                "status": s.get("status"),
            }
        )
    for s in reversed(steps):
        ho = s.get("handoff") or {}
        blob = "\n".join(
            [
                str(ho.get("summary") or ""),
                json.dumps(ho.get("handoff_data") or {}, ensure_ascii=False),
                str(s.get("output") or ""),
            ]
        )
        candidate = extract_code(blob, task["entry_point"])
        if candidate and f"def {task['entry_point']}" in candidate:
            code = candidate
            break

    passed, detail = grade_official(task, code)
    after_rows = [r for r in parse_relay_rows() if r["index"] > before_idx]

    return {
        "task_id": task["task_id"],
        "mode": "mosaic",
        "run_id": rid,
        "status": run.get("status"),
        "passed": passed,
        "detail": detail,
        "wall_s": wall_s,
        "relay_calls": len(after_rows),
        "input_tokens": sum(r["input"] for r in after_rows),
        "output_tokens": sum(r["output"] for r in after_rows),
        "cost_cny": round(sum(r["cost_cny"] for r in after_rows), 5),
        "steps": step_summaries,
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--limit", type=int, default=10, help="number of tasks to run")
    p.add_argument("--modes", default="single_light,single_medium,single_heavy,mosaic")
    args = p.parse_args()

    tasks = json.loads(DATA_PATH.read_text(encoding="utf-8"))[: args.limit]
    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    url, token = load_cluster_conn()
    results = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.is_file() else {}

    single_map = {
        "single_light": "mosaic://b/dsh-qwen",
        "single_medium": "mosaic://d/claude-kimi",
        "single_heavy": "mosaic://b/dsh-glm",
    }

    with httpx.Client(
        base_url=url, headers={"Authorization": f"Bearer {token}"}, timeout=60, trust_env=False
    ) as c:
        for task in tasks:
            tid = task["task_id"]
            results.setdefault(tid, {})
            for mode in modes:
                if mode in results[tid] and results[tid][mode].get("status") == "completed":
                    continue
                if mode == "mosaic":
                    row = run_mosaic(c, task)
                else:
                    row = run_single(c, task, single_map[mode], mode)
                results[tid][mode] = row
                OUT_PATH.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
                mark = "PASS" if row["passed"] else "FAIL"
                route = " -> ".join(f"{s['node']}/{s['agent']}" for s in row["steps"])
                print(
                    f"[{tid:16s} | {mode:13s}] {mark} ({row['status']}) "
                    f"wall={row['wall_s']:6.2f}s calls={row['relay_calls']:2d} "
                    f"cost=¥{row['cost_cny']:.4f} | {row['detail'][:60]} | {route}",
                    flush=True,
                )

    # Print final aggregate summary
    print("\n=== SUMMARY ===")
    for mode in modes:
        rows = [results[t["task_id"]][mode] for t in tasks if mode in results.get(t["task_id"], {})]
        if not rows:
            continue
        n = len(rows)
        pass_n = sum(1 for r in rows if r["passed"])
        avg_s = sum(r["wall_s"] for r in rows) / n
        tot_cost = sum(r["cost_cny"] for r in rows)
        print(f"{mode:14s}: pass={pass_n}/{n} ({100*pass_n/n:.1f}%) avg_wall={avg_s:.1f}s total_cost=¥{tot_cost:.4f}")


if __name__ == "__main__":
    main()
