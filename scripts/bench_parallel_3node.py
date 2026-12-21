"""Real BigCodeBench-Hard (v0.1.4) 3-Node Parallel Makespan & Speedup Benchmark.

Measures true wall-clock makespan, effective parallelism, official unittest Pass@1,
and total API cost across 4 apples-to-apples configurations on the same 10 verified tasks:
  1. serial_1node_qwen     : 1 node (laptop b/dsh-qwen) serial
  2. parallel_2node_qwen   : 2 nodes (laptop b/dsh-qwen + school c/opencode-qwen) concurrent, same model
  3. serial_1node_kimi     : 1 node (azure d/claude-kimi) serial
  4. parallel_3node_mosaic : 3 heterogeneous nodes (b/dsh-qwen + c/opencode-qwen + d/claude-kimi) dynamic queue
"""

from __future__ import annotations

import argparse
import json
import queue
import threading
import time
from pathlib import Path

import httpx

from scripts.bench_bigcodebench import (
    DATA_PATH,
    build_single_prompt,
    extract_code,
    grade_official,
    load_cluster_conn,
    parse_relay_rows,
)

OUT_PATH = Path("artifacts_bench/bigcodebench_parallel_3node.json")

EXPERIMENTS = {
    "serial_1node_qwen": ["mosaic://b/dsh-qwen"],
    "parallel_2node_qwen": ["mosaic://b/dsh-qwen", "mosaic://c/opencode-qwen"],
    "serial_1node_kimi": ["mosaic://d/claude-kimi"],
    "parallel_3node_mosaic": [
        "mosaic://b/dsh-qwen",
        "mosaic://c/opencode-qwen",
        "mosaic://d/claude-kimi",
    ],
}


def dispatch_one(
    base_url: str,
    token: str,
    task: dict,
    target_uri: str,
    batch_t0: float,
    timeout_s: int = 180,
) -> dict:
    prompt = build_single_prompt(task)
    start_offset_s = round(time.monotonic() - batch_t0, 2)
    t0 = time.monotonic()

    with httpx.Client(
        base_url=base_url,
        headers={"Authorization": f"Bearer {token}"},
        timeout=60,
        trust_env=False,
    ) as client:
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

        row_task: dict = {}
        deadline = time.monotonic() + timeout_s + 5
        while time.monotonic() < deadline:
            row_task = client.get(f"/v1/tasks/{tid}", timeout=30).json()
            if row_task.get("state") in ("completed", "failed", "canceled", "rejected"):
                break
            time.sleep(1.0)
        else:
            client.post(f"/v1/tasks/{tid}/cancel", timeout=15)

    end_offset_s = round(time.monotonic() - batch_t0, 2)
    wall_s = round(time.monotonic() - t0, 2)
    text = str((row_task.get("result") or {}).get("text") or "")
    code = extract_code(text, task["entry_point"])
    passed, detail = grade_official(task, code)
    parts = target_uri.split("/")

    return {
        "task_id": task["task_id"],
        "run_id": tid,
        "node": parts[2],
        "agent": parts[-1],
        "target_uri": target_uri,
        "status": row_task.get("state"),
        "passed": passed,
        "detail": detail,
        "start_offset_s": start_offset_s,
        "end_offset_s": end_offset_s,
        "wall_s": wall_s,
    }


def run_experiment(
    name: str,
    slots: list[str],
    tasks: list[dict],
    base_url: str,
    token: str,
    timeout_s: int = 180,
) -> dict:
    print(f"\n=== START {name} (slots={len(slots)}: {', '.join(slots)}) ===", flush=True)
    before_rows = parse_relay_rows()
    before_idx = before_rows[-1]["index"] if before_rows else 0

    task_q: queue.Queue[dict] = queue.Queue()
    for t in tasks:
        task_q.put(t)

    results_lock = threading.Lock()
    task_results: list[dict] = []
    batch_t0 = time.monotonic()

    def worker(slot_uri: str):
        while True:
            try:
                task = task_q.get_nowait()
            except queue.Empty:
                return
            try:
                res = dispatch_one(base_url, token, task, slot_uri, batch_t0, timeout_s=timeout_s)
            except Exception as exc:  # noqa: BLE001
                parts = slot_uri.split("/")
                res = {
                    "task_id": task["task_id"],
                    "run_id": "",
                    "node": parts[2],
                    "agent": parts[-1],
                    "target_uri": slot_uri,
                    "status": "error",
                    "passed": False,
                    "detail": f"EXCEPTION: {type(exc).__name__}: {exc}"[:160],
                    "start_offset_s": round(time.monotonic() - batch_t0, 2),
                    "end_offset_s": round(time.monotonic() - batch_t0, 2),
                    "wall_s": 0.0,
                }
            with results_lock:
                task_results.append(res)
                mark = "PASS" if res["passed"] else "FAIL"
                print(
                    f"  [{name:21s} | {res['node']}/{res['agent']:13s}] "
                    f"{res['task_id']:16s} {mark} ({res['status']}) "
                    f"t={res['start_offset_s']:5.1f}->{res['end_offset_s']:5.1f}s "
                    f"(wall={res['wall_s']:5.2f}s) | {res['detail'][:55]}",
                    flush=True,
                )
            task_q.task_done()

    threads = [threading.Thread(target=worker, args=(uri,), daemon=True) for uri in slots]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    makespan_s = round(time.monotonic() - batch_t0, 2)
    after_rows = [r for r in parse_relay_rows() if r["index"] > before_idx]

    sum_task_wall_s = round(sum(r["wall_s"] for r in task_results), 2)
    eff_parallelism = round(sum_task_wall_s / makespan_s, 2) if makespan_s > 0 else 0.0
    pass_count = sum(1 for r in task_results if r["passed"])
    per_node_counts: dict[str, int] = {}
    for r in task_results:
        key = f"{r['node']}/{r['agent']}"
        per_node_counts[key] = per_node_counts.get(key, 0) + 1

    summary = {
        "experiment": name,
        "slots": slots,
        "concurrency": len(slots),
        "total_tasks": len(tasks),
        "pass_count": pass_count,
        "pass_rate": round(100.0 * pass_count / len(tasks), 1) if tasks else 0.0,
        "makespan_s": makespan_s,
        "sum_task_wall_s": sum_task_wall_s,
        "effective_parallelism": eff_parallelism,
        "throughput_tasks_per_min": round(len(tasks) / (makespan_s / 60.0), 2) if makespan_s > 0 else 0.0,
        "relay_calls": len(after_rows),
        "input_tokens": sum(r["input"] for r in after_rows),
        "output_tokens": sum(r["output"] for r in after_rows),
        "cost_cny": round(sum(r["cost_cny"] for r in after_rows), 5),
        "per_node_distribution": per_node_counts,
        "tasks": sorted(task_results, key=lambda x: x["start_offset_s"]),
    }
    print(
        f"=== DONE  {name:21s}: pass={pass_count}/{len(tasks)} ({summary['pass_rate']}%) "
        f"makespan={makespan_s:.2f}s sum_wall={sum_task_wall_s:.2f}s "
        f"eff_par={eff_parallelism:.2f}x cost=¥{summary['cost_cny']:.4f} "
        f"dist={per_node_counts} ===",
        flush=True,
    )
    return summary


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--limit", type=int, default=10)
    p.add_argument(
        "--experiments",
        default="serial_1node_qwen,parallel_2node_qwen,parallel_3node_mosaic,serial_1node_kimi",
    )
    args = p.parse_args()

    tasks = json.loads(DATA_PATH.read_text(encoding="utf-8"))[: args.limit]
    exp_names = [x.strip() for x in args.experiments.split(",") if x.strip()]
    base_url, token = load_cluster_conn()

    all_out = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.is_file() else {}
    for name in exp_names:
        slots = EXPERIMENTS[name]
        res = run_experiment(name, slots, tasks, base_url, token)
        all_out[name] = res
        OUT_PATH.write_text(json.dumps(all_out, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== FINAL PARALLEL MAKESPAN SUMMARY ===", flush=True)
    base_qwen = all_out.get("serial_1node_qwen", {}).get("makespan_s")
    base_kimi = all_out.get("serial_1node_kimi", {}).get("makespan_s")
    for name in exp_names:
        r = all_out[name]
        sp_q = f"{base_qwen / r['makespan_s']:.2f}x" if base_qwen and r["makespan_s"] else "-"
        sp_k = f"{base_kimi / r['makespan_s']:.2f}x" if base_kimi and r["makespan_s"] else "-"
        print(
            f"{name:22s} | slots={r['concurrency']} | pass={r['pass_count']:2d}/{r['total_tasks']} ({r['pass_rate']:4.1f}%) | "
            f"makespan={r['makespan_s']:6.2f}s | eff_par={r['effective_parallelism']:4.2f}x | "
            f"vs_qwen={sp_q:5s} | vs_kimi={sp_k:5s} | cost=¥{r['cost_cny']:.4f}",
            flush=True,
        )


if __name__ == "__main__":
    main()
