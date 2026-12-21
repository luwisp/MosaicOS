"""Lightweight 3-task benchmark comparing Single-Agent (light/heavy) vs MosaicOS Multi-Agent."""

import argparse
import json
import re
import time
import os
from pathlib import Path

import httpx

LOG_PATH = Path(os.environ.get("MOSAIC_LIVE_LOG") or "mosaic-live.log")
OUT_PATH = Path("artifacts_bench/bench_3tasks_results.json")

RELAY_RE = re.compile(
    r"^#(\d+)\s+(\S+)(?:\s+\[anthropic\])?\s+输入\s+(\d+)\s+输出\s+(\d+)\s+参考\s+¥([0-9.]+)"
)

TASKS = {
    "T1": {
        "title": "并行多源分析（订单核算 + 日志提取 + SLA函数 + 汇总）",
        "prompt": (
            "请完成以下上线前综合检查并给出最终汇总报告，其中前三项彼此独立可并行处理：\n"
            "1) 订单核算：O101=450元、O102=280元、O102重复=280元、O104退款=-120元、O105=390元，"
            "计算去重后净收入、有效订单数、退款笔数；\n"
            "2) 异常日志提取：共6条日志——[200 /health 12ms]、[502 /api/pay 910ms]、[200 /api/list 45ms]、"
            "[504 /api/checkout 1820ms]、[502 /api/pay 870ms]、[200 /api/list 38ms]，"
            "统计502与504错误次数并找出最高延迟接口；\n"
            "3) 编写一个简洁的 Python 函数 calc_sla(total, errors) 计算可用率百分比，必须处理 total<=0 边界返回 0.0；\n"
            "4) 汇总以上三项结果，输出一份简洁的上线前检查摘要。"
        ),
        "checks": [
            ("net_1000", r"1000"),
            ("err_502_2", r"502.*2|2.*502"),
            ("max_1820", r"1820"),
            ("fn_calc_sla", r"def\s+calc_sla"),
            ("guard_zero", r"total\s*<=\s*0|total\s*==\s*0"),
        ],
    },
    "T2": {
        "title": "分层流水线（清洗核算 → 校验代码与简报 → 边界漏洞审计）",
        "prompt": (
            "有一组今日订单记录：X01 金额 500 元、X02 金额 200 元、X01 重复记账 500 元、"
            "X03 退款 -150 元（无对应原订单）、X04 金额 0 元（已取消）、X05 金额 350 元。\n"
            "请按顺序完成三件事：\n"
            "1) 数据清洗与数值核算（去重后净收入、有效订单数、退款笔数）；\n"
            "2) 编写 Python 函数 reconcile(records) 实现去重与净收入计算，并整理成简洁的中文运营分析简报；\n"
            "3) 独立审计账目与代码逻辑中的边界漏洞或算术矛盾，重点排查孤立退款、零元取消单及重复单号冲突风险，给出最终审计结论。"
        ),
        "checks": [
            ("net_900", r"900"),
            ("fn_reconcile", r"def\s+reconcile"),
            ("edge_orphan_refund", r"X03|孤立|无对应|原订单"),
            ("edge_zero_cancel", r"X04|0\s*元|零元|取消"),
            ("edge_dup_conflict", r"重复|冲突|金额不一致|同单号"),
        ],
    },
    "T3": {
        "title": "跨角色工程方案（指标估算 → 令牌桶实现 → 多机失效评审）",
        "prompt": (
            "为一个日均 50,000 次请求的轻量级分布式 Agent 网关设计限流与熔断方案：\n"
            "1) 指标估算：计算平均 QPS、按 5 倍估算的常规峰值 QPS，并给出突发 50 QPS 下的令牌桶容量与单租户 P99=200ms 预算摘要；\n"
            "2) 代码与架构：编写 Python 令牌桶限流器类 TokenBucket（含 allow() 方法与基于单调时钟的令牌补充逻辑）及简洁架构说明；\n"
            "3) 独立风险评审：针对多实例部署状态一致性、系统时钟回拨、突发流量雪崩三个方面指出潜在失效模式与具体缓解措施。"
        ),
        "checks": [
            ("qps_calc", r"0\.5[789]|2\.[89]|50"),
            ("class_tb", r"class\s+TokenBucket"),
            ("monotonic", r"monotonic"),
            ("dist_state", r"Redis|共享|多实例|分布式|原子"),
            ("clock_or_burst", r"时钟|回拨|雪崩|退避|熔断"),
        ],
    },
}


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


def score_checks(text: str, checks: list[tuple[str, str]]):
    passed = []
    failed = []
    for name, pattern in checks:
        if re.search(pattern, text, re.IGNORECASE | re.DOTALL):
            passed.append(name)
        else:
            failed.append(name)
    return passed, failed


def run_one(client: httpx.Client, task_id: str, mode: str, timeout_s: int = 240):
    spec = TASKS[task_id]
    prompt = spec["prompt"]

    before_rows = parse_relay_rows()
    before_idx = before_rows[-1]["index"] if before_rows else 0
    t0 = time.monotonic()

    if mode in ("single_light", "single_heavy"):
        target_agent = "dsh-qwen" if mode == "single_light" else "dsh-glm"
        target_uri = f"mosaic://b/{target_agent}"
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
        rid = sent.json()["task_id"]
        row_task = {}
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            row_task = client.get(f"/v1/tasks/{rid}", timeout=30).json()
            if row_task.get("state") in ("completed", "failed", "canceled", "rejected"):
                break
            time.sleep(1.5)
        wall_s = round(time.monotonic() - t0, 2)
        status = row_task.get("state")
        full_text = str((row_task.get("result") or {}).get("text") or "")
        step_summaries = [
            {
                "step_id": "s1",
                "weight": "light" if mode == "single_light" else "heavy",
                "node": "b",
                "agent": target_agent,
                "status": status,
                "depends_on": [],
            }
        ]
        analysis = f"单 Agent 直接执行 ({target_agent})"
    else:
        r = client.post("/hub/v1/coordinator/runs", json={"prompt": prompt}, timeout=60)
        if r.status_code >= 400:
            raise RuntimeError(f"create_run failed {r.status_code}: {r.text}")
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
        wall_s = round(time.monotonic() - t0, 2)
        status = run.get("status")
        texts = []
        step_summaries = []
        for s in run.get("steps", []):
            ho = s.get("handoff") or {}
            part = "\n".join(
                [
                    str(ho.get("summary") or ""),
                    json.dumps(ho.get("handoff_data") or {}, ensure_ascii=False),
                    str(s.get("output") or ""),
                ]
            )
            texts.append(part)
            agent_short = (s.get("assigned_agent") or "").split("/")[-1].split("#")[0]
            step_summaries.append(
                {
                    "step_id": s["step_id"],
                    "weight": s.get("weight"),
                    "node": s.get("assigned_node"),
                    "agent": agent_short,
                    "status": s.get("status"),
                    "depends_on": s.get("depends_on") or [],
                }
            )
        full_text = "\n\n".join(texts)
        analysis = run.get("analysis", "")

    after_rows = [row for row in parse_relay_rows() if row["index"] > before_idx]
    in_tok = sum(r["input"] for r in after_rows)
    out_tok = sum(r["output"] for r in after_rows)
    cost_cny = round(sum(r["cost_cny"] for r in after_rows), 5)
    passed, failed = score_checks(full_text, spec["checks"])

    return {
        "task_id": task_id,
        "mode": mode,
        "run_id": rid,
        "status": status,
        "wall_s": wall_s,
        "relay_calls": len(after_rows),
        "input_tokens": in_tok,
        "output_tokens": out_tok,
        "cost_cny": cost_cny,
        "checks_passed": len(passed),
        "checks_total": len(spec["checks"]),
        "passed_names": passed,
        "failed_names": failed,
        "steps": step_summaries,
        "analysis": analysis,
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--task", choices=("T1", "T2", "T3", "all"), default="T1")
    p.add_argument("--mode", choices=("single_light", "single_heavy", "mosaic", "all"), default="all")
    args = p.parse_args()

    url, token = load_cluster_conn()
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    results = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.is_file() else {}

    task_ids = list(TASKS) if args.task == "all" else [args.task]
    modes = ["single_light", "single_heavy", "mosaic"] if args.mode == "all" else [args.mode]

    with httpx.Client(
        base_url=url, headers={"Authorization": f"Bearer {token}"}, timeout=60, trust_env=False
    ) as c:
        for tid in task_ids:
            results.setdefault(tid, {})
            for mode in modes:
                row = run_one(c, tid, mode)
                results[tid][mode] = row
                OUT_PATH.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
                steps_str = ", ".join(f"{s['step_id']}:{s['node']}/{s['agent']}({s['weight']})" for s in row["steps"])
                print(
                    f"[{tid} | {mode:12s}] status={row['status']} wall={row['wall_s']}s "
                    f"calls={row['relay_calls']} tok={row['input_tokens']}/{row['output_tokens']} "
                    f"cost=¥{row['cost_cny']:.4f} checks={row['checks_passed']}/{row['checks_total']} "
                    f"failed={row['failed_names']} | {steps_str}",
                    flush=True,
                )


if __name__ == "__main__":
    main()
