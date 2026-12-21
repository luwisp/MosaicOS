"""Paid native-session and cross-node handoff verification for the live demo."""

import argparse
import os
import json

from pathlib import Path

from scripts.live import ENV_FILE, cluster, wait


def api(c, path, body=None):
    return c.api("core", path, body, admin=True)


def run(c, prompt, mode, agents):
    plan = api(c, "coordinator/runs", {"prompt": prompt, "force_mode": mode})
    assert plan["status"] == "awaiting_confirm", plan["status"]
    assert [step["assigned_agent_name"] for step in plan["steps"]] == agents
    path = "coordinator/runs/" + plan["run_id"]
    api(c, path + "/confirm", {})
    finished = wait(lambda: row if (row := api(c, path))["status"] != "running" else None, 240)
    return path, finished


def verify_session(c, name):
    path, row = run(
        c,
        f"只使用 {name} 单步执行。记住会话码 753819，勿将它写入文件或摘要。"
        "先用 Mosaic 文件工具写 report.txt 内容为 281，再用读工具核对，最后调用 MCP 交接，摘要只写 281。",
        "fast",
        [name],
    )
    step = row["steps"][0]
    original = api(c, "tasks/" + step["task_id"])
    assert row["status"] == "completed", step["error"]
    assert step["handoff"]["source"] == "mcp" and step.get("lease")
    chat = api(
        c,
        path + "/steps/" + step["step_id"] + "/message",
        {
            "text": "用文件工具读 report.txt，将内容改为 282 后读回核对。只回答上轮传给你的会话码和当前文件内容。"
        },
    )
    updated = chat["steps"][0]
    reply = updated["sub_messages"][-1]
    resumed = api(c, "tasks/" + reply["meta"]["task_id"])
    assert "753819" in reply["content"] and "282" in reply["content"], reply["content"]
    assert resumed["result"]["harness_session_id"] == original["result"]["harness_session_id"]
    assert updated["task_id"] == step["task_id"] and updated["handoff"] == step["handoff"]
    return {"agent": name, "run": row, "original": original, "resumed": resumed}


def verify_chain(c):
    _, row = run(
        c,
        "严格分成两步，第二步依赖第一步。第一步仅由 dsh-qwen 执行。"
        "用 Mosaic 工具将 128+45+128-20 的结果写入 orders.txt，读回，"
        "使用 MCP 交接净收入和退款 1 笔。第二步仅由 opencode-qwen 执行。"
        "读取上游交接撰写一句日报，用 Mosaic 工具在本次会话中保存为 daily.txt，读回，并通过 MCP 交接。"
        "第二步的前提数值只能来自上游交接。",
        "plan",
        ["dsh-qwen", "opencode-qwen"],
    )
    assert row["status"] == "completed", [(step["status"], step["error"]) for step in row["steps"]]
    first, last = row["steps"]
    assert first["lease"]["host_id"] == "local" and last["lease"]["host_id"] == c.env.get("MOSAIC_C_HOST", "local")
    assert first["step_id"] in last["depends_on"]
    assert first["handoff"]["source"] == last["handoff"]["source"] == "mcp"
    assert "281" in last["handoff"]["summary"]
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--paid", action="store_true", required=True)
    parser.add_argument("--env-file", type=Path, default=ENV_FILE)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--chain", action="store_true")
    parser.add_argument("agents", nargs="*")
    parser.add_argument("--executor", default=os.getenv("MOSAIC_EXECUTOR_SSH"))
    args = parser.parse_args()
    if not args.executor:
        parser.error("--executor or MOSAIC_EXECUTOR_SSH is required")
    if not args.chain and not args.agents:
        args.agents = ["dsh-qwen", "dsh-glm", "opencode-qwen", "opencode-glm"]
    results = {}
    with (
        args.output.open("x", encoding="utf-8") as out,
        cluster(args.executor, args.env_file, 64) as (c, gate),
    ):
        try:
            if args.chain:
                results["chain"] = verify_chain(c)
            for name in args.agents:
                results[name] = verify_session(c, name)
            results["remaining_leases"] = len(api(c, "scheduler/snapshot")["leases"])
            assert not results["remaining_leases"]
        finally:
            json.dump({"results": results, "calls": gate.calls}, out, ensure_ascii=False, indent=2)
    print("Harness verification passed")


if __name__ == "__main__":
    main()
