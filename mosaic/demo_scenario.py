"""Deterministic fixture for the offline coordinator walkthrough."""

PROMPT = "请完成上线前综合检查：并行核算订单、分析接口日志、验证可用率公式，然后汇总上线报告。"
ORDERS = (450, 280, -120, 390)
LOGS = ((200, 12), (502, 910), (504, 1820), (502, 870))
STEPS = (
    ("核算订单", "calculation", f"对已去重的金额 {ORDERS} 合计净收入，统计退款笔数。"),
    ("分析接口日志", "extract", f"从样例日志（状态码，延迟毫秒）{LOGS} 提取错误次数和最大延迟。"),
    ("验证可用率公式", "code", "验证 20 个请求有 2 个错误时的可用率，以及零请求的边界结果。"),
    ("汇总上线报告", "summary", "汇总前三步交接结果，输出上线检查报告。"),
)


def plan():
    return {
        "mode": "plan",
        "analysis": "离线示例使用确定性规则拆分任务。前三项可并行，汇总报告等待三份结果。",
        "steps": [
            {
                "step_id": f"s{i}",
                "title": title,
                "instruction": instruction,
                "required_capabilities": [capability],
                "weight": "light",
                "resources": {"cpu_m": 100, "mem_mib": 64, "gpu_mib": 0},
                "depends_on": ["s1", "s2", "s3"] if i == 4 else [],
            }
            for i, (title, capability, instruction) in enumerate(STEPS, 1)
        ],
    }


def result(agent, prompt):
    outputs = {
        "demo-orders": f"净收入 {sum(ORDERS)} 元，退款 {sum(x < 0 for x in ORDERS)} 笔。",
        "demo-logs": f"异常 {sum(status >= 500 for status, _ in LOGS)} 次，最大延迟 {max(ms for _, ms in LOGS)} 毫秒。",
        "demo-sla": f"可用率 {(20 - 2) / 20:.0%}，零请求时返回 0%。",
    }
    if agent == "demo-report":
        upstream = prompt.partition("上游交接信息：")[2].split("\n\n", 1)[0]
        if not upstream:
            raise ValueError("汇总任务缺少上游结果")
        return "上线检查报告\n" + upstream.strip()
    return outputs[agent]
