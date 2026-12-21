"""Redraw M5 PNG and SVG figures from completed JSON runs, offline."""

import argparse
import hashlib
import json
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
from matplotlib import font_manager, ticker
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Rectangle

ROOT = Path(__file__).resolve().parents[1] / "benchmarks"
BLUE, AMBER, SLATE = "#235DC1", "#BE560F", "#56718C"
INK, MUTED, RULE = "#162938", "#546778", "#DFE6EF"


def theme(font):
    candidates = (
        [font]
        if font
        else [
            "Noto Sans CJK SC",
            "Noto Sans CJK JP",
            "Microsoft YaHei",
            "PingFang SC",
            "WenQuanYi Zen Hei",
        ]
    )
    installed = {f.name for f in font_manager.fontManager.ttflist}
    chosen = next((f for f in candidates if f in installed), None)
    if not chosen:
        raise SystemExit("Install Noto Sans CJK or supply --font NAME (Chinese glyphs required)")
    plt.rcParams.update(
        {
            "font.family": chosen,
            "figure.facecolor": "white",
            "text.color": INK,
            "axes.labelcolor": MUTED,
            "axes.unicode_minus": False,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.spines.left": False,
            "axes.edgecolor": RULE,
            "axes.axisbelow": True,
            "grid.color": RULE,
            "grid.linewidth": 0.7,
            "xtick.color": MUTED,
            "ytick.color": MUTED,
            "xtick.major.size": 0,
            "ytick.major.size": 0,
            "xtick.major.pad": 7,
            "ytick.major.pad": 6,
            "svg.hashsalt": "mosaicos",
            "svg.fonttype": "path",
        }
    )


def line(fig, x1, x2, y, color=RULE, width=0.8, style="-"):
    fig.add_artist(
        Line2D([x1, x2], [y, y], color=color, lw=width, ls=style, transform=fig.transFigure)
    )


def page(doc, title, subtitle, note):
    fig = plt.figure(figsize=(13, 6.5))
    fig.text(
        0.047,
        0.917,
        f"MosaicOS     /     BENCH  {doc['benchmark']:02}",
        size=12,
        weight="bold",
        color=BLUE,
    )
    fig.text(0.047, 0.832, title, size=22, weight="bold")
    fig.text(0.047, 0.776, subtitle, size=11.3, color=MUTED)
    line(fig, 0.047, 0.953, 0.734)
    line(fig, 0.047, 0.953, 0.13)
    fig.text(0.047, 0.082, note, size=10.5)
    return fig


def panel(fig, x, width, title):
    ax = fig.add_axes((x, 0.264, width, 0.355))
    ax.grid(axis="y")
    ax.set_title(title, loc="left", weight="bold", size=13, pad=20)
    return ax


def table(fig, xs, title, header, data, styles):
    fig.text(xs[0], 0.665, title, weight="bold", size=13)
    for x, label in zip(xs[1:], header, strict=True):
        fig.text(x, 0.59, label, ha="right", color=MUTED, size=10)
    for i, ((color, style), row) in enumerate(zip(styles, data, strict=True)):
        y = 0.514 - i * 0.085
        line(fig, xs[0], xs[-1], y + 0.052)
        line(fig, xs[0], xs[0] + 0.025, y + 0.009, color, 2.9, style)
        fig.text(xs[0] + 0.036, y, row[0], weight="bold", color=color, size=10.7)
        for x, value in zip(xs[1:], row[1:], strict=True):
            fig.text(x, y, value, ha="right", size=11.6)


def fmt(value):
    return f"{value:.2f}" if abs(value) < 10 else f"{value:.1f}"


def ipc(doc):
    groups = doc["groups"]
    count = len(groups[0]["rows"])
    relay = "跨机" if doc["params"]["ssh"] else "回环"
    fig = page(
        doc,
        "本机与跨机 IPC 延迟" if relay == "跨机" else "本机与回环中继 IPC 延迟",
        f"每组 {count} 次 Mock 回显，单路串行请求。同步调用收到结果后返回，异步调用先返回任务编号。",
        "异步完成时间包含查询终态的等待。每秒请求数按完成时间的均值折算，不包含建连和预热。",
    )
    ax = panel(fig, 0.09, 0.335, "端到端延迟的累计分布")
    data, styles = [], []
    for g in groups:
        color = AMBER if g["remote"] else BLUE
        style = "-" if g["blocking"] else (0, (3, 1.6))
        styles.append((color, style))
        label = (relay if g["remote"] else "本机") + ("同步" if g["blocking"] else "异步")
        values = sorted(r["completion_ms"] for r in g["rows"])
        ax.step(
            values,
            [(i + 1) / len(values) for i in range(len(values))],
            where="post",
            color=color,
            ls=style,
            lw=2.1,
        )
        s = g["summary"]
        v = [
            s["submit_ms"]["p50"],
            *[s["completion_ms"][k] for k in ("p50", "p95", "p99")],
            s["req_s"],
        ]
        data.append([label, *map(fmt, v)])
    ax.set_xscale("log")
    ax.xaxis.set_major_formatter(ticker.StrMethodFormatter("{x:g}"))
    ax.xaxis.set_minor_locator(ticker.NullLocator())
    ax.set_ylim(0, 1.025)
    ax.yaxis.set_major_formatter(ticker.PercentFormatter(xmax=1, decimals=0))
    ax.set_xlabel("完成时间（ms，对数刻度）", labelpad=8)
    table(
        fig,
        [0.475, 0.654, 0.736, 0.806, 0.878, 0.953],
        "提交与完成时间（ms）及串行吞吐",
        ["提交 P50", "完成 P50", "完成 P95", "完成 P99", "请求/秒"],
        data,
        styles,
    )
    return fig


def legend(fig, labels):
    for i, (color, label) in enumerate(zip([SLATE, BLUE], labels, strict=True)):
        x = 0.728 + 0.119 * i
        fig.add_artist(Rectangle((x, 0.855), 0.012, 0.024, color=color, transform=fig.transFigure))
        fig.text(x + 0.021, 0.856, label, size=11, weight="bold", color=color)


def pairs(ax, labels, values):
    n = len(labels)
    for index, (color, vals) in enumerate(zip([SLATE, BLUE], values, strict=True)):
        bars = ax.bar([i + (index - 0.5) * 0.392 for i in range(n)], vals, width=0.345, color=color)
        ax.bar_label(
            bars,
            labels=[str(round(v)) if v >= 100 else fmt(v) for v in vals],
            padding=4,
            color=color,
            weight="bold",
            size=9.2,
        )
    ax.set_xticks(range(n), labels)
    ax.set_ylim(top=max(max(row) for row in values) * 1.22 + 1e-6)
    ax.yaxis.set_major_locator(ticker.MaxNLocator(nbins=5))


def queue(doc):
    groups = doc["groups"]
    stats = {(g["slots"], g["policy"]): g["summary"] for g in groups}
    slots = sorted({g["slots"] for g in groups})
    low = [r for g in groups if g["policy"] == "mlfq" for r in g["rows"] if r["delay_ms"] == 300]
    boosted = sum(
        (r["effective_priority"] is not None and r["effective_priority"] < 2) for r in low
    )
    fig = page(
        doc,
        "调度策略与节点并发槽位",
        f"每组 {len(groups[0]['rows'])} 个任务，按同一顺序提交。短任务占 70%（20 ms），长任务占 30%（300 ms）。",
        f"MLFQ 的 {len(low)} 个长任务全部完成，其中 {boosted} 个在派发前获得优先级提升。等待从入队计至派发，响应从入队计至终态。",
    )
    legend(fig, ["FIFO", "MLFQ"])
    for x, key, metric, label in [
        (0.085, "short_wait_ms", "mean", "短任务平均等待（ms）"),
        (0.394, "short_response_ms", "p95", "短任务 P95 响应（ms）"),
        (0.709, "long_wait_ms", "max", "长任务最长等待（ms）"),
    ]:
        ax = panel(fig, x, 0.246, label)
        pairs(
            ax,
            [f"{n} 槽" for n in slots],
            [[stats[n, p][key][metric] for n in slots] for p in ("fifo", "mlfq")],
        )
    return fig


def partition(doc):
    groups = doc["groups"]
    rows = [r for g in groups for r in g["rows"]]
    expected, done, seen, added = (
        sum(r[k] for r in rows) for k in ("attempts", "success", "received", "replay_inserted")
    )
    fig = page(
        doc,
        "Core 中断后的本机自治与对账",
        f"强制终止 Core 共 {len(rows)} 次。断网期间本机成功 {done:,} / {expected:,} 次，恢复后接收 {seen:,} 条，向数据库副本重放后新增 {added:,} 条。",
        "降级耗时从强制终止计至观测到本机自治。对账仅计 RECONCILING 至 CONNECTED 的审计间隔。横线与标注为中位数。",
    )
    for x, title, category, key, unit, factor, color in [
        (0.08, "切换为本机自治的耗时（s）", "heartbeat", "loss_s", "s 心跳", 1, BLUE),
        (0.56, "恢复连接后的对账耗时（ms）", "depth", "reconcile_s", " 条", 1000, AMBER),
    ]:
        ax = panel(fig, x, 0.392, title)
        categories = sorted({g[category] for g in groups})
        all_values = []
        for i, value in enumerate(categories):
            values = [factor * r[key] for g in groups if g[category] == value for r in g["rows"]]
            all_values.extend(values)
            ax.scatter(
                [i + ((j * 11) % 31 - 15) * 0.014 for j in range(len(values))],
                values,
                color=color,
                alpha=0.5,
                s=24,
                lw=0,
            )
            med = statistics.median(values)
            ax.hlines(med, i - 0.25, i + 0.25, color=INK, lw=1.7)
            ax.annotate(
                fmt(med),
                (i, max(values)),
                xytext=(0, 9),
                textcoords="offset points",
                color=color,
                ha="center",
                weight="bold",
            )
        ax.set_xlim(-0.53, len(categories) - 0.47)
        ax.set_xticks(range(len(categories)), [f"{v} {unit.strip()}" for v in categories])
        ax.set_ylim(0, max(all_values) * 1.2)
        ax.yaxis.set_major_locator(ticker.MaxNLocator(nbins=5))
    return fig


def cpu_intervals(samples):
    # Average over adjacent 200 ms to reduce Linux tick quantization noise.
    for i in range(2, len(samples)):
        left, right = samples[i - 2], samples[i]
        yield right["t_s"], 100 * (right["cpu_s"] - left["cpu_s"]) / (right["t_s"] - left["t_s"])


def scale(doc):
    groups = doc["groups"]
    stats = [g["summary"] for g in groups]
    faults = [r for g in groups for r in g["faults"]]
    tests = []
    for kind, label in (
        ("deadlock", "死锁"),
        ("hop", "超跳"),
        ("rate", "限流"),
        ("spawn", "取消与回收"),
    ):
        matches = [r for r in faults if r["fault"] == kind]
        tests.append(f"{label} {sum(r['ok'] for r in matches)}/{len(matches)}")
    tracked = sum(g["cleanup"]["tracked"] for g in groups)
    orphans = sum(s["orphans"] for s in stats)
    zombies = sum(s["zombies"] for s in stats)
    fig = page(
        doc,
        "三节点并发下的 Core 资源占用",
        f"同机三个独立 Daemon，每组并发发送 {doc['params']['rounds']} 轮，每个 Agent 每轮发起 1 次跨节点请求。表中 CPU 取时段均值，单核满载记为 100%。",
        "    ·    ".join(tests)
        + f"    |    共追踪 {tracked} 个进程，结束后孤儿 {orphans}，僵尸 {zombies}。",
    )
    cpu = panel(fig, 0.077, 0.258, "Core CPU 占用（%）")
    rss = panel(fig, 0.402, 0.258, "Core 驻留内存（MiB）")
    styles = [(color, "-") for color in (SLATE, BLUE, AMBER)]
    data = []
    for g, (color, _) in zip(groups, styles, strict=True):
        trace = g["resources"]
        cpu.plot(*zip(*cpu_intervals(trace), strict=True), color=color, lw=1.8)
        rss.plot([r["t_s"] for r in trace], [r["rss_mib"] for r in trace], color=color, lw=1.8)
        s = g["summary"]
        data.append(
            [
                str(g["agents"]),
                fmt(s["req_s"]),
                fmt(s["core_cpu_mean_pct"]),
                fmt(s["core_rss_peak_mib"]),
            ]
        )
    cpu.set_ylim(0, max(105, cpu.get_ylim()[1]))
    rss.yaxis.set_major_formatter(ticker.FormatStrFormatter("%.1f"))
    for ax in cpu, rss:
        ax.set_xlabel("运行时间（s）", labelpad=8)
        ax.set_xlim(left=0)
        ax.xaxis.set_major_locator(ticker.MaxNLocator(5))
        ax.yaxis.set_major_locator(ticker.MaxNLocator(5))
    table(
        fig,
        [0.706, 0.831, 0.893, 0.956],
        "并发数与吞吐",
        ["请求/秒", "CPU (%)", "峰值 MiB"],
        data,
        styles,
    )
    fig.text(0.706, 0.59, "Agent", size=10, color=MUTED)
    return fig


def harness(doc):
    groups = {g["label"]: g["rows"] for g in doc["groups"]}
    kinds = ["CLI", "PTY"]
    fig = page(
        doc,
        "Harness 的流式转发开销",
        f"每组 {len(next(iter(groups.values())))} 次，比较直接执行与经 Daemon、适配器和 SSE 的中位数。PTY 组使用 dsh 终端回退路径。",
        "驻留增量在命令完成后统计。直接组进程已退出，转发组包含 Daemon、监督进程与 Worker。括号内为中位数之差。",
    )
    legend(fig, ["直接执行", "经 SSE"])
    for x, title, key, unit in [
        (0.08, "首字节耗时（ms）", "first_byte_ms", "ms"),
        (0.56, "驻留内存增量（MiB）", "rss_mib", "MiB"),
    ]:
        values = [
            [statistics.median(row[key] for row in groups[k + " " + way]) for k in kinds]
            for way in ("direct", "via SSE")
        ]
        labels = [
            f"{name}  ({values[1][i] - values[0][i]:+.2f} {unit})" for i, name in enumerate(kinds)
        ]
        pairs(panel(fig, x, 0.392, title), labels, values)
    return fig


def summarize(doc, source, sha):
    def medians(groups):
        return {
            g["label"]: {
                "n": len(g["rows"]),
                **{
                    f"{key}_p50": statistics.median(r[key] for r in g["rows"])
                    for key in ["first_byte_ms", "rss_mib"]
                },
            }
            for g in groups
        }

    number = doc["benchmark"]
    groups = doc["groups"]
    identity = json.dumps(doc["hashes"], sort_keys=True, separators=(",", ":")).encode()
    report = {
        "benchmark": number,
        "source": source,
        "sha256": sha,
        "source_tree_sha256": hashlib.sha256(identity).hexdigest(),
        "groups": medians(groups) if number == 5 else {g["label"]: g["summary"] for g in groups},
    }
    if number == 2:
        by_policy = {(g["slots"], g["policy"]): g["summary"] for g in groups}
        compare = {}
        for n in sorted({g["slots"] for g in groups}):
            a, b = by_policy[n, "fifo"], by_policy[n, "mlfq"]
            compare[n] = {
                "short_response_p95_reduction_pct": 100
                * (1 - b["short_response_ms"]["p95"] / a["short_response_ms"]["p95"]),
                "long_wait_max_increase_ms": b["long_wait_ms"]["max"] - a["long_wait_ms"]["max"],
            }
        report["mlfq_vs_fifo_by_slots"] = compare
    elif number == 3:
        report["totals"] = {
            k: sum(g["summary"][k] for g in groups)
            for k in ("success", "attempts", "received", "replay_inserted")
        }
        for key, by in [
            ("loss_s", "heartbeat"),
            ("reconcile_s", "depth"),
            ("reconnect_s", "depth"),
        ]:
            report[f"{key}_p50_by_{by}"] = {
                v: statistics.median(r[key] for g in groups if g[by] == v for r in g["rows"])
                for v in sorted({g[by] for g in groups})
            }
    elif number == 4:
        report["totals"] = {
            "tracked": sum(g["cleanup"]["tracked"] for g in groups),
            **{
                k: sum(g["summary"][k] for g in groups)
                for k in ("completed", "attempts", "faults_ok", "orphans", "zombies")
            },
        }
    elif number == 5 and "model_supplement" in doc:
        report["model_supplement"] = medians(doc["model_supplement"]["groups"])
    return report


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument(
        "files", type=Path, nargs="*", help="default: latest completed run per benchmark"
    )
    cli.add_argument("--output", type=Path, default=ROOT / "figures")
    cli.add_argument("--font")
    cli.add_argument(
        "--summary", type=Path, help="write machine-readable metrics for these figures"
    )
    args = cli.parse_args()
    theme(args.font)
    sources = {}
    for path in args.files or sorted((ROOT / "results").glob("*.json")):
        raw = path.read_bytes()
        doc = json.loads(raw)
        if not doc.get("complete", doc.get("benchmark") == 5):
            if args.files:
                cli.error(f"unfinished run: {path}")
            continue
        if args.files and doc["benchmark"] in sources:
            cli.error(f"duplicate benchmark: {path}")
        sources[doc["benchmark"]] = (doc, path.name, hashlib.sha256(raw).hexdigest())
    if not sources:
        cli.error("no completed measurements found")
    args.output.mkdir(exist_ok=True, parents=True)
    for number, (doc, source, sha) in sorted(sources.items()):
        fig = {1: ipc, 2: queue, 3: partition, 4: scale, 5: harness}[number](doc)
        fig.text(
            0.047,
            0.033,
            f"数据文件   {source}       /       SHA-256   {sha[:16]}",
            size=8.9,
            color=MUTED,
        )
        for ext in ("png", "svg"):
            path = args.output / f"bench-{number}.{ext}"
            fig.savefig(path, dpi=175, metadata={"Date": None} if ext == "svg" else {})
            print(path)
        plt.close(fig)
    if args.summary:
        reports = [summarize(*sources[number]) for number in sorted(sources)]
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        args.summary.write_text(
            json.dumps(reports, allow_nan=False, indent=2, ensure_ascii=False) + "\n"
        )
        print(args.summary)


if __name__ == "__main__":
    main()
