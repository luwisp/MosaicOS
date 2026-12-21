"""Disposable SSH lab. Model credentials are injected into Core alone."""

import asyncio
import os
import tempfile
import time
import uuid
from pathlib import Path

from mosaic.goals import Goal, GoalBudget
from mosaic.runs import END
from scripts.cluster import wait
from scripts.ssh_cluster import SSHCluster


def credential():
    if key := os.getenv("DEEPSEEK_API_KEY"):
        return key
    path = Path.home() / ".dsh" / ".credentials.yaml"
    key = next(
        (
            line.partition(":")[2].strip().strip("'").strip('"')
            for line in path.read_text().splitlines()
            if line.strip().startswith("DEEPSEEK_API_KEY:")
        ),
        "",
    )
    if not key:
        raise RuntimeError("Missing local DeepSeek credential")
    return key


def upload(c, kind, pairs, transfer=True):
    return [
        c.api(
            "b",
            "assets",
            dict(
                kind=kind,
                node=node,
                name=kind + "-" + uuid.uuid4().hex[:8],
                value=value,
                transfer=transfer,
            ),
            admin=True,
        )["asset_id"]
        for node, value in pairs
    ]


def until(c, rid, states, timeout=181):
    def check():
        r = c.api("b", "runs/" + rid)
        if r["state"] in END | set(states):
            return r

    return wait(check, timeout)


def development(c):
    orders = upload(
        c,
        "orders",
        [
            ("b", [["k", "苏", 125, 2], ["h", "鲁", 90, 1]]),
            ("c", [["k", "苏", 175, 3], ["r", "鲁", -25, 2]]),
        ],
    )
    text = upload(c, "text", [("b", "pear Pear lemon"), ("c", "lemon lime pear")])
    goal = "合并订单，按最新版本去重，按地区统计收入（分）和有效单数，列出退款单号，另统计留言高频词前 2 及次数，生成一份可下载的 JSON 报告。"
    r = c.api(
        "b",
        "goals",
        dict(request_id=uuid.uuid4().hex, goal=goal, asset_ids=orders + text),
        admin=True,
        status=202,
    )
    r = until(c, r["run_id"], ["needs_input"])
    print(r["planner"], r["state"], r["usage"], r.get("error"), flush=True)
    if r["state"] == "completed":
        body = c.http.get(
            c.url("b") + f"/v1/runs/{r['run_id']}/artifacts/{r['name']}",
            headers={"Authorization": "Bearer " + c.token},
        )
        body.raise_for_status()
        r["download"] = body.json()
        r["correct"] = r["download"] == {
            "totals": {"count": 3, "unit": "分", "totals": {"苏": 175, "鲁": 65}},
            "refunds": ["r"],
            "top": [["pear", 3], ["lemon", 2]],
        }
        print(r["correct"], r["download"], flush=True)
    return [r]


class Lab(SSHCluster):
    def __init__(self, remote=None, trial=False, policy="S5", planner="G1", model=False):
        self.tmp = tempfile.TemporaryDirectory(prefix="mosaic-lab-")
        super().__init__(self.tmp.name, {"c": remote} if remote else {})
        self.remote_timeout = 10800
        self.remote = remote
        self.trial = trial
        self.env.update(
            MOSAIC_PLANNER=planner, MOSAIC_DISPATCH=policy, MOSAIC_TRIAL=str(int(trial))
        )
        self.env.pop("DEEPSEEK_API_KEY", None)
        self.key = credential() if model else None
        if model:
            from eval.isolation import DEFAULT_IMAGE, image_id

            self.env.update(
                MOSAIC_JUDGE_IMAGE=image_id(DEFAULT_IMAGE), MOSAIC_RUN_MODEL="deepseek-flash"
            )
            self.evaluation = True

    def start(self, key):
        if key == "core" and self.key:
            self.env["DEEPSEEK_API_KEY"] = self.key
        try:
            super().start(key)
        finally:
            self.env.pop("DEEPSEEK_API_KEY", None)

    def __enter__(self):
        try:
            for k in ("core", "b", "c"):
                self.start(k)
            self.registered()
            return self
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def registered(self):
        def check():
            for key, proc in self.procs.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"{key} exited: {proc.returncode}")
            if len(self.api("core", "discover")) != 4:
                return False
            return self.api("core", "scheduler/snapshot")

        return wait(check, 160)

    def __exit__(self, kind, error, tb):
        if (
            error is not None
            or kind is None
            and any(p.poll() is not None for p in self.procs.values())
        ):
            print((self.data / "services.log").read_text()[-1200:])
        try:
            self.close()
        finally:
            self.tmp.cleanup()

    def reset(self, policy, planner="G1"):
        if self.api("core", "scheduler/snapshot")["leases"]:
            raise RuntimeError("Unreconciled work before reset")
        self.stop("core")
        (self.data / "core").rename(self.data / uuid.uuid4().hex)
        self.env.update(MOSAIC_PLANNER=planner, MOSAIC_DISPATCH=policy)
        self.start("core")
        self.registered()

    def capacity(self):
        snap = self.registered()
        return (
            snap
            if len(snap["hosts"]) == 2
            and not snap["leases"]
            and not snap["ready"]
            and all(
                not h["development"]
                and h["grantable"]["mem_mib"] >= 2048
                and h["grantable"]["cpu_m"] >= 2000
                for h in snap["hosts"]
            )
            else False
        )

    def batch(self, workload, seed, policy):
        if not self.trial:
            raise RuntimeError("Trial cluster required")
        if self.env["MOSAIC_DISPATCH"] != policy or self.api("core", "runs"):
            self.reset(policy)
        wait(self.capacity, 60)
        res = self.http.post(
            self.url("core") + "/internal/trace",
            json=dict(workload=workload, seed=seed),
            headers={"Authorization": "Bearer " + self.admin},
            timeout=198,
        )
        res.raise_for_status()
        wait(self.capacity, 60)
        return res.json()


async def run_batch(goals, workload, seed):
    from scripts.bench_dispatch import trace

    if goals.items or not goals.trial:
        raise ValueError("One batch per clean Core")
    targets = trace(workload, seed)
    samples = []
    start = time.monotonic_ns()

    async def monitor():
        while True:
            samples.append(dict(ts_ns=time.monotonic_ns(), **goals.placement.snapshot()))
            await asyncio.sleep(0.25)

    sampler = asyncio.create_task(monitor())
    runs = []
    try:
        for target in targets:
            delay = (start + target["arrival_ms"] * 1_000_000 - time.monotonic_ns()) / 1e9
            if delay > 0:
                await asyncio.sleep(delay)
            r, _ = goals.create(
                Goal(
                    request_id=uuid.uuid4().hex,
                    goal="受控负载",
                    budget=GoalBudget(timeout_s=120),
                    deadline=time.time() + 120 - (time.monotonic_ns() - start) / 1e9,
                ),
                trial=target,
            )
            r.update(i=target["i"], planned_ns=start + target["arrival_ms"] * 1_000_000)
            runs.append(r)
        await asyncio.gather(*(goals.tasks[r["run_id"]] for r in runs))
    finally:
        sampler.cancel()
        await asyncio.gather(sampler, return_exceptions=True)
    for r in runs:
        r["completed_ns"] = r["ended_ns"]
        for s in r["steps"]:
            s.update(start_ns=s.get("daemon_start_ns"), end_ns=s.get("daemon_end_ns"))
    events = [e for r in runs for e in goals.placement.events(r["run_id"])]
    samples.append(dict(ts_ns=time.monotonic_ns(), **goals.placement.snapshot()))
    return dict(runs=runs, samples=samples, events=sorted(events, key=lambda e: e["at_ns"]))
