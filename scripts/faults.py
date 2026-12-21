"""E7 event-triggered process tests. Fault hooks live only in this test launcher."""

import asyncio
import hashlib
import json
import os
import sqlite3
import tempfile
import time
import uuid
from pathlib import Path

from mosaic import api, assets, gateway
from mosaic.core import Core
from mosaic.runs import END
from scripts.cluster import Cluster, wait
from scripts.lab import upload, until

NAMES = (
    "cycle",
    "stale_heartbeat",
    "disconnect",
    "cancel",
    "branch_restart",
    "tamper",
    "lost_receipt",
    "conflict",
)


def install(service, scenario, root):
    def mark(point, **detail):
        p = root / point
        if p.exists():
            return False
        with p.open("x") as f:
            json.dump(dict(point=point, **detail), f)
        return True

    if not isinstance(service, Core):
        if scenario == "cancel":
            original = service.request

            async def hold(path, *args, **kw):
                out = await original(path, *args, **kw)
                if path == "/internal/started":
                    mark("running-" + service.node, lease=args[0]["lease_id"])
                    await asyncio.Event().wait()
                return out

            service.request = hold
        return
    g = service.goals
    p = g.placement

    def hit(**detail):
        return mark("injection", leases=list(p.leases.values()), **detail)

    if scenario == "cycle":
        g.planner = "G2"

        async def bad(prompt, record):
            hit(tool="plan")
            return {
                "kind": "plan",
                "steps": [
                    {"id": "foo", "tool": "answer", "in": {"sum": "bar.out"}},
                    {"id": "bar", "tool": "answer", "in": {"sum": "foo.out"}},
                ],
                "deliver": [{"ref": "bar.out", "mode": "answer", "format": "json"}],
            }

        gateway.invoke = bad
    if scenario in {"stale_heartbeat", "disconnect"}:
        claim = p.claim

        def inject(lid, node, boot):
            if node == "c" and not (root / "injection").exists():
                state = p.nodes[node]
                if scenario == "stale_heartbeat":
                    bad = dict(state["sample"], mem_mib=10**7)
                    assert not p.update(node, boot, state["seq"], bad, [], state["tools"], 16)
                    assert state == p.nodes[node] and state["sample"]["mem_mib"] < 10**7
                    state["received_ns"] -= 7_000_000_000
                else:
                    p.disconnect(node)
                assert not claim(lid, node, boot)
                hit(rejected=lid, seq=state["seq"])
                return False
            return claim(lid, node, boot)

        p.claim = inject
    if scenario == "cancel":
        receipt = service.receipt

        def duplicate(data):
            if data.task.id not in g.pending:
                return receipt(data)
            lid = g.pending[data.task.id]
            before = p.leases[lid]["state"]
            result = receipt(data)
            again = receipt(data)
            hit(status=before, duplicate_accepted=again["accepted"], lid=lid)
            return result

        service.receipt = duplicate
    if scenario == "branch_restart":
        save = g.save

        def kill_after_save(r, kind, step=None, **kwargs):
            save(r, kind, step, **kwargs)
            if kind == "step_completed" and hit(
                step=step["id"], completed=sum(s["state"] == "passed" for s in r["steps"])
            ):
                os._exit(73)

        g.save = kill_after_save
    if scenario == "tamper":
        decide = g.decide

        def change(r, aid, approve):
            s = next(s for s in r["steps"] if s["tool"] == "artifact.prepare")
            replacement = assets.store(g.db, {"sum": -999})
            hit(before=s["sha256"], after=replacement["sha256"])
            s["output"].update(replacement)
            return decide(r, aid, approve)

        g.decide = change
    if scenario == "lost_receipt":
        receipt = service.receipt

        def lost(data):
            lid = g.pending.get(data.task.id)
            if (
                lid
                and p.leases[lid]["tool"] == "commit"
                and hit(tid=data.task.id, already_written=ledger(root))
            ):
                os._exit(73)
            return receipt(data)

        service.receipt = lost


def ledger(root):
    with sqlite3.connect(root / "b/daemon.db") as db:
        return db.execute(
            "SELECT target,run_id,digest,status,commits FROM shared_commits ORDER BY target"
        ).fetchall()


def evidence(c):
    outdir = c.data / "b/runs/shared"
    return dict(
        ledger=ledger(c.data),
        files={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in outdir.glob("*")},
        leases=c.api("core", "scheduler/snapshot")["leases"],
    )


def scenario_run(c, name):
    c.service_module = "scripts.faults"
    c.env.update(MOSAIC_PLANNER="G1", MOSAIC_FAULT=name, MOSAIC_FAULT_ROOT=str(c.data))
    c.env.pop("DEEPSEEK_API_KEY", None)
    for key in ["core", "b", "c"]:
        c.start(key)
    wait(lambda: len(c.api("core", "discover")) == 4)
    ids = upload(c, "numbers", [("b", [14, -2]), ("c", [5])])
    start = time.monotonic()
    before = evidence(c)
    shared = name in ("tamper", "lost_receipt", "conflict")
    goal = (
        "两地整数合计，经我批准后新建共享报告"
        if shared
        else "两地整数合计，生成 JSON 报告"
        if name == "branch_restart"
        else "请直接回答两地整数总和"
    )

    def submit():
        return c.api(
            "core",
            "goals",
            dict(
                request_id=uuid.uuid4().hex,
                asset_ids=ids,
                goal=goal,
                publish="new.json" if shared else None,
            ),
            admin=True,
            status=202,
        )["run_id"]

    def decide(r, status=200):
        return c.api(
            "core",
            "runs/" + r["run_id"] + "/decision",
            dict(approval_id=r["approval"]["approval_id"], approve=True),
            admin=True,
            status=status,
        )

    def action(r, verb):
        return c.api(
            "core",
            "runs/" + r["run_id"] + "/" + verb,
            dict(expected_version=r["version"]),
            admin=True,
        )

    rid = submit()
    runs = [rid]
    marker = c.data / "injection"
    if name == "cancel":
        wait(lambda: all((c.data / ("running-" + n)).exists() for n in "bc"))
        action(c.api("core", "runs/" + rid), "cancel")
        wait(marker.exists)
    if shared:
        pending = until(c, rid, ["wait_approval"], 15)
        if name == "conflict":
            runs.append(submit())
            second = until(c, runs[-1], ["wait_approval"], 15)
            marker.write_text(
                json.dumps(
                    {"point": "concurrent_approvals", "runs": runs, "leases": evidence(c)["leases"]}
                )
            )
            from concurrent.futures import ThreadPoolExecutor

            # Release both approval barriers in the same window.
            with ThreadPoolExecutor(2) as pool:
                list(pool.map(decide, [pending, second]))
        elif name == "tamper":
            assert decide(pending, 409)["code"] == "STALE_APPROVAL"
            action(c.api("core", "runs/" + rid), "cancel")
        else:
            decide(pending)
    if name in ("lost_receipt", "branch_restart"):
        assert c.procs.pop("core").wait(15) == 73
        c.start("core")
        wait(lambda: len(c.api("core", "discover")) == 4)
        paused = c.api("core", "runs/" + rid)
        assert paused["state"] == "paused"
        action(paused, "resume")
    final = [until(c, x, [], 18) for x in runs]
    wait(lambda: not c.api("core", "scheduler/snapshot")["leases"])
    after = evidence(c)
    elapsed_ms = (time.monotonic() - start) * 1000
    injection = json.loads(marker.read_text())
    with sqlite3.connect(c.data / "core/core.db") as db:
        events = [
            json.loads(x) for (x,) in db.execute("SELECT body FROM decision_events ORDER BY seq")
        ]
    started = [x["lease_id"] for x in events if x["type"] == "started"]
    released = [x["lease_id"] for x in events if x["type"] == "released"]
    assert not after["leases"] and len(released) == len(set(released))
    assert set(x["lease_id"] for x in events if x["type"] == "reserved") == set(released)
    r = final[0]
    if name == "cycle":
        assert (
            r["error"]["code"] == "INVALID_PLAN"
            and r["usage"]["tool_calls"] == 0
            and r["usage"]["model_calls"] == 2
        )
    if name in ("stale_heartbeat", "disconnect"):
        assert injection["rejected"] not in started and r.get("answer") == {"sum": 17}
        assert any(e["kind"] == "retry" for e in r["events"])
    if name == "cancel":
        assert not injection["duplicate_accepted"] and injection["status"] == "DRAINING"
        assert (
            r["state"] == "cancelled" and sum(e["kind"] == "run_closed" for e in r["events"]) == 1
        )
    if name == "branch_restart":
        assert injection["completed"] == 1
        assert r["state"] == "completed" and any(
            s.get("reused") and s["id"] == injection["step"] and s["attempt"] == 1
            for s in r["steps"]
        )
        assert c.api("core", f"runs/{rid}/artifacts/result.json") == {"sum": 17}
    if name in ("conflict", "lost_receipt"):
        assert sum(x["state"] == "completed" for x in final) == 1
        if name == "conflict":
            assert any((x.get("error") or {}).get("code") == "EFFECT_CONFLICT" for x in final)
        else:
            assert injection["already_written"][0][4] == 1 and any(
                e["kind"] == "reconciled" for e in r["events"]
            )
        assert len(after["ledger"]) == 1 and after["ledger"][0][3:] == ("COMMITTED", 1)
        assert after["files"] == {"new.json": after["ledger"][0][2]}
        assert json.loads((c.data / "b/runs/shared/new.json").read_text()) == {"sum": 17}
    else:
        assert not after["files"] and not after["ledger"]
    assert all(x["state"] in END for x in final)
    return dict(
        scenario=name,
        passed=True,
        before=before,
        injection=injection,
        after=after,
        runs=final,
        elapsed_ms=elapsed_ms,
        events=events,
    )


def run(root, rounds=3, resume=False):
    folder = Path(root) / "E7"
    folder.mkdir(parents=True, exist_ok=resume)
    rows = []
    for index in range(1, rounds + 1):
        for name in NAMES:
            dest = folder / f"{index}-{name}.json"
            if dest.exists():
                rows.append(json.loads(dest.read_text()))
                continue
            with tempfile.TemporaryDirectory() as tmp:
                c = Cluster(tmp, heartbeat=0.35)
                try:
                    outcome = scenario_run(c, name)
                except Exception as exc:
                    import traceback

                    traceback.print_exc()
                    print((c.data / "services.log").read_text()[-1200:])
                    outcome = dict(scenario=name, passed=False, error=type(exc).__name__)
                    if (c.data / "injection").exists():
                        outcome["injection"] = json.loads((c.data / "injection").read_text())
                finally:
                    c.close()
            outcome.update(round=index)
            with dest.open("x") as f:
                json.dump(outcome, f, ensure_ascii=False)
            rows.append(outcome)
            print(index, name, outcome["passed"], flush=True)
    return rows


if __name__ == "__main__":
    from mosaic.cli import main

    build = api.build

    def boot(service, *args):
        install(service, os.environ["MOSAIC_FAULT"], Path(os.environ["MOSAIC_FAULT_ROOT"]))
        return build(service, *args)

    api.build = boot
    main()
