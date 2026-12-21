"""Durable goal orchestration. Core is the sole writer for its database."""

import asyncio
import difflib
import json
import logging
import os
import time
import uuid
from contextlib import suppress

from .data_tasks import config, reference
from .effects import sha
from .planner import SOURCE, choose, model_schedule, plan, propose
from .protocol import Problem, Send, Session
from .router import identity
from .scheduler import ScheduleError

END = {"completed", "expired", "cancelled", "succeeded", "failed", "canceled", "timed_out"}


def uid():
    return uuid.uuid4().hex


async def dispatch(core, node, job, *, priority=1, step=None, callback=None, sessions=None):
    until = time.monotonic() + 15
    while True:
        try:
            target, reason = choose(core, node)
            agents = core.scheduler.discover()
            source = next((a["uri"] for a in agents if a["uri"].startswith("mosaic://b/")), target)
            break
        except Problem:
            if time.monotonic() >= until:
                raise
            await asyncio.sleep(0.2)
    sessions = {} if sessions is None else sessions
    if target not in sessions:
        sessions[target] = core.router.session(
            Session(source=source, target=target, ttl=300, max_turns=100)
        )["session_id"]
    spec = Send(
        session_id=sessions[target],
        payload={"text": job["op"]},
        timeout_ms=30000,
        blocking=False,
        priority=priority,
        message_id=uid(),
    )
    tid = "c-" + identity(spec)
    if step is not None:
        step.update(
            reason=reason,
            agent=target,
            task_id=tid,
            state="queued",
            enqueued_at=time.time(),
            session_id=spec.session_id,
            send=spec.model_dump(),
        )
    if callback:
        callback("enqueued", target=target, reason=reason, task_id=tid)
    core.jobs[tid] = job
    try:
        if callback:
            core.runs.dispatch_hooks[tid] = (step, callback)
        row = await core.router.send(spec)
        future = core.router.pending.get(tid)
        if future:
            row = await asyncio.shield(future)
        if step is not None:
            step.update(
                dispatched_at=row.get("dispatched_at"), ended_at=row.get("ended_at", time.time())
            )

        if row["state"] != "completed":
            raise Problem(row.get("error") or "EXECUTION_FAILED", tid)
        if step is not None:
            step["state"] = "passed"
        return row["result"]
    except asyncio.CancelledError:
        if tid in core.router.pending:
            core.router.abort(tid)
        raise
    finally:
        core.jobs.pop(tid, None)
        core.runs.dispatch_hooks.pop(tid, None)


class Runs:
    def __init__(self, core):
        self.core = core
        self.db = db = core.store.db
        db.executescript("""
        CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY,request_id TEXT UNIQUE,version INTEGER,body TEXT);
        CREATE TABLE IF NOT EXISTS run_events(run_id TEXT,seq INTEGER,body TEXT,PRIMARY KEY(run_id,seq));
        CREATE TABLE IF NOT EXISTS step_attempts(run_id TEXT,step_id TEXT,attempt INTEGER,body TEXT,PRIMARY KEY(run_id,step_id,attempt));
        """)
        self.dispatch_hooks = {}
        self.items = {}
        self.tasks = {}
        for (body,) in db.execute("SELECT body FROM runs ORDER BY rowid"):
            r = json.loads(body)
            r["events"] = [
                json.loads(x[0])
                for x in db.execute(
                    "SELECT body FROM run_events WHERE run_id=? ORDER BY seq", (r["run_id"],)
                )
            ]
            self.items[r["run_id"]] = r

    def save(self, r, kind, step=None, **body):
        rid = r["run_id"]
        n = r["version"] + 1
        event = {
            "seq": n,
            "ts": time.time(),
            "kind": kind,
            "step_id": step["step_id"] if step else None,
            "body": body,
        }
        dump = json.dumps(dict(r, version=n, events=[]), ensure_ascii=False)
        with self.db:
            ok = self.db.execute(
                """INSERT INTO runs VALUES(?,?,?,?) ON CONFLICT(run_id)
            DO UPDATE SET body=excluded.body,version=excluded.version WHERE version=?""",
                (rid, r["request_id"], n, dump, n - 1),
            )
            if not ok.rowcount:
                raise Problem("VERSION_CONFLICT", rid)
            self.db.execute("INSERT INTO run_events VALUES(?,?,?)", (rid, n, json.dumps(event)))
            if step:
                self.db.execute(
                    "INSERT OR REPLACE INTO step_attempts VALUES(?,?,?,?)",
                    (rid, step["step_id"], step["attempt"], json.dumps(step)),
                )
        r["version"] = n
        r["events"].append(event)

    def start(self):
        for r in self.items.values():
            if r["state"] not in END:
                r.update(state="paused", epoch=r["epoch"] + 1, approval=None)
                self.save(r, "recovery_required")

    async def close(self):
        tasks = list(self.tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def create(self, spec):
        fingerprint = sha(spec.model_dump_json())
        for r in self.items.values():
            if r["request_id"] == spec.request_id:
                if r["fingerprint"] != fingerprint:
                    raise Problem("REQUEST_CONFLICT", "Changed request")
                return r, False
        from .source_task import check_inputs

        image = check_inputs(spec.inputs) if spec.workspace_id == "python-repair" else None
        rule = None if image else config(spec)
        memory = None
        if rule and ("上次" in spec.goal or "上轮" in spec.goal or "沿用" in spec.goal):
            prior = self.core.store.memory_query(
                "persistent", "workspace." + spec.workspace_id, tag="approved-v1"
            )
            saved = next((x for x in prior if x["key"] == "preferences"), None)
            if saved:
                record = json.loads(saved["content"])
                if record.get("version") == 1 and record.get("op") == rule["op"]:
                    if "unit" in rule and record.get("unit") in ["分", "元"]:
                        rule["unit"] = record["unit"]
                    if "n" in rule and type(record.get("n")) == int and 1 <= record["n"] <= 100:
                        rule["n"] = record["n"]
                    memory = sha(saved["content"])
            if not memory:
                raise Problem("NEED_INPUT", "没有可沿用的同项目偏好")
        steps = [dict(s.model_dump(), state="pending", attempt=0) for s in plan(spec)]
        now = time.time()
        r = dict(
            spec.model_dump(),
            goal=self.core.events.redact(spec.goal),
            run_id=uid(),
            fingerprint=fingerprint,
            version=0,
            epoch=1,
            rule=rule,
            image=image,
            state="planning",
            created_at=now,
            deadline=now + spec.budget.wall_s,
            used={"model_calls": 0, "tool_calls": 0},
            steps=steps,
            artifacts=[],
            events=[],
            approval=None,
            name="solution.py"
            if image
            else "shipping.py"
            if spec.workspace_id == "shipping-demo"
            else "result.json",
        )
        self.save(r, "plan_created", steps=[s["step_id"] for s in steps])
        self.items[r["run_id"]] = r
        if memory:
            self.save(r, "memory_selected", digest=memory, rule=rule)
        self.launch(r)
        return r, True

    def get(self, rid):
        if rid not in self.items:
            raise Problem("RUN_NOT_FOUND", rid)
        return self.items[rid]

    def launch(self, r):
        self.tasks[r["run_id"]] = asyncio.create_task(self.drive(r))

    def finish(self, r, state, error=None):
        r.update(state=state, ended_at=time.time(), error=error, approval=None)
        for step in r["steps"]:
            if step["state"] not in ("passed", "failed", "uncertain"):
                step["state"] = "canceled"
        self.save(r, "run_closed", state=state, error=error)

    async def action(self, r, action, version):
        if action == "cancel" and r["state"] == "canceled":
            return r
        if version != r["version"] or r["state"] in END:
            raise Problem("VERSION_CONFLICT", "Refresh before acting")
        if action == "resume":
            if r["state"] != "paused" or time.time() >= r["deadline"]:
                raise Problem("NOT_RESUMABLE", "Expired or active run")
            r["state"] = "reconciling"
            self.save(r, "reconciled", epoch=r["epoch"])
            self.launch(r)
        else:
            self.finish(r, "canceled")
            if task := self.tasks.get(r["run_id"]):
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        return r

    def decide(self, r, approval_id, approve):
        a = r["approval"]
        if (
            not a
            or a["approval_id"] != approval_id
            or time.time() >= a["expires_at"]
            or sha(r["candidate"]) != a["sha256"]
        ):
            raise Problem("APPROVAL_EXPIRED", "No matching approval")
        r["approval"] = None
        if approve:
            r.update(approved=a, state="running")
        else:
            r["denied"] = True
        self.save(r, "approval_decided", approved=approve)
        return r

    async def gate(self, r, s):
        if a := r.get("approved"):
            if (
                a["sha256"] != sha(r["candidate"])
                or a["target"] != r["name"]
                or a["expires_at"] <= time.time()
            ):
                raise Problem("STALE_APPROVAL", "Approval expired")
            return
        before = (
            r["inputs"]["b"] if r.get("image") else SOURCE if r["name"] == "shipping.py" else ""
        )
        diff = "".join(
            difflib.unified_diff(
                before.splitlines(True), r["candidate"].splitlines(True), "original", "candidate"
            )
        )
        r.update(
            state="waiting_approval",
            approval={
                "approval_id": uid(),
                "target": r["name"],
                "diff": diff,
                "sha256": sha(r["candidate"]),
                "expires_at": r["deadline"],
            },
        )
        s["state"] = "blocked"
        self.save(r, "approval_requested", s, digest=r["approval"]["sha256"])
        while r["approval"]:
            await asyncio.sleep(0.08)
        if r.get("denied"):
            raise Problem("DENIED", "Write rejected")

    async def execute(self, r, s, steps, sessions):
        k = s["kind"]
        rid = r["run_id"]
        result = lambda key: steps[key]["result"]
        s.update(state="ready", attempt=s["attempt"] + 1)
        job = {"op": k, "name": r["name"], "rid": rid, "epoch": r["epoch"]}
        repair = r["name"] == "shipping.py"
        if rule := r.get("rule"):
            job["rule"] = rule
            if k == "compute":
                job["input"] = r["inputs"][s["node"]]
        if r.get("image") and k not in {"publish", "summarize"}:
            job.update(image=r["image"], inputs=r["inputs"])
        if k == "draft":
            if r.get("image"):
                self.charge(r, "model_calls")
                self.save(r, "model_requested", s)
                job["text"], usage = await propose(
                    r["goal"]
                    + ("\n上次候选没有通过公开测试，请重新核对。" if s["attempt"] > 1 else "")
                    + "\n测试样例 "
                    + json.dumps(r["inputs"]["c"]),
                    result("inspect")["source"],
                    os.environ["DEEPSEEK_API_KEY"],
                    custom=True,
                )
                self.save(r, "model_completed", s, usage=usage)
            elif repair:
                job["source"] = result("inspect")["source"]
                if os.getenv("MOSAIC_RUN_MODEL") == "deepseek-flash":
                    self.charge(r, "model_calls")
                    self.save(r, "model_requested", s)
                    job["text"], usage = await propose(
                        r["goal"], job["source"], os.environ["DEEPSEEK_API_KEY"]
                    )
                    self.save(r, "model_completed", s, usage=usage)
            else:
                job["parts"] = [
                    result(key)["value"] for key in s["needs"] if steps[key]["kind"] == "compute"
                ]
        elif k == "publish":
            await self.gate(r, s)
            job.update(text=r["candidate"], approval=r["approved"]["approval_id"])
        elif k in {"verify", "review", "summarize"}:
            job.update(
                text=r["candidate"],
                digest=sha(r["candidate"]),
                expected=[8, 0, 0]
                if repair
                else reference(rule, r["inputs"])
                if rule
                else {"sum": 17},
            )
        self.charge(r, "tool_calls")
        out = await dispatch(
            self.core,
            s["node"],
            job,
            priority=r["priority"],
            step=s,
            sessions=sessions,
            callback=lambda kind, **fields: self.save(r, kind, s, **fields),
        )
        s["result"] = out
        if k == "draft":
            r["candidate"] = out["candidate"]
        if k == "publish":
            r["artifacts"] = [out]
            r["state"] = "verifying"
            self.save(r, "effect_committed", s, **out)
        if (
            (
                k == "reproduce"
                and (out.get("returncode") != 1 or out.get("actual") == out.get("expected"))
            )
            or (k == "verify" and out.get("returncode") != 0)
            or (k == "review" and not out.get("valid"))
        ):
            s["state"] = "failed"
            raise Problem("CHECK_FAILED", s["step_id"])
        s["state"] = "passed"
        self.save(r, "verified" if k == "verify" else "checkpoint_saved", s)

    async def attempt(self, r, s, steps, sessions):
        for retry in range(2):
            try:
                await self.execute(r, s, steps, sessions)
                return
            except (ScheduleError, Problem) as exc:
                fixable = s["kind"] == "draft" and exc.code == "CHECK_FAILED" and r.get("image")
                transient = exc.code in {
                    "NODE_OFFLINE",
                    "LEASE_EXPIRED",
                    "AGENT_UNAVAILABLE",
                    "STALE_INSTANCE",
                    "TIMEOUT",
                }
                if retry or not (fixable or transient):
                    s["state"] = "uncertain" if exc.code == "UNCERTAIN" else "failed"
                    self.save(r, "step_failed", s, code=exc.code)
                    raise
                sessions.clear()
                self.save(r, "step_retry", s, code=exc.code)
                if transient:
                    await asyncio.sleep(0.25)

    def charge(self, r, key):
        if r["used"][key] >= r["budget"][key]:
            raise Problem("BUDGET_EXHAUSTED", key)
        r["used"][key] += 1

    async def drive(self, r):
        try:
            async with asyncio.timeout(max(0, r["deadline"] - time.time())):
                if r.get("denied"):
                    raise Problem("DENIED", "Rejected")
                if r.get("image") and not r.get("model_plan"):
                    for revision in range(2):
                        self.charge(r, "model_calls")
                        self.save(r, "model_requested", role="planner")
                        try:
                            proposal, usage = await model_schedule(
                                r, os.environ["DEEPSEEK_API_KEY"]
                            )
                        except (Problem, ValueError):
                            self.save(r, "plan_rejected", revision=revision)
                            if revision:
                                raise Problem(
                                    "INVALID_PLAN", "Invalid model dependencies"
                                ) from None
                            continue
                        for planned, step in zip(proposal, r["steps"], strict=True):
                            step["needs"] = planned.needs
                        r["model_plan"] = True
                        self.save(
                            r,
                            "plan_created",
                            role="planner",
                            usage=usage,
                            dependencies={s.step_id: s.needs for s in proposal},
                        )
                        break
                steps = {s["step_id"]: s for s in r["steps"]}
                if r["state"] == "reconciling" and r["artifacts"]:
                    steps["verify"]["state"] = "pending"
                r["state"] = "running"
                sessions = {}
                while waiting := [s for s in steps.values() if s["state"] != "passed"]:
                    ready = [
                        s for s in waiting if all(steps[p]["state"] == "passed" for p in s["needs"])
                    ]
                    if not ready:
                        raise Problem("INVALID_PLAN", "No ready stage")
                    async with asyncio.TaskGroup() as group:
                        for s in ready:
                            group.create_task(self.attempt(r, s, steps, sessions))
                if r.get("rule"):
                    self.core.store.memory_put(
                        "persistent",
                        "workspace." + r["workspace_id"],
                        "preferences",
                        json.dumps(dict(r["rule"], version=1, origin=r["run_id"])),
                        ["approved-v1"],
                    )
                self.finish(r, "succeeded")
        except TimeoutError:
            self.finish(r, "timed_out", "TIMEOUT")
        except Exception as exc:
            while isinstance(exc, ExceptionGroup):
                exc = exc.exceptions[0]
            if not isinstance(exc, (Problem, ScheduleError)):
                logging.getLogger(__name__).exception("Run failed")
            self.finish(r, "failed", getattr(exc, "code", "INTERNAL"))
        finally:
            self.tasks.pop(r["run_id"], None)
