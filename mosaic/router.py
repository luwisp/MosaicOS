"""Atomic admission, wait graph lifetime, deadlines and cascading cancellation."""

import asyncio
import hashlib
import json
import time

from .protocol import FINAL, Problem, Send, Session
from .scheduler import ScheduleError, Scheduler
from .store import Store


def identity(call: Send) -> str:
    return hashlib.sha256(f"{call.session_id}:{call.message_id}".encode()).hexdigest()[:32]


class Router:
    def __init__(
        self, store: Store, dispatch, stop, *, local: bool, max_hops=5, rate=30, on_finish=None
    ):
        self.store = store
        self.scheduler = Scheduler(max_hops=max_hops, rate_limit=rate)
        self.scheduler.restore_sessions(store.sessions())
        self.dispatch = dispatch
        self.stop = stop
        self.local = local
        self.on_finish = on_finish
        self.pending = {}
        self.timers = {}

    def session(self, spec: Session, *, coordinator=False):
        session = self.scheduler.create_session(**spec.model_dump(), coordinator=coordinator)
        self.store.save_session(self.scheduler.session_record(session["session_id"]))
        if self.local:
            session["session_id"] = "l-" + session["session_id"]
        self.store.event(dict(type="session", **session))
        return session

    def _launch(self, row, call, resume_from=None):
        tid = row["task_id"]
        loop = asyncio.get_running_loop()
        self.pending[tid] = loop.create_future()
        self.timers[tid] = loop.call_later(call.timeout_ms / 1000, self.abort, tid, "TIMEOUT")
        if resume_from is not None:
            self.dispatch(row, call, resume_from=resume_from)
        else:
            self.dispatch(row, call)

    async def send(self, call: Send):
        local = call.session_id.startswith("l-")
        if local != self.local:
            raise Problem("SESSION_NOT_FOUND", "Invalid session scope")
        tid = ("l-" if local else "c-") + identity(call)
        # Keep the original fingerprint for ordinary calls made before priority was added.
        data = call.model_dump()
        if call.origin_task_id is None:
            data.pop("origin_task_id")
        if call.priority == 1:
            data.pop("priority")
        if call.payload.steps is None:
            data["payload"].pop("steps")
        fingerprint = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
        row = self.store.get(tid)
        if row:
            if row["fingerprint"] != fingerprint:
                raise Problem("MESSAGE_CONFLICT", "Message ID reused with different input")
        else:
            try:
                row = self.scheduler.begin(
                    call.session_id.removeprefix("l-"), tid, call.blocking, call.parent_id
                )
            except ScheduleError as exc:
                self.store.event(
                    {
                        "type": "refused",
                        "task_id": tid,
                        "session_id": call.session_id,
                        "parent_id": call.parent_id,
                        "error": exc.code,
                    }
                )
                raise
            now = time.time()
            row.update(
                session_id=call.session_id,
                state="working",
                fingerprint=fingerprint,
                started_at=now,
                enqueued_at=now,
                dispatched_at=now if local else None,
                timeout_ms=call.timeout_ms,
                priority=call.priority,
                attempt=1,
            )
            if call.origin_task_id:
                row["origin_task_id"] = call.origin_task_id
            if steps := call.payload.steps:
                row["steps"] = len(steps) if isinstance(steps, list) else steps
            self.store.start(
                row, local=local, call=call, sessions=self.scheduler.charged_sessions(tid)
            )
            try:
                self._launch(row, call)
            except Problem as exc:
                self.finish(tid, "failed", error=exc.code)
                raise
        if call.blocking and tid in self.pending:
            return await asyncio.shield(self.pending[tid])
        return self.store.get(tid)

    def resume(self, tid):
        row = self.poll(tid)
        cp = self.store.latest(tid)
        if row["state"] != "paused" or not cp:
            raise Problem("NOT_RESUMABLE", "Expected a paused task with a checkpoint")
        call = Send.model_validate_json(self.store.dispatch_body(tid))
        self.scheduler.recover(row)
        now = time.time()
        row.update(
            state="working",
            attempt=row.get("attempt", 1) + 1,
            enqueued_at=now,
            dispatched_at=now if self.local else None,
        )
        row.pop("effective_priority", None)
        self.store.restart(row)
        self._launch(row, call, {"step": cp["step"], "state": cp["state"]})
        return row

    def poll(self, tid):
        if row := self.store.get(tid):
            return row
        raise Problem("TASK_NOT_FOUND", tid)

    def finish(self, tid, state, result=None, error=None):
        if tid not in self.pending:
            return self.poll(tid)
        row = self.store.end(tid, state, result, error)
        self._release(row)
        return row

    def _release(self, row):
        tid = row["task_id"]
        self.scheduler.finish(tid)
        self.timers.pop(tid).cancel()
        self.pending.pop(tid).set_result(row)
        if self.on_finish:
            self.on_finish(row)

    def abort(self, tid, reason="CANCELED"):
        original = self.poll(tid)
        if original["state"] == "paused":
            row = self.store.end(tid, "canceled", error=reason)
            if self.on_finish:
                self.on_finish(row)
            return row
        for key in [*reversed(self.scheduler.descendants(tid)), tid]:
            if key in self.pending:
                row = self.poll(key)
                self.stop(row)
                self.finish(key, "canceled" if reason == "CANCELED" else "failed", error=reason)
        return self.poll(tid) if original["state"] not in FINAL else original

    def close(self):
        for tid in list(self.pending):
            if tid not in self.pending:
                continue
            if self.store.latest(tid):
                self.stop(self.poll(tid))
                self._release(self.store.pause(tid))
            else:
                self.abort(tid, "SHUTDOWN")
