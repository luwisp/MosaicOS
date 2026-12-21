"""Durable terminal states and a transactional outbox. No replay of work at startup."""

import json
import sqlite3
import time
from pathlib import Path
from uuid import uuid4

from .protocol import FINAL, Problem


class Store:
    def __init__(self, path: Path):
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.publish = None
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, body TEXT, final INTEGER, local INTEGER);
            CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS summaries(node TEXT, id TEXT, body TEXT, PRIMARY KEY(node,id));
            CREATE TABLE IF NOT EXISTS audit(seq INTEGER PRIMARY KEY, ts REAL, body TEXT);
            CREATE TABLE IF NOT EXISTS shared_state(
                ns TEXT NOT NULL, key TEXT NOT NULL, version INTEGER NOT NULL,
                value TEXT NOT NULL, updated_by TEXT NOT NULL, updated_at REAL NOT NULL,
                PRIMARY KEY(ns,key));
            CREATE TABLE IF NOT EXISTS checkpoints(
                task_id TEXT NOT NULL, step INTEGER NOT NULL, state TEXT NOT NULL,
                created_at REAL NOT NULL, PRIMARY KEY(task_id,step));
            CREATE TABLE IF NOT EXISTS memories(
                scope TEXT NOT NULL, owner TEXT NOT NULL, key TEXT NOT NULL, content TEXT NOT NULL,
                tags TEXT NOT NULL, updated_at REAL NOT NULL, PRIMARY KEY(scope,owner,key));
            CREATE TABLE IF NOT EXISTS triggers(
                id TEXT PRIMARY KEY, kind TEXT NOT NULL, session_id TEXT NOT NULL,
                payload TEXT NOT NULL, priority INTEGER NOT NULL DEFAULT 2,
                interval_s REAL, next_run_at REAL, after_task_id TEXT,
                on_state TEXT DEFAULT 'completed', enabled INTEGER NOT NULL DEFAULT 1);
            CREATE INDEX IF NOT EXISTS due ON triggers(enabled,kind,next_run_at);
            CREATE INDEX IF NOT EXISTS dependency ON triggers(after_task_id,enabled);
            CREATE TABLE IF NOT EXISTS sessions(id TEXT PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS dispatches(id TEXT PRIMARY KEY, body TEXT NOT NULL);
        """)
        for (body,) in self.db.execute("SELECT body FROM tasks WHERE final=0").fetchall():
            row = json.loads(body)
            tid = row["task_id"]
            if self.latest(tid) is not None:
                if row["state"] != "paused":
                    self.pause(tid)
            else:
                self.end(tid, "failed", error="RESTARTED")

    def event(self, entry: dict):
        with self.db:
            self._audit(entry)

    def _audit(self, entry):
        self.db.execute("INSERT INTO audit(ts,body) VALUES (?,?)", (time.time(), json.dumps(entry)))

        if self.publish:
            self.publish(entry)

    def recent(self, limit=100, *, local_only=False):
        clause = "WHERE local=1" if local_only else ""
        return [
            json.loads(data)
            for (data,) in self.db.execute(
                f"SELECT body FROM tasks {clause} ORDER BY rowid DESC LIMIT ?", (limit,)
            )
        ]

    def namespaces(self):
        return [
            name for (name,) in self.db.execute("SELECT DISTINCT ns FROM shared_state ORDER BY ns")
        ]

    def events(self, limit=100):
        return [
            dict(json.loads(data), seq=seq, ts=ts)
            for seq, ts, data in self.db.execute(
                "SELECT * FROM audit ORDER BY seq DESC LIMIT ?", (limit,)
            )
        ]

    def get(self, tid):
        result = self.db.execute("SELECT body FROM tasks WHERE id=?", (tid,)).fetchone()
        return json.loads(result[0]) if result else None

    def start(self, row, local=False, call=None, sessions=()):
        with self.db:
            self.db.execute(
                "INSERT INTO tasks VALUES (?,?,0,?)", (row["task_id"], json.dumps(row), local)
            )
            if call is not None:
                self.db.execute(
                    "INSERT INTO dispatches VALUES (?,?)", (row["task_id"], call.model_dump_json())
                )
            self.db.executemany("INSERT OR REPLACE INTO sessions VALUES (?,?)", sessions)
            self._audit(dict(type="admitted", **row))

    def end(self, tid, state, result=None, error=None):
        assert state in FINAL
        row = self.get(tid)
        if row is None or row["state"] in FINAL:
            return row
        row.update(state=state, ended_at=time.time())
        if result is not None:
            row["result"] = result
        if error:
            row["error"] = error
        summary = {k: v for k, v in row.items() if k not in {"result", "fingerprint"}}
        with self.db:
            self.db.execute("UPDATE tasks SET final=1,body=? WHERE id=?", (json.dumps(row), tid))
            self.db.execute(
                "INSERT INTO outbox SELECT id,? FROM tasks WHERE id=? AND local=1",
                (json.dumps(summary), tid),
            )
            self.db.execute("DELETE FROM dispatches WHERE id=?", (tid,))
            self._audit(dict(type="finished", **summary))
        return row

    def outgoing(self):
        return [
            json.loads(x[0])
            for x in self.db.execute("SELECT body FROM outbox ORDER BY rowid LIMIT 128")
        ]

    def acknowledge(self, ids):
        with self.db:
            self.db.executemany("DELETE FROM outbox WHERE id=?", [(key,) for key in ids])

    def merge(self, node, rows):
        inserted = 0
        with self.db:
            for row in rows:
                body = json.dumps(row, sort_keys=True)
                key = (node, row["task_id"])
                prev = self.db.execute(
                    "SELECT body FROM summaries WHERE node=? AND id=?", key
                ).fetchone()
                if prev and prev[0] != body:
                    raise Problem("SUMMARY_CONFLICT", "Task summary is immutable")
                if not prev:
                    self.db.execute("INSERT INTO summaries VALUES (?,?,?)", (*key, body))
                    inserted += 1
        return inserted

    def summaries(self, limit=100):
        return [
            dict(json.loads(body), node=node)
            for node, body in self.db.execute(
                "SELECT node,body FROM summaries ORDER BY rowid DESC LIMIT ?", (limit,)
            )
        ]

    def close(self):
        self.db.close()

    @staticmethod
    def _state(row):
        ns, key, version, value, actor, ts = row
        return {
            "ns": ns,
            "key": key,
            "version": version,
            "value": json.loads(value),
            "updated_by": actor,
            "updated_at": ts,
        }

    def state_get(self, ns, key):
        row = self.db.execute(
            "SELECT * FROM shared_state WHERE ns=? AND key=?", (ns, key)
        ).fetchone()
        if row is None:
            raise Problem("STATE_NOT_FOUND", f"{ns}/{key} does not exist")
        return self._state(row)

    def state_list(self, ns):
        return [
            self._state(r)
            for r in self.db.execute("SELECT * FROM shared_state WHERE ns=? ORDER BY key", (ns,))
        ]

    def state_put(self, ns, key, value, actor, expected_version=None):
        if expected_version is not None and (
            type(expected_version) is not int or expected_version < 0
        ):
            raise Problem("INVALID_VERSION", "Expected a nonnegative integer")
        data = json.dumps(value, ensure_ascii=False, allow_nan=False)
        now = time.time()
        # Every branch starts with one conditional write. The audit shares its transaction.
        with self.db:
            if expected_version is None or expected_version == 0:
                conflict = (
                    "DO NOTHING"
                    if expected_version == 0
                    else """DO UPDATE SET
                    value=excluded.value, updated_by=excluded.updated_by,
                    updated_at=excluded.updated_at, version=shared_state.version+1"""
                )
                changed = self.db.execute(
                    """INSERT INTO shared_state VALUES(?,?,1,?,?,?)
                    ON CONFLICT(ns,key) """
                    + conflict,
                    (ns, key, data, actor, now),
                )
            else:
                changed = self.db.execute(
                    """UPDATE shared_state SET value=?, updated_by=?,
                    updated_at=?, version=version+1 WHERE ns=? AND key=? AND version=?""",
                    (data, actor, now, ns, key, expected_version),
                )
            if not changed.rowcount:
                raise Problem("VERSION_CONFLICT", f"Version mismatch for {ns}/{key}")
            row = self.state_get(ns, key)
            self._audit(
                {
                    "type": "state_updated",
                    "ns": ns,
                    "key": key,
                    "actor": actor,
                    "version": row["version"],
                }
            )
            return row

    def memory_put(self, scope, owner, key, content, tags=()):
        now = time.time()
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO memories VALUES(?,?,?,?,?,?)",
                (scope, owner, key, content, json.dumps(tags, ensure_ascii=False), now),
            )
        return {
            "scope": scope,
            "owner": owner,
            "key": key,
            "content": content,
            "tags": list(tags),
            "updated_at": now,
        }

    def memory_query(self, scope, owner, q=None, tag=None):
        sql = "SELECT key,content,tags,updated_at FROM memories WHERE scope=? AND owner=?"
        params = [scope, owner]
        if q:
            sql += " AND (key LIKE ? OR content LIKE ?)"
            params.extend([f"%{q}%"] * 2)
        if tag:
            sql += " AND EXISTS(SELECT 1 FROM json_each(memories.tags) WHERE value=?)"
            params.append(tag)
        return [
            {
                "scope": scope,
                "owner": owner,
                "key": k,
                "content": c,
                "tags": json.loads(t),
                "updated_at": ts,
            }
            for k, c, t, ts in self.db.execute(sql + " ORDER BY updated_at DESC,key", params)
        ]

    def update_task(self, row):
        with self.db:
            self.db.execute(
                "UPDATE tasks SET body=? WHERE id=? AND final=0", (json.dumps(row), row["task_id"])
            )

    def latest(self, tid):
        row = self.db.execute(
            """SELECT step,state,created_at FROM checkpoints
            WHERE task_id=? ORDER BY step DESC LIMIT 1""",
            (tid,),
        ).fetchone()
        if row:
            return {
                "task_id": tid,
                "step": row[0],
                "state": json.loads(row[1]),
                "created_at": row[2],
            }

    def checkpoint(self, tid, step, state, attempt=None):
        row = self.get(tid)
        if not row:
            raise Problem("TASK_NOT_FOUND", tid)
        if row["state"] != "working" or (attempt is not None and attempt != row.get("attempt", 1)):
            raise Problem("NOT_RUNNING", "This task attempt is no longer running")
        latest = self.latest(tid)
        if latest and step <= latest["step"]:
            if step == latest["step"] and state == latest["state"]:
                return latest
            raise Problem("CHECKPOINT_CONFLICT", "Step already committed or stale")
        with self.db:
            self.db.execute(
                "INSERT INTO checkpoints VALUES(?,?,?,?)",
                (tid, step, json.dumps(state, allow_nan=False), time.time()),
            )
            row["last_step"] = step
            self.db.execute("UPDATE tasks SET body=? WHERE id=?", (json.dumps(row), tid))
            self._audit(
                {
                    "type": "checkpoint",
                    "target": row.get("target"),
                    "task_id": tid,
                    "step": step,
                    "attempt": row.get("attempt", 1),
                }
            )
        return self.latest(tid)

    def before_approval(self, tid, prompt):
        row = self.get(tid)
        cp = self.latest(tid)
        context = {
            "phase": "before_approval",
            "argv": prompt["argv"],
            "target": row.get("target"),
            "source": row["source"],
            "attempt": row["attempt"],
        }
        return self.checkpoint(tid, cp["step"] + 1 if cp else 0, context, row["attempt"])

    def pause(self, tid):
        row = self.get(tid)
        cp = self.latest(tid)
        row.update(state="paused", last_step=cp["step"])
        self.update_task(row)
        self.event({"type": "task_paused", "task_id": tid, "last_step": cp["step"]})
        return row

    def dispatch_body(self, tid):
        row = self.db.execute("SELECT body FROM dispatches WHERE id=?", (tid,)).fetchone()
        if not row:
            raise Problem("NOT_RESUMABLE", "Original dispatch is unavailable")
        return row[0]

    def restart(self, row):
        with self.db:
            self.db.execute(
                "UPDATE tasks SET body=?,final=0 WHERE id=?", (json.dumps(row), row["task_id"])
            )
            self._audit(
                {
                    "type": "task_resumed",
                    "task_id": row["task_id"],
                    "attempt": row["attempt"],
                    "step": row["last_step"],
                }
            )

    def save_session(self, record):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO sessions VALUES(?,?)", record)

    def sessions(self):
        return [json.loads(r[0]) for r in self.db.execute("SELECT body FROM sessions")]

    def prune_sessions(self):
        with self.db:
            self.db.execute(
                "DELETE FROM sessions WHERE json_extract(body,'$.expires_at')<=?", (time.time(),)
            )

    def trigger_add(self, spec):
        data = spec.model_dump()
        data["id"] = uuid4().hex
        if spec.kind == "timer" and data["next_run_at"] is None:
            data["next_run_at"] = time.time() + spec.interval_s
        with self.db:
            self.db.execute(
                """INSERT INTO triggers(id,kind,session_id,payload,priority,
                interval_s,next_run_at,after_task_id,on_state)
                VALUES(:id,:kind,:session_id,:payload,:priority,:interval_s,
                :next_run_at,:after_task_id,:on_state)""",
                dict(data, payload=json.dumps(data["payload"])),
            )
        return dict(data, enabled=True)

    def triggers(self, due=None):
        sql = "SELECT t.* FROM triggers t"
        params = ()
        if due is not None:
            sql += """ LEFT JOIN tasks j ON t.after_task_id=j.id WHERE t.enabled=1 AND
                ((t.kind='timer' AND t.next_run_at<=?) OR (t.kind='dependency' AND j.final=1))"""
            params = (due,)
        cursor = self.db.execute(sql + " ORDER BY t.rowid", params)
        names = [x[0] for x in cursor.description]
        for row in cursor.fetchall():
            data = dict(zip(names, row, strict=True))
            data["payload"] = json.loads(data["payload"])
            data["enabled"] = bool(data["enabled"])
            yield data

    def trigger_done(self, trigger, next_run=None, **outcome):
        with self.db:
            self.db.execute(
                "UPDATE triggers SET enabled=?,next_run_at=? WHERE id=?",
                (next_run is not None, next_run, trigger["id"]),
            )
            self._audit(
                {
                    "type": "trigger_fired" if "task_id" in outcome else "trigger_skipped",
                    "trigger_id": trigger["id"],
                    **outcome,
                }
            )

    def trigger_delete(self, uid):
        with self.db:
            if not self.db.execute("DELETE FROM triggers WHERE id=?", (uid,)).rowcount:
                raise Problem("TRIGGER_NOT_FOUND", uid)
        return {"id": uid, "deleted": True}
