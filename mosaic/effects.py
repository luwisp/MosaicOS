"""Daemon-only workspace operations. No shell, arbitrary host path or Python execution."""

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from .data_tasks import combine, shard
from .planner import SOURCE, shipping_values
from .protocol import Problem


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


class Effects:
    def __init__(self, root, db):
        self.root = Path(root) / "runs"
        self.db = db
        db.execute("""CREATE TABLE IF NOT EXISTS effects(
        effect_id TEXT PRIMARY KEY, candidate_hash TEXT, approval_id TEXT,
        status TEXT, commit_count INTEGER, epoch INTEGER)""")

    def path(self, rid, name):
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", rid) or name not in {
            "shipping.py",
            "result.json",
            "solution.py",
        }:
            raise Problem("INVALID_OUTPUT", "Forbidden path")
        return self.root / rid / "out" / name

    def publish(self, rid, name, text, approval, epoch):
        dest = self.path(rid, name)
        digest = sha(text)
        key = f"{rid}/{name}"
        prev = self.db.execute("SELECT * FROM effects WHERE effect_id=?", (key,)).fetchone()
        if prev:
            if prev[1] != digest or epoch < prev[5] or prev[2] != approval:
                raise Problem("EFFECT_CONFLICT", "Publisher or candidate changed")
            if prev[3] == "COMMITTED" and not dest.exists():
                raise Problem("UNCERTAIN", "Committed output missing")
        elif dest.exists():
            raise Problem("BASELINE_CHANGED", "Destination already exists")
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO effects VALUES (?,?,?,?,?,?)",
                (
                    key,
                    digest,
                    approval,
                    prev[3] if prev else "PREPARED",
                    int(bool(prev and prev[4])),
                    epoch,
                ),
            )
        dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        created = False
        if not dest.exists():
            with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
                tmp.write(text.encode())
                tmp.flush()
                os.fsync(tmp.fileno())
            try:
                os.link(tmp.name, dest)
                created = True
            finally:
                os.unlink(tmp.name)
            fd = os.open(dest.parent, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        if dest.is_symlink() or sha(dest.read_text()) != digest:
            raise Problem("UNCERTAIN", "Output hash mismatch")
        with self.db:
            self.db.execute(
                "UPDATE effects SET status='COMMITTED',commit_count=1 WHERE effect_id=?", (key,)
            )
        return {
            "aid": name,
            "sha256": digest,
            "size": len(text.encode()),
            "commits": 1,
            "created": created,
        }

    def handle(self, job, node):
        op = job["op"]
        rid = job["rid"]
        name = job["name"]
        text = job.get("text", "")
        if op == "publish":
            return self.publish(rid, name, text, job["approval"], job["epoch"])
        if op in {"verify", "lookup"}:
            dest = self.path(rid, name)
            if not dest.is_file() or dest.is_symlink():
                raise Problem("OUTPUT_MISSING", "No output")
            data = dest.read_text()
            if sha(data) != job["digest"]:
                raise Problem("UNCERTAIN", "Readback changed")
            if op == "lookup":
                return {"data": data, "sha256": sha(data)}
            values = shipping_values(data) if name == "shipping.py" else json.loads(data)
            return {
                "sha256": sha(data),
                "actual": values,
                "returncode": int(values != job["expected"]),
            }
        if op == "inspect":
            return {"source": SOURCE, "sha256": sha(SOURCE)}
        if op == "reproduce":
            return {"actual": shipping_values(SOURCE), "expected": [8, 0, 0], "returncode": 1}
        if op == "compute" and job.get("rule"):
            return {
                "value": shard(job["rule"], job["input"]),
                "input_hash": sha(json.dumps(job["input"])),
            }
        if op == "compute":
            values = [2, 4] if node == "b" else [3, 8]
            return {"inputs": values, "value": sum(values)}
        if op == "draft":
            if name == "shipping.py":
                text = text or job["source"].replace("> 100", ">= 100")
                if shipping_values(text) != [8, 0, 0]:
                    raise Problem("CHECK_FAILED", "Threshold check failed")
            elif job.get("rule"):
                text = json.dumps(
                    combine(job["rule"], job["parts"]), ensure_ascii=False, sort_keys=True
                )
            else:
                text = json.dumps({"sum": sum(job["parts"])})
            return {"candidate": text, "sha256": sha(text)}
        if op == "review":
            result = shipping_values(text) if name == "shipping.py" else json.loads(text)
            return {"valid": result == job["expected"], "sha256": sha(text)}
        if op == "summarize":
            return {"verified": True, "sha256": job["digest"]}
        raise Problem("UNSUPPORTED_OPERATION", op)
