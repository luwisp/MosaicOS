"""Opt-in transport for the isolated experiment cluster. Only public files reach nodes."""

import asyncio
import json
import re

from .effects import sha
from .protocol import Problem


async def operate(daemon, job):
    from eval.isolation import check_public
    from eval.tools import compute, review

    rid = job["rid"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", rid):
        raise Problem("INVALID_WORKSPACE", rid)
    db = daemon.store.db
    db.execute("CREATE TABLE IF NOT EXISTS trial_inputs(id TEXT PRIMARY KEY,body TEXT)")
    kind = job["tool"]
    if kind == "seed":
        with db:
            db.execute("INSERT INTO trial_inputs VALUES (?,?)", (rid, json.dumps(job["files"])))
        for record in job.get("history", []):
            daemon.store.memory_put(
                "persistent", rid + "." + record["owner"], record["key"], json.dumps(record)
            )
    row = db.execute("SELECT body FROM trial_inputs WHERE id=?", (rid,)).fetchone()
    if not row:
        raise Problem("NO_INPUT", "Missing workspace")
    files = json.loads(row[0])
    args = job.get("args", {})
    if kind in {"seed", "inspect"}:
        return {"hashes": {k: sha(v) for k, v in files.items()}}
    if kind == "analyse":
        path = job["path"]
        text = job["content"] if "content" in job else files[path]
        return await daemon.request(
            "/internal/analysis", {"permit": job["permit"], "input": path + "\n" + text}, timeout=25
        )
    if kind == "read_input":
        return {"text": files[args["path"]]}
    if kind == "read_history":
        entries = daemon.store.memory_query("persistent", rid + ".P")
        records = [json.loads(entry["content"]) for entry in entries]
        return {
            "records": [x for x in records if x["version"] == "v2"],
            "reason": "version filter P/v2",
        }
    if kind == "compute":
        try:
            return {"value": compute(args["kind"], json.loads(files["input.json"]))}
        except (KeyError, IndexError, TypeError, ValueError, AttributeError):
            return {
                "error": "incompatible input; use read_input and select an applicable operation"
            }
    if kind in ("review_candidate", "run_check"):
        public = {
            node: {p: s.encode() for p, s in fields.items()}
            for node, fields in (("B", job["B"]), ("C", files))
        }
        if kind == "review_candidate":
            try:
                return review(public, args["candidate"])
            except (KeyError, ValueError, TypeError, IndexError):
                return {"error": "invalid draft"}
        if not re.fullmatch("[0-9a-f]{64}", job["image"]):
            raise Problem("IMAGE_NOT_LOCKED", "Image must be pinned")
        value = await asyncio.to_thread(
            check_public, public, args["candidate"].encode(), job["image"]
        )
        return {k: v for k, v in value.items() if k != "checks"}
    raise Problem("INVALID_TOOL", kind)
