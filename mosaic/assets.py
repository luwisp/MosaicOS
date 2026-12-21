"""Content-addressed JSON snapshots. Only the daemon opens a shared destination."""

import json
import os
import re
import tempfile
from typing import Literal

from pydantic import Field, JsonValue

from .effects import sha
from .protocol import Name, Problem, Strict

MAX_BYTES = 1024**2


class AssetCreate(Strict):
    name: str = Field(pattern=r"^[^/\\\x00-\x1f]{1,96}$")
    kind: Literal["orders", "numbers", "text", "source", "tests"]
    value: JsonValue
    node: Name = "b"
    transfer: bool = Field(False, strict=True)


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )


def describe(value):
    data = canonical(value)
    return {"sha256": sha(data), "size": len(data.encode())}


def setup(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS object_data(digest TEXT PRIMARY KEY, body TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS assets(id TEXT PRIMARY KEY, meta TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS shared_commits(target TEXT PRIMARY KEY, run_id TEXT UNIQUE, digest TEXT, approval TEXT, status TEXT, commits INTEGER);
    """)


def store(db, value, expected=None):
    ref = describe(value)
    if expected is not None and any(expected.get(k) != v for k, v in ref.items()):
        raise Problem("HASH_MISMATCH", "输入长度或摘要不匹配")
    with db:
        db.execute(
            "INSERT OR IGNORE INTO object_data VALUES(?,?)", (ref["sha256"], canonical(value))
        )
    return ref


def fetch(db, ref):
    row = db.execute("SELECT body FROM object_data WHERE digest=?", (ref["sha256"],)).fetchone()
    if not row or len(row[0].encode()) != ref["size"] or sha(row[0]) != ref["sha256"]:
        raise Problem("OBJECT_MISSING", "只读快照丢失或已损坏")
    return json.loads(row[0])


def document(value):
    return value if isinstance(value, str) else canonical(value)


def publish(daemon, job, value):
    db = daemon.store.db
    binding = job["binding"]
    name = binding["target"]
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,56}\.(json|py)", name):
        raise Problem("POLICY_DENIED", "仅允许单个新文件名")
    root = daemon.effects.root / "shared"
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink():
        raise Problem("POLICY_DENIED", "禁止链接目录")
    path = root / name
    content = document(value)
    digest = sha(content)
    rid = job["run_id"]
    if digest != binding["sha256"] or binding["run_id"] != rid or binding["expected_version"] != 0:
        raise Problem("STALE_APPROVAL", "批准内容已变更")
    owner = (rid, digest, binding["approval_id"])
    row = db.execute(
        "SELECT run_id,digest,approval,status FROM shared_commits WHERE target=?", (name,)
    ).fetchone()
    if row and tuple(row[:3]) != owner:
        raise Problem("EFFECT_CONFLICT", "目标已存在，请换名")
    if job["tool"] == "commit":
        if not row:
            if os.path.lexists(path):
                raise Problem("EFFECT_CONFLICT", "目标已存在，请换名")
            with db:
                db.execute(
                    "INSERT INTO shared_commits VALUES(?,?,?,?,'PREPARED',0)", (name, *owner)
                )
            with tempfile.NamedTemporaryFile(dir=root, delete=False) as temp:
                temp.write(content.encode())
                temp.flush()
                os.fsync(temp.fileno())
            try:
                os.link(temp.name, path)
            except FileExistsError:
                raise Problem("EFFECT_CONFLICT", "禁止覆盖") from None
            finally:
                os.unlink(temp.name)
            fd = os.open(root, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        # A duplicate submission may confirm an existing file, never recreate a missing one.
    elif not row:
        raise Problem("UNCONFIRMED", "提交账本没有对应记录")
    if path.is_symlink() or not path.is_file() or path.read_bytes() != content.encode():
        raise Problem("UNCERTAIN", "提交结果无法核实，已禁止重写")
    with db:
        db.execute(
            "UPDATE shared_commits SET status='COMMITTED', commits=1 WHERE target=?", (name,)
        )
    text = path.read_text()
    return text if isinstance(value, str) else json.loads(text)


def resolve(db, obj):
    if isinstance(obj, list):
        return [resolve(db, x) for x in obj]
    if isinstance(obj, dict) and "$ref" in obj:
        return fetch(db, obj["$ref"])
    return {k: resolve(db, v) for k, v in obj.items()}


async def execute(daemon, job):
    import asyncio
    import time

    from .graph_tools import operate
    from .resources import local_check

    db = daemon.store.db
    grant = job["lease"]
    lid = grant["lease_id"]
    tool = job["tool"]
    if (
        grant["boot_id"] != daemon.key["boot"]
        or grant["node"] != daemon.node
        or daemon.tool_versions.get(tool) != job["version"]
        or grant["tool"] != tool
        or grant["version"] != job["version"]
        or grant["epoch"] != job["epoch"]
    ):
        raise Problem("STALE_LEASE", "节点、工具或尝试已失效")
    reason = local_check(
        daemon.sample,
        grant["profile"],
        list(daemon.active_leases.values()),
        development=daemon.light,
    )
    if reason or len(daemon.active_leases) >= daemon.instances:
        raise Problem("LOCAL_BUSY", reason or "实例已满")
    daemon.active_leases[lid] = grant["profile"]
    try:
        ack = await daemon.request("/internal/started", dict(daemon.key, lease_id=lid), timeout=4)
        if not ack["accepted"]:
            raise Problem("STALE_LEASE", "领取已作废")
        start = time.monotonic_ns()
        for item in job["imports"]:
            store(db, item["value"], item["ref"])
        inputs = resolve(db, job["inputs"])
        if tool in {"commit", "readback"}:
            value = publish(daemon, job, inputs["value"])
        elif tool == "artifact.prepare":
            value = inputs["value"]
        elif tool.startswith("trial."):
            from .load_tools import workload

            value = await workload(tool, inputs, job["args"])
        else:
            task = asyncio.create_task(asyncio.to_thread(operate, tool, inputs, job["args"]))
            try:
                value = await asyncio.shield(task)
            except asyncio.CancelledError:
                # A cancelled await does not stop the thread / its sandbox.
                await asyncio.gather(task, return_exceptions=True)
                raise
        ref = store(db, value)
        end = time.monotonic_ns()
        if job["export"]:
            await daemon.request(
                "/internal/objects",
                dict(daemon.key, lease_id=lid, ref=ref, value=value),
                timeout=10,
            )
        return dict(
            ref=ref,
            start_ns=start,
            end_ns=end,
            lease_id=lid,
            epoch=job["epoch"],
            instance=grant.get("instance"),
            node=daemon.node,
        )
    finally:
        daemon.active_leases.pop(lid, None)
