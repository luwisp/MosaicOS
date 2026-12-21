"""Fixed E5 worker operations. No endpoint access or user-supplied programs."""

import asyncio
import hashlib
import json
import mmap
import os
import sys
import time
from contextlib import suppress

# Small read-only replicas are part of the identical worker package on both hosts.
NUMBERS = (-4, 0, 9, 10, 19, 20, 6, -2)
TEXT = ("OS cpu io agent os", "Agent os CPU task task")
ORDERS = (
    (("a", "东", 120, 1), ("b", "西", 70, 1), ("d", "西", -40, 1)),
    (("a", "东", 150, 2), ("c", "西", -10, 1), ("d", "东", 90, 2), ("b", "西", 70, 1)),
)


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _burn_cpu(duration_us):
    deadline = time.process_time_ns() + duration_us * 1000
    while True:
        total = sum(NUMBERS)
        squares = sum(n * n for n in NUMBERS)
        value = [len(NUMBERS), total, squares]
        if value != [8, 58, 998]:
            raise RuntimeError("Invalid numeric reduction")
        if time.process_time_ns() >= deadline:
            return value


def _hold_memory(duration_us):
    size = 384 * 1024 * 1024
    with mmap.mmap(-1, size) as pages:
        for i in range(0, size, mmap.PAGESIZE):
            pages[i] = 123
        time.sleep(duration_us / 1e6)
        if any(pages[i] != 123 for i in range(0, size, mmap.PAGESIZE)):
            raise RuntimeError("Invalid memory readback")
        return size


async def _process(kind, duration_us):
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        __file__,
        kind,
        str(duration_us),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        # As in Pool, a restricted socketpair can lose wakeups from the thread
        # watcher. Child stdout is a bounded scalar or a three-integer list.
        if not hasattr(os, "pidfd_open"):
            while proc.returncode is None:
                await asyncio.sleep(0.01)
        data, _ = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(f"E5 {kind} child exited {proc.returncode}")
        return json.loads(data)
    finally:
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            if not hasattr(os, "pidfd_open"):
                while proc.returncode is None:
                    await asyncio.sleep(0.01)
            await asyncio.shield(proc.wait())


async def workload(tool: str, inputs: dict, args: dict):
    """Return a content commitment to this result and all direct dependencies."""
    duration_us = args["duration_us"]
    if type(duration_us) is not int or not 0 < duration_us <= 1_650_000:
        raise ValueError("Invalid workload duration")
    if set(inputs) != set(args["needs"]):
        raise ValueError("Dependency mismatch")
    parents = {}
    for name, output in inputs.items():
        if output["body"]["id"] != name or _digest(output["body"]) != output["sha256"]:
            raise ValueError("Invalid upstream digest")
        parents[name] = output["sha256"]
    if tool in ("trial.C", "trial.M"):
        result = await _process(tool[-1], duration_us)
    else:
        if tool == "trial.Q":
            result = sum(NUMBERS)
        elif tool == "trial.I":
            words = " ".join(TEXT).lower().split()
            if len(words) != 10 or words.count("os") != 3:
                raise ValueError("Invalid text replica")
            result = _digest(TEXT)
        elif tool == "trial.A":
            result = {"text": "ok", "orders": _digest(ORDERS)}
        elif tool == "trial.J" and len(parents) == 2:
            result = _digest(parents)
        else:
            raise ValueError("Invalid E5 operation")
        await asyncio.sleep(duration_us / 1e6)
    body = {"id": args["id"], "tool": tool, "result": result, "parents": parents}
    return {"body": body, "sha256": _digest(body)}


if __name__ == "__main__":
    operation = {"C": _burn_cpu, "M": _hold_memory}[sys.argv[1]]
    print(json.dumps(operation(int(sys.argv[2]))))
