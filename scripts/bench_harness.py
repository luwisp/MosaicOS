"""Bench 5. Measure wall time at the receiving client, with one warm connection.

No in-process timestamps from the service are used for first output. RSS is a
sum across surviving PIDs after each task and includes shared pages per PID.
"""

import asyncio
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

from scripts.cluster import ROOT, reserve

COMMAND = ["python3", "--version"]
PROMPT = "Reply with only the word OK. Do not use tools."


def resident(pid):
    root = Path("/proc") / str(pid)
    try:
        pages = int((root / "statm").read_text().split()[1])
        children = (root / "task" / str(pid) / "children").read_text().split()
    except (FileNotFoundError, ProcessLookupError):
        return 0
    return pages * os.sysconf("SC_PAGE_SIZE") / 2**20 + sum(resident(c) for c in children)


def direct(pty):
    env = {"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"}
    start = time.perf_counter_ns()
    reader, writer = os.openpty() if pty else os.pipe()
    try:
        with subprocess.Popen(
            COMMAND, env=env, stdin=subprocess.DEVNULL, stdout=writer, stderr=writer
        ) as proc:
            os.close(writer)
            writer = None
            chunk = os.read(reader, 512)
            elapsed = (time.perf_counter_ns() - start) / 1e6
            if proc.wait(timeout=4) or not chunk.startswith(b"Python "):
                raise RuntimeError("direct command failed")
        return {"first_byte_ms": elapsed, "rss_mib": 0.0}
    finally:
        os.close(reader)
        if writer is not None:
            os.close(writer)


async def direct_dsh():
    from mosaic.adapters.dsh import _DISABLED

    with tempfile.TemporaryDirectory(prefix="dsh-direct-") as tmp:
        patch = Path(tmp) / "patch.yml"
        patch.write_text(json.dumps([{"id": item, "disabled": True} for item in _DISABLED]))
        env = {
            "DEEPSEEK_API_KEY": os.environ["DEEPSEEK_API_KEY"],
            "HOME": tmp,
            "DSH_HOME": tmp + "/dsh",
            "DSH_PERMISSION_MODE": "read-only",
            "LANG": "C.UTF-8",
            "PATH": "/usr/bin:/bin",
        }
        start = time.perf_counter_ns()
        proc = await asyncio.create_subprocess_exec(
            shutil.which("dsh"),
            "headless",
            "--patch",
            str(patch),
            "--json",
            "-",
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd=tmp,
            env=env,
        )
        try:
            proc.stdin.write(PROMPT.encode())
            proc.stdin.close()
            first_ms = None
            text = ""
            async with asyncio.timeout(60):
                async for line in proc.stdout:
                    event = json.loads(line)
                    if event.get("type") == "text" and event.get("text"):
                        if first_ms is None:
                            first_ms = (time.perf_counter_ns() - start) / 1e6
                        text += event["text"]
                if await proc.wait() or text.strip() != "OK" or first_ms is None:
                    raise RuntimeError("Unexpected dsh reply")
            return {"first_byte_ms": first_ms, "rss_mib": 0.0}
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()


async def first(lines, live):
    async for line in lines:
        if line.startswith("data: "):
            end = time.perf_counter_ns()
            event = json.loads(line[6:])
            if not event["text"] or (not live and not event["text"].startswith("Python ")):
                raise RuntimeError("Unexpected first bytes")
            return end, event["task_id"]
    raise RuntimeError("SSE connection lost")


async def measure(client, lines, sid, pty, proc, live):
    payload = {"text": " ".join(COMMAND)} if pty else {"argv": COMMAND}
    body = {"session_id": sid, "payload": payload, "blocking": False}
    if live:
        body.update(payload={"text": PROMPT}, timeout_ms=60000)
    async with asyncio.timeout(65 if live else 8):
        start = time.perf_counter_ns()
        (end, tid), resp = await asyncio.gather(
            first(lines, live), client.post("/v1/send", json=body)
        )
        assert resp.raise_for_status().json()["task_id"] == tid
        while True:
            row = (await client.get("/v1/tasks/" + tid)).raise_for_status().json()
            if row["state"] != "working":
                break
            await asyncio.sleep(0.002)
        if row["state"] != "completed" or row["result"]["returncode"] != 0:
            raise RuntimeError("Mosaic command failed")
        if live and row["result"]["text"].strip() != "OK":
            raise RuntimeError("Unexpected response from dsh via SSE")
        return {"task_id": tid, "first_byte_ms": (end - start) / 1e6, "rss_mib": resident(proc.pid)}


async def pair(samples, pty, live=False):
    kind = "PTY" if pty else "CLI"
    token = secrets.token_hex(24)
    port = reserve()
    spec = {
        "name": "runner",
        "kind": "dsh" if pty else "cli",
        "env_allowlist": ["MOSAIC_DSH_MODE"] if pty else [],
    }
    if live:
        kind = "dsh headless"
        spec["env_allowlist"] = ["DEEPSEEK_API_KEY"]
    with tempfile.TemporaryDirectory(prefix="mosaic-bench5-") as tmp:
        filename = Path(tmp) / "agents.json"
        filename.write_text(json.dumps([spec]))
        env = dict(
            os.environ,
            MOSAIC_TOKEN=token,
            MOSAIC_ADMIN_TOKEN=secrets.token_hex(24),
            MOSAIC_DSH_MODE="pty",
        )
        proc = await asyncio.create_subprocess_exec(
            *[
                sys.executable,
                "-m",
                "mosaic",
                "daemon",
                "--node",
                "bench",
                "--port",
                str(port),
                "--data",
                tmp,
                "--rate",
                "4096",
                "--agents-file",
                str(filename),
            ],
            cwd=ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                trust_env=False,
                timeout=70,
                headers={"Authorization": f"Bearer {token}"},
            ) as client:
                async with asyncio.timeout(12):
                    while True:
                        if proc.returncode is not None:
                            raise RuntimeError("bench daemon unavailable")
                        try:
                            (await client.get("/health")).raise_for_status()
                            break
                        except httpx.ConnectError:
                            await asyncio.sleep(0.05)
                agent = "mosaic://local/runner"
                sid = (
                    (
                        await client.post(
                            "/v1/sessions",
                            json={
                                "source": agent,
                                "target": agent,
                                "max_turns": 10000,
                                "ttl": 3600,
                            },
                        )
                    )
                    .raise_for_status()
                    .json()["session_id"]
                )
                baseline, wrapped = [], []
                async with client.stream("GET", "/v1/events/stream?types=output_delta") as stream:
                    stream.raise_for_status()
                    lines = stream.aiter_lines()
                    assert (await anext(lines)).startswith(":")
                    warmup = 0 if live else 2
                    for i in range(samples + warmup):
                        a = await direct_dsh() if live else direct(pty)
                        b = await measure(client, lines, sid, pty, proc, live)
                        if i >= warmup:
                            baseline.append(a)
                            wrapped.append(b)
                return [
                    {"label": kind + " direct", "rows": baseline},
                    {"label": kind + " via SSE", "rows": wrapped},
                ]
        finally:
            if proc.returncode is None:
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 8)
            except TimeoutError:
                proc.kill()
                await proc.wait()


def run(samples=30):
    doc = {
        "benchmark": 5,
        "command": COMMAND,
        "groups": [*asyncio.run(pair(samples, False)), *asyncio.run(pair(samples, True))],
        "warmup_pairs": 2,
        "model": "dsh PTY fallback, no remote inference",
        "first_byte": "client request to first non-empty SSE output event, or spawn to first pipe/pty read",
        "rss": "sum of surviving daemon, supervisor and single worker RSS after completion, in MiB; direct command has exited, zero retained RSS; excludes client, shared pages counted per process",
    }
    if os.getenv("MOSAIC_BENCH_DSH") == "1":
        doc["model_supplement"] = {
            "prompt": PROMPT,
            "warmup_pairs": 0,
            "groups": asyncio.run(pair(5, True, live=True)),
        }
    return doc
