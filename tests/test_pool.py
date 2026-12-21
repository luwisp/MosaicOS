import asyncio
import ctypes
import os
import signal
import sys
from pathlib import Path

import pytest

from mosaic.pool import Pool, PoolError


@pytest.fixture
async def pool(tmp_path):
    p = Pool(tmp_path)
    try:
        yield p
    finally:
        await asyncio.wait_for(p.close(), 5)


async def until(predicate):
    async with asyncio.timeout(5):
        while not (result := predicate()):
            await asyncio.sleep(0.01)
        return result


def children(pid):
    return [int(p) for p in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]


def gone(*pids):
    # kill(pid, 0) alone does not distinguish a zombie from a live process.
    return all(not Path(f"/proc/{p}").exists() for p in pids)


async def test_instances_and_serial_stdio(pool):
    a = await pool.start("one")
    b = await pool.start("two")
    assert a["pid"] != b["pid"]
    assert os.getpgid(a["pid"]) == a["pid"]
    assert a["worker_cpu_seconds"] >= 0 and a["worker_rss_bytes"] > 0
    with pytest.raises(PoolError) as failure:
        await pool.start("one")
    assert failure.value.code == "ALREADY_EXISTS"
    messages = [f"{i}\n消息" for i in range(20)]
    results = await asyncio.gather(*(pool.run("one", {"text": msg}) for msg in messages))
    assert [r["text"] for r in results] == messages
    assert {r["pid"] for r in results} == {a["pid"]}
    await pool.close()
    assert gone(a["pid"], b["pid"])


async def test_suspend_resume_terminate_and_restart(pool):
    first = await pool.start("a")
    assert (await pool.control("a", "suspend"))["state"] == "SUSPENDED"
    await until(lambda: Path(f"/proc/{first['pid']}/stat").read_text().split()[2] == "T")
    with pytest.raises(PoolError, match="SUSPENDED"):
        await pool.run("a", {"text": "stopped"})
    assert (await pool.control("a", "resume"))["state"] == "RUNNING"
    assert (await pool.run("a", {"text": "ok"}))["pid"] == first["pid"]
    assert (await pool.control("a", "terminate"))["state"] == "TERMINATED"
    assert gone(first["pid"])
    restarted = await pool.control("a", "restart")
    assert first["instance_id"] != restarted["instance_id"]
    assert restarted["restarts"] == 1


async def test_cancel_reaps_tree_without_replaying_queue(pool):
    first = await pool.start("a")
    running = asyncio.create_task(pool.run("a", {"fault": "spawn"}))
    (grandchild,) = await until(lambda: children(first["pid"]))
    assert os.getpgid(grandchild) == first["pid"]
    pending = asyncio.create_task(pool.run("a", {"text": "queued"}))
    stale = asyncio.create_task(pool.run("a", {"text": "stale"}))
    await asyncio.sleep(0)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert not running.done()
    assert pool.list()[0]["instance_id"] == first["instance_id"]
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    with pytest.raises(PoolError) as failure:
        await stale
    assert failure.value.code == "STALE_INSTANCE"
    assert gone(first["pid"], grandchild)
    assert (await pool.run("a", {"text": "next"}))["pid"] != first["pid"]


async def test_stop_while_suspended_and_busy(pool):
    worker = await pool.start("a")
    running = asyncio.create_task(pool.run("a", {"fault": "spawn"}))
    (grandchild,) = await until(lambda: children(worker["pid"]))
    await pool.control("a", "suspend")
    await asyncio.wait_for(pool.close(), 5)
    assert gone(worker["pid"], grandchild)
    with pytest.raises(PoolError) as failure:
        await running
    assert failure.value.code == "WORKER_EXITED"
    with pytest.raises(PoolError):
        await pool.start("b")


async def test_unexpected_exit_and_crash_limit(pool):
    worker = await pool.start("a")
    os.kill(worker["pid"], signal.SIGKILL)
    await until(lambda: pool.list()[0]["restarts"] and pool.list()[0]["state"] == "RUNNING")
    assert gone(worker["pid"])
    for _ in range(3):
        with pytest.raises(PoolError) as failure:
            await pool.run("a", {"fault": "crash"})
        assert failure.value.code == "WORKER_EXITED"
    (status,) = pool.list()
    assert status["state"] == "FAILED"
    assert status["restarts"] == 3
    await pool.control("a", "restart")
    assert (await pool.run("a", {"text": "ok"}))["text"] == "ok"


async def test_command_isolation_limits_and_errors(pool, tmp_path, monkeypatch):
    monkeypatch.setenv("MOSAIC_TEST_SECRET", "should never reach subprocesses")
    fake = tmp_path / "pwd"
    fake.write_text("#!/bin/sh\necho fake\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    await pool.start("cli", "cli")
    assert (await pool.run("cli", {"argv": ["pwd"]}))["text"].strip() == str(tmp_path)
    env = (await pool.run("cli", {"argv": ["env"]}))["text"].splitlines()
    assert set(env) == {"LANG=C.UTF-8", "PATH=/usr/bin:/bin"}
    result = await pool.run("cli", {"argv": ["echo", "$(touch oops)"]})
    assert result["text"] == "$(touch oops)\n"
    assert not (tmp_path / "oops").exists()
    for bad in (["./pwd"], ["not-a-real-command"], [], ["uname", 1]):
        with pytest.raises(PoolError):
            await pool.run("cli", {"argv": bad})
    code = "import sys; print('x'*200000); print('y'*200000,file=sys.stderr); sys.exit(7)"
    result = await pool.run("cli", {"argv": [sys.executable, "-c", code]})
    assert result["returncode"] == 7 and result["truncated"]
    assert result["text"] == "x" * 65536
    assert result["stderr"] == "y" * 65536


async def test_reaps_detached_child_even_on_success(pool):
    await pool.start("cli", "cli")
    code = "import subprocess; print(subprocess.Popen(['sleep', '60'], start_new_session=True).pid)"
    result = await asyncio.wait_for(pool.run("cli", {"argv": [sys.executable, "-c", code]}), 5)
    assert result["returncode"] == 0
    assert gone(int(result["text"]))


async def test_daemon_sigkill_reaps_stopped_group(tmp_path):
    # Become temporary init for the orphaned supervisor in this test. This
    # allows checking its actual exit code even inside a container.
    libc = ctypes.CDLL(None)
    old = ctypes.c_int()
    assert libc.prctl(37, ctypes.byref(old), 0, 0, 0) == 0  # PR_GET_CHILD_SUBREAPER
    assert libc.prctl(36, 1, 0, 0, 0) == 0  # PR_SET_CHILD_SUBREAPER
    script = """
import asyncio, sys
from mosaic.pool import Pool

async def run():
    pool = Pool(sys.argv[1])
    worker = await pool.start('mock')
    print(worker['pid'], flush=True)
    await pool.run('mock', {'fault': 'spawn'})

asyncio.run(run())
"""
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            script,
            str(tmp_path),
            cwd=Path(__file__).resolve().parents[1],
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            pid = int(await asyncio.wait_for(proc.stdout.readline(), 5))
            (child,) = await until(lambda: children(pid))
            supervisor = int(Path(f"/proc/{pid}/stat").read_text().split()[3])
            os.killpg(pid, signal.SIGSTOP)
        finally:
            if proc.returncode is None:
                proc.kill()
            await until(lambda: proc.returncode is not None)
            await proc.wait()
        await until(lambda: os.waitpid(supervisor, os.WNOHANG)[0])
        assert gone(pid, child, supervisor)
    finally:
        assert libc.prctl(36, old.value, 0, 0, 0) == 0
