"""Linux worker and its independent process-group reaper. Run via python -I."""

import codecs
import ctypes
import json
import os
import selectors
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path

PR_SET_CHILD_SUBREAPER = 36
OUTPUT_LIMIT = 64 * 1024


def _subreaper():
    # Collect orphaned descendants here instead of relying on the host's PID 1.
    if ctypes.CDLL(None, use_errno=True).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER")


def _reap_tree():
    # Re-check after every generation. Also covers a child that called setsid().
    children = Path(f"/proc/self/task/{os.getpid()}/children")
    while pids := children.read_text().split():
        for pid in map(int, pids):
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        for pid in map(int, pids):
            with suppress(ChildProcessError):
                os.waitpid(pid, 0)


def _emit(event):
    print(json.dumps(event, ensure_ascii=False), flush=True)
    if event["event"] == "tool_call":
        return json.loads(sys.stdin.buffer.readline())


def _command(argv):
    if not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
        raise ValueError("expected a non-empty argv array")
    if not argv[0] or ("/" in argv[0] and not os.path.isabs(argv[0])):
        raise ValueError("use an executable name or absolute path")
    executable = shutil.which(argv[0], path="/usr/bin:/bin")
    if not executable:
        raise FileNotFoundError(argv[0])

    # Drain both pipes even after reaching the limit. A full pipe must never
    # stall the child, and an unbounded communicate() can exhaust the daemon.
    buffers = {"stdout": bytearray(), "stderr": bytearray()}
    decoders = {key: codecs.getincrementaldecoder("utf-8")("replace") for key in buffers}
    truncated = False
    with (
        subprocess.Popen(
            [executable, *argv[1:]],
            shell=False,
            env=os.environ,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as proc,
        selectors.DefaultSelector() as pipes,
    ):
        pipes.register(proc.stdout, selectors.EVENT_READ, "stdout")
        pipes.register(proc.stderr, selectors.EVENT_READ, "stderr")
        while pipes.get_map():
            if proc.poll() is not None:
                # A background job may have inherited the pipes.
                _reap_tree()
            for key, _ in pipes.select(0.1):
                chunk = os.read(key.fd, 16384)
                if not chunk:
                    pipes.unregister(key.fileobj)
                    if tail := decoders[key.data].decode(b"", final=True):
                        _emit({"event": "output_delta", "stream": key.data, "text": tail})
                    continue
                buf = buffers[key.data]
                remaining = OUTPUT_LIMIT - len(buf)
                truncated |= len(chunk) > remaining
                buf.extend(chunk[:remaining])
                if text := decoders[key.data].decode(chunk[:remaining]):
                    _emit({"event": "output_delta", "stream": key.data, "text": text})
    _reap_tree()
    return {
        "text": buffers["stdout"].decode("utf-8", "replace"),
        "stderr": buffers["stderr"].decode("utf-8", "replace"),
        "returncode": proc.returncode,
        "truncated": truncated,
    }


def _mock(request):
    fault = request.get("fault")
    delay = request.get("delay_ms", 0)
    text = request.get("text", "")
    if not isinstance(text, str) or not isinstance(delay, int) or delay < 0:
        raise ValueError("expected text and nonnegative delay_ms")
    if fault == "crash":
        os._exit(70)
    if fault in ("hang", "spawn"):
        if fault == "spawn":
            # Keep a descendant in this group for cancellation and crash tests.
            subprocess.Popen(["/usr/bin/sleep", "86400"], stdin=subprocess.DEVNULL)
        while True:
            signal.pause()
    if fault:
        raise ValueError(f"unknown fault: {fault}")
    time.sleep(delay / 1000)
    return {"text": text}


def _serve(kind, scratch):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from mosaic.adapters.base import AdapterError

    adapter = None
    if kind == "codex":
        from mosaic.adapters.codex import CodexAdapter

        adapter = CodexAdapter(scratch, _emit)
    elif kind == "dsh":
        from mosaic.adapters.dsh import DshAdapter, DshSessionAdapter

        driver = DshSessionAdapter if os.getenv("MOSAIC_HARNESS_KEY") else DshAdapter
        adapter = driver(scratch, _emit)
    elif kind == "opencode":
        from mosaic.adapters.opencode import OpenCodeAdapter

        adapter = OpenCodeAdapter(scratch, _emit)
    elif kind == "claude":
        from mosaic.adapters.claude import ClaudeCodeAdapter

        adapter = ClaudeCodeAdapter(scratch, _emit)
    elif kind == "llm":
        from mosaic.adapters.llm import LlmAdapter

        adapter = LlmAdapter(scratch, _emit)
    _subreaper()
    pid = os.getpid()
    print(json.dumps({"pid": pid}), flush=True)
    for line in sys.stdin.buffer:
        try:
            request = json.loads(line)
            if adapter:
                try:
                    result = adapter.run(request)
                finally:
                    _reap_tree()
            else:
                result = _command(request.get("argv")) if kind == "cli" else _mock(request)
            response = {
                "event": "final",
                "usage": result.pop("usage", {}),
                "result": {"pid": pid, **result},
            }
        except AdapterError as exc:
            response = {"error": exc.code, "message": str(exc)}
        except FileNotFoundError as exc:
            response = {"error": "COMMAND_NOT_FOUND", "message": str(exc)}
        except (ValueError, OverflowError, OSError) as exc:
            response = {"error": "INVALID_REQUEST", "message": str(exc)}
        print(json.dumps(response, ensure_ascii=False), flush=True)


def _supervise(kind, shutdown, scratch):
    # Outside the worker's process group, this reaper remains responsive even
    # while the whole worker group is SIGSTOP'ed. EOF also detects daemon SIGKILL.
    _subreaper()
    read_fd, write_fd = os.pipe2(os.O_NONBLOCK)
    signal.signal(signal.SIGCHLD, lambda *_: None)
    signal.signal(signal.SIGTERM, lambda *_: None)
    signal.set_wakeup_fd(write_fd)
    pid = os.fork()
    if pid == 0:
        signal.set_wakeup_fd(-1)
        signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        for fd in (read_fd, write_fd, shutdown):
            os.close(fd)
        os.setpgid(0, 0)
        _serve(kind, scratch)
        return

    try:
        os.setpgid(pid, pid)
        with selectors.DefaultSelector() as poller:
            poller.register(shutdown, selectors.EVENT_READ)
            poller.register(read_fd, selectors.EVENT_READ)
            while True:
                for key, _ in poller.select():
                    if key.fd == shutdown or signal.SIGTERM in os.read(read_fd, 4096):
                        return
                    # SIGCHLD on suspend/resume is not an exit. Keep the PID
                    # allocated until after killpg so it cannot be reused.
                    if os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                        return
    finally:
        with suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)
        _reap_tree()


if __name__ == "__main__":
    # Parent owns the directory so SIGKILL of a model worker leaves no credentials behind.
    with tempfile.TemporaryDirectory(prefix="mosaic-", dir="/tmp") as root:
        _supervise(sys.argv[1], int(sys.argv[2]), Path(root))
