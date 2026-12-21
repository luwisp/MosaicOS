"""Shared JSONL driver, including a pre-execution channel for MCP requests."""

import http.client
import json
import os
import selectors
import socket
import subprocess
import sys
import tempfile
import uuid
from abc import ABC, abstractmethod
from pathlib import Path

from mosaic import mcp_bridge

from .environment import user_settings

OUTPUT_LIMIT = 64 * 1024
MAX_LINE = 2 * 1024 * 1024


class AdapterError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class Adapter(ABC):
    def __init__(self, scratch, emit):
        self.scratch = scratch
        self.emit = emit

    @abstractmethod
    def command(self, root: Path, server: dict, env: dict) -> list[str]:
        """Return a shell-free command and populate its private environment."""

    @abstractmethod
    def consume(self, event: dict):
        """Translate a harness event. Only the private MCP channel can request a tool."""

    @staticmethod
    def _redact(text):
        for key in (
            "MOSAIC_TOKEN",
            "DEEPSEEK_API_KEY",
            "CODEX_API_KEY",
            "OPENAI_API_KEY",
            "MOSAIC_HARNESS_KEY",
        ):
            if value := os.getenv(key):
                text = text.replace(value, "[REDACTED]")
        return text

    def delta(self, text, stream="stdout"):
        if not text or self.remaining <= 0:
            return
        chunk = self._redact(text).encode("utf-8")[: self.remaining]
        self.remaining -= len(chunk)
        self.emit(
            {"event": "output_delta", "stream": stream, "text": chunk.decode("utf-8", "ignore")}
        )

    def authorize(self, tool, args):
        call_id = uuid.uuid4().hex
        decision = self.emit({"event": "tool_call", "call_id": call_id, "tool": tool, "args": args})
        if not decision or decision.get("approved") is not True:
            code = (decision or {}).get("error") or "DENIED_BY_POLICY"
            raise AdapterError(code, "tool refused: " + tool)
        return call_id

    def tool_names(self):
        return None

    def invoke(self, tool, args):
        mcp_bridge.validate(tool, args)
        return self.authorize(tool, args), mcp_bridge.call_tool(tool, args, self.task_id)

    def _mcp(self, listener):
        # The server subprocess only knows this socket. Neither it nor the
        # model process is given the daemon credential or the HTTP destination.
        conn, _ = listener.accept()
        with conn:
            conn.settimeout(5)
            try:
                with conn.makefile("rb") as incoming:
                    data = json.loads(incoming.readline(mcp_bridge.MAX_REQUEST + 1))
                tool, args = data["tool"], data["args"]
                call_id, reply = self.invoke(tool, args)
            except AdapterError as exc:
                if self.tool_names() is None:
                    raise
                reply = {"isError": True, "text": exc.code}
            except (KeyError, ValueError, TypeError, OSError, http.client.HTTPException):
                reply = {"isError": True, "text": "Invalid tool call or unavailable daemon"}
            else:
                self.emit(
                    {
                        "event": "tool_notice",
                        "tool": tool,
                        "call_id": call_id,
                        "status": "failed" if reply["isError"] else "completed",
                    }
                )
                if not reply["isError"]:
                    self.step += 1
                    self.emit(
                        {
                            "event": "checkpoint",
                            "step": self.step,
                            "state": {"tool": tool, "result": reply["text"][:4096]},
                        }
                    )
            try:
                conn.sendall(json.dumps(reply, ensure_ascii=False).encode() + b"\n")
            except (BrokenPipeError, ConnectionResetError):
                pass  # client gave up during an approval wait

    def _read(self, proc, listener):
        raw = bytearray()
        with selectors.DefaultSelector() as pipes:
            pipes.register(proc.stdout, selectors.EVENT_READ)
            pipes.register(proc.stderr, selectors.EVENT_READ)
            pipes.register(listener, selectors.EVENT_READ)
            while len(pipes.get_map()) > 1:
                for key, _ in pipes.select():
                    if key.fileobj is listener:
                        self._mcp(listener)
                        continue
                    chunk = os.read(key.fd, OUTPUT_LIMIT)
                    if not chunk:
                        pipes.unregister(key.fd)
                        if key.fileobj is proc.stdout and raw:
                            self._parse(bytes(raw))
                        continue
                    if key.fileobj is proc.stderr:
                        # Raw provider diagnostics can include API keys, auth
                        # headers or local paths. Only publish parsed events.
                        continue
                    raw.extend(chunk)
                    while (end := raw.find(b"\n")) >= 0:
                        self._parse(bytes(raw[:end]))
                        del raw[: end + 1]
                    if len(raw) > MAX_LINE:
                        raise AdapterError("HARNESS_PROTOCOL", "JSONL frame too large")

    def _parse(self, raw):
        try:
            event = json.loads(raw)
            if isinstance(event, dict):
                self.consume(event)
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            raise AdapterError("HARNESS_PROTOCOL", "invalid JSONL event") from exc

    def run(self, request):
        prompt = request.get("text")
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("expected text prompt")
        resume = request.get("resume_from") or {}
        self.step = resume.get("step", 0)
        self.task_id = request.get("task_id")
        if resume:
            prompt += "\n\nResume after this completed checkpoint. Do not repeat its actions:\n"
            prompt += json.dumps(resume, ensure_ascii=False)
        self.remaining = OUTPUT_LIMIT
        self.result = None
        self.usage = {"prompt_tokens": 0, "completion_tokens": 0}
        with (
            tempfile.TemporaryDirectory(dir=self.scratch) as tmp,
            socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener,
            tempfile.TemporaryFile() as stdin,
        ):
            address = str(Path(tmp) / "mcp.sock")
            listener.bind(address)
            listener.listen()
            server = {
                "command": sys.executable,
                "args": ["-I", str(Path(mcp_bridge.__file__).resolve())],
                "env": {"MOSAIC_BRIDGE_SOCKET": address},
            }
            path = "/usr/bin:/bin"
            if node := os.environ.get("MOSAIC_NODE_BIN"):
                path = str(Path(node).parent) + ":" + path
            env = {**user_settings(os.environ), "HOME": tmp, "PATH": path, "LANG": "C.UTF-8"}
            if names := self.tool_names():
                server["env"]["MOSAIC_BRIDGE_TOOLS"] = ",".join(names)
            argv = self.command(Path(tmp), server, env)
            stdin.write(prompt.encode("utf-8"))
            stdin.seek(0)
            with subprocess.Popen(
                argv,
                stdin=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
                cwd=getattr(self, "cwd", None),
            ) as proc:
                try:
                    self._read(proc, listener)
                    status = proc.wait()
                finally:
                    if proc.poll() is None:
                        proc.kill()
        if status or not isinstance(self.result, str):
            raise AdapterError(
                "HARNESS_FAILED", f"harness exited with status {status} without a valid result"
            )
        text = self._redact(self.result).encode("utf-8")
        return {
            "text": text[:OUTPUT_LIMIT].decode("utf-8", "ignore"),
            "returncode": status,
            "truncated": len(text) > OUTPUT_LIMIT,
            "usage": self.usage,
        }
