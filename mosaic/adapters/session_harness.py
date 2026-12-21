"""Persistent harness turns and scoped filesystem tools over the existing MCP socket."""

import hashlib
import os
import re
from pathlib import Path

from mosaic import mcp_bridge
from .base import Adapter, AdapterError


class SessionHarness(Adapter):
    def run(self, request):
        session = request.get("session_id")
        if not session:
            raise AdapterError("MISSING_SESSION", "Harness requires a Mosaic session")
        self.session_root = Path(self.scratch) / hashlib.sha256(session.encode()).hexdigest()
        self.session_root.mkdir(mode=0o700, exist_ok=True)
        self.cwd = self.session_root / "files"
        self.cwd.mkdir(mode=0o700, exist_ok=True)
        id_file = self.session_root / "session-id"
        self.native_id = id_file.read_text() if id_file.is_file() else None
        self.meta = request.get("coordinator") or {}
        self.handoff = False
        prompt = request["text"] + (
            "\nUse Mosaic workspace tools for any file access. "
            "Pass only a simple filename and limit files to 32 KiB."
        )
        needs_handoff = bool(self.meta and not self.meta["direct"])
        if needs_handoff:
            prompt += (
                "\nBefore you finish, you must call the Mosaic complete_step tool with summary "
                "and optional handoff_data. A text reply alone cannot deliver the result. "
                "Mosaic supplies the routing identifiers."
            )
        try:
            output = super().run({**request, "text": prompt})
            if needs_handoff and not self.handoff and self.native_id:
                # Give the same native conversation one opportunity to deliver its existing result.
                correction = super().run(
                    {
                        **request,
                        "text": "Use the Mosaic complete_step tool now with the completed result. Do not repeat file operations. A text-only reply will fail.",
                    }
                )
                correction["usage"] = {
                    name: quantity + output["usage"].get(name, 0)
                    for name, quantity in correction["usage"].items()
                }
                correction["text"] = correction["text"] or output["text"]
                output = correction
        finally:
            if self.native_id:
                id_file.write_text(self.native_id)
        if not self.native_id:
            raise AdapterError(
                "MISSING_NATIVE_SESSION", "Harness did not identify its native session"
            )
        if needs_handoff and not self.handoff:
            raise AdapterError("MISSING_HANDOFF", "Harness finished without successful MCP handoff")
        return {**output, "harness_session_id": self.native_id}

    def tool_names(self):
        names = ["workspace_read", "workspace_write"]
        if self.meta and not self.meta["direct"]:
            names.append("complete_step")
        return names

    def invoke(self, tool, args):
        if tool not in self.tool_names():
            raise ValueError("tool outside session")
        mcp_bridge.validate(
            tool, args, {**mcp_bridge.WORKSPACE_TOOLS, "complete_step": mcp_bridge.SCOPED_HANDOFF}
        )
        if tool == "complete_step":
            if self.handoff or not args["summary"].strip():
                raise ValueError("invalid or duplicate handoff")
            args = {**args, "run_id": self.meta["run_id"], "step_id": self.meta["step_id"]}
        else:
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", args["name"]):
                raise ValueError("invalid workspace filename")
        call_id = self.authorize(tool, args)
        if tool == "complete_step":
            reply = mcp_bridge.call_tool(tool, args, self.task_id)
            self.handoff = not reply["isError"]
        else:
            path = self.cwd / args["name"]
            if tool == "workspace_read":
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as file:
                    data = file.read(32769)
                if len(data) > 32768:
                    raise ValueError("file too large")
                message = data.decode()
            else:
                data = args["content"].encode()
                if len(data) > 32768:
                    raise ValueError("file too large")
                with os.fdopen(
                    os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600),
                    "wb",
                ) as file:
                    file.write(data)
                message = f"Wrote {len(data)} bytes to {path.name}"
            reply = {"isError": False, "text": message}
        return call_id, reply
