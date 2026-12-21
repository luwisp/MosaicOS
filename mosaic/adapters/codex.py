"""Codex exec JSONL protocol. MCP authorization happens in the worker."""

import json
import os
import shutil
from pathlib import Path

from .base import Adapter, AdapterError


class CodexAdapter(Adapter):
    def command(self, root, server, env):
        env["CODEX_HOME"] = str(root)
        if key := os.getenv("CODEX_API_KEY") or os.getenv("OPENAI_API_KEY"):
            env["CODEX_API_KEY"] = key
        elif home := os.getenv("CODEX_HOME"):
            # Never persist trust, sessions or refreshed credentials to a user's
            # actual profile. Also omit its MCP servers, plugins and hooks.
            auth = Path(home) / "auth.json"
            if not auth.is_file():
                raise AdapterError("MISSING_CREDENTIALS", "CODEX_HOME does not contain auth.json")
            with (
                auth.open("rb") as source,
                open(root / "auth.json", "xb", opener=_private_file) as target,
            ):
                shutil.copyfileobj(source, target)
        else:
            raise AdapterError("MISSING_CREDENTIALS", "set CODEX_HOME or CODEX_API_KEY for codex")

        argv = [
            os.getenv("MOSAIC_CODEX_BIN", "codex"),
            "exec",
            "--json",
            "--ephemeral",
            "--skip-git-repo-check",
            "--sandbox",
            "read-only",
            "--ignore-user-config",
            "--ignore-rules",
            "-c",
            'web_search="disabled"',
        ]
        for feature in (
            "shell_tool",
            "unified_exec",
            "apps",
            "browser_use",
            "computer_use",
            "hooks",
            "plugins",
            "multi_agent",
        ):
            argv += ["--disable", feature]
        if model := os.getenv("MOSAIC_CODEX_MODEL"):
            argv += ["--model", model]
        settings = {
            "command": server["command"],
            "args": server["args"],
            "env.MOSAIC_BRIDGE_SOCKET": server["env"]["MOSAIC_BRIDGE_SOCKET"],
            "required": True,
            # Non-interactive exec cannot show a consent dialog. For these ten
            # tools only, delegate the decision to the synchronous Mosaic gate.
            "default_tools_approval_mode": "approve",
            "tool_timeout_sec": 610,
        }
        for name, value in settings.items():
            argv += ["-c", f"mcp_servers.mosaic.{name}={json.dumps(value)}"]
        return [*argv, "-"]

    def consume(self, event):
        kind = event.get("type")
        if kind == "turn.completed":
            usage = event.get("usage") or {}
            self.usage["prompt_tokens"] += usage.get("input_tokens", 0)
            self.usage["completion_tokens"] += usage.get("output_tokens", 0)
        elif kind == "turn.failed":
            raise AdapterError("HARNESS_FAILED", "Codex turn failed")
        elif kind == "item.completed":
            item = event["item"]
            if item["type"] == "agent_message":
                self.delta(item["text"])
                if item.get("phase") != "commentary":
                    self.result = item["text"]
            elif item["type"] in ("command_execution", "file_change", "mcp_tool_call"):
                self.emit(
                    {
                        "event": "tool_notice",
                        "tool": item.get("tool", item["type"]),
                        "call_id": item.get("id"),
                        "status": item.get("status"),
                    }
                )
                if item["type"] == "file_change":
                    self.delta(json.dumps(item.get("changes", []), ensure_ascii=False))


def _private_file(path, flags):
    return os.open(path, flags, 0o600)
