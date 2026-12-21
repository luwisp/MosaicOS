"""Claude Code headless harness with a private MCP server and native session storage."""

import json
import os
from pathlib import Path

from .base import AdapterError
from .session_harness import SessionHarness


class ClaudeCodeAdapter(SessionHarness):
    def command(self, root, server, env):
        model = os.environ["MOSAIC_HARNESS_MODEL"]
        claude_bin = os.environ["MOSAIC_CLAUDE_BIN"]
        mcp_path = root / "mcp.json"
        mcp_path.write_text(
            json.dumps(
                {
                    "mcpServers": {
                        "mosaic": {
                            "command": server["command"],
                            "args": server["args"],
                            "env": server["env"],
                        }
                    }
                }
            ),
            encoding="utf-8",
        )
        claude_state = self.session_root / ".claude.json"
        if not claude_state.is_file():
            claude_state.write_text(json.dumps({"hasCompletedOnboarding": True}), encoding="utf-8")
        base = os.environ["MOSAIC_HARNESS_URL"].rstrip("/")
        anthropic_base = (base[:-3] if base.endswith("/v1") else base) + "/apps/anthropic"
        bin_dir = str(Path(claude_bin).parent)
        path_parts = [bin_dir, env.get("PATH", "/usr/bin:/bin")]
        env.update(
            HOME=str(self.session_root),
            PATH=":".join(dict.fromkeys(p for p in path_parts if p)),
            ANTHROPIC_BASE_URL=anthropic_base,
            ANTHROPIC_AUTH_TOKEN=os.environ["MOSAIC_HARNESS_KEY"],
            ANTHROPIC_MODEL=model,
            CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC="1",
            DISABLE_AUTOUPDATER="1",
            NODE_OPTIONS="--max-old-space-size=384",
        )
        command = [
            claude_bin,
            "-p",
            "--output-format",
            "stream-json",
            "--verbose",
            "--model",
            model,
            "--tools",
            "",
            "--mcp-config",
            str(mcp_path),
            "--strict-mcp-config",
            "--allowedTools",
            "mcp__mosaic__*",
        ]
        if self.native_id:
            command.extend(["--resume", self.native_id])
        return command

    def consume(self, event):
        if sid := event.get("session_id"):
            self.native_id = sid
        etype = event.get("type")
        if etype == "assistant":
            message = event.get("message") or {}
            for block in message.get("content") or []:
                if isinstance(block, dict) and block.get("type") == "text":
                    text = block.get("text") or ""
                    if text:
                        self.delta(text)
                        self.result = ((self.result or "") + text)[-65536:]
        elif etype == "result":
            usage = event.get("usage") or {}
            self.usage["prompt_tokens"] += (
                int(usage.get("input_tokens", 0))
                + int(usage.get("cache_read_input_tokens", 0))
                + int(usage.get("cache_creation_input_tokens", 0))
            )
            self.usage["completion_tokens"] += int(usage.get("output_tokens", 0))
            final_text = event.get("result")
            if event.get("is_error"):
                raise AdapterError("HARNESS_FAILED", str(final_text or "Claude Code error"))
            if isinstance(final_text, str):
                if final_text and not self.result:
                    self.delta(final_text)
                self.result = (final_text or self.result or "")[-65536:]
