"""OpenCode headless harness with a private MCP server and native session storage."""

import json
import os

from .session_harness import SessionHarness


class OpenCodeAdapter(SessionHarness):
    def command(self, root, server, env):
        model = os.environ["MOSAIC_HARNESS_MODEL"]
        config = {
            "provider": {
                "bailian": {
                    "npm": "@ai-sdk/openai-compatible",
                    "options": {
                        "baseURL": os.environ["MOSAIC_HARNESS_URL"],
                        "apiKey": "{env:MOSAIC_HARNESS_KEY}",
                    },
                    "models": {model: {"name": model, "limit": {"context": 32768, "output": 2048}}},
                }
            },
            "enabled_providers": ["bailian"],
            "autoupdate": False,
            "permission": {"*": "deny", "mosaic_*": "allow"},
            "mcp": {
                "mosaic": {
                    "type": "local",
                    "command": [server["command"], *server["args"]],
                    "environment": server["env"],
                    "enabled": True,
                }
            },
        }
        env.update(
            HOME=str(self.session_root),
            OPENCODE_DISABLE_AUTOUPDATE="true",
            OPENCODE_DISABLE_LSP_DOWNLOAD="true",
            OPENCODE_DISABLE_MODELS_FETCH="true",
            OPENCODE_CONFIG_CONTENT=json.dumps(config),
            MOSAIC_HARNESS_KEY=os.environ["MOSAIC_HARNESS_KEY"],
        )
        command = [
            os.environ["MOSAIC_OPENCODE_BIN"],
            "run",
            "--format",
            "json",
            "--model",
            f"bailian/{model}",
        ]
        if self.native_id:
            command.extend(["--session", self.native_id])
        return command

    def consume(self, event):
        if event.get("sessionID"):
            self.native_id = event["sessionID"]
        part = event.get("part") or {}
        if event.get("type") == "text":
            text = part.get("text", "")
            self.delta(text)
            self.result = ((self.result or "") + text)[-65536:]
        elif event.get("type") == "step_finish":
            self.result = self.result or ""
            tokens = part.get("tokens") or {}
            self.usage["prompt_tokens"] += tokens.get("input", 0)
            self.usage["completion_tokens"] += tokens.get("output", 0)
