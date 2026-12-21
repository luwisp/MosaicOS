"""DeepSeek Harness headless driver and explicit model-free PTY fallback."""

import codecs
import errno
import json
import os
import shlex
import subprocess

from .base import OUTPUT_LIMIT, Adapter, AdapterError
from .environment import user_settings
from .session_harness import SessionHarness

# dsh headless's Cordis preset includes local IO tools by default. Disable
# these at registration time, before the model can issue any tool call.
_DISABLED = (
    "tool-working-directory",
    "tool-bash",
    "tool-pwsh",
    "tool-jobs",
    "tool-fs",
    "tool-fs-search",
    "tool-skill",
    "tool-subagent-control",
    "tool-subagent-list-agents",
    "tool-subagent",
    "tool-subagent-fork",
    "tool-workflow",
    "tool-web",
    "agent-instructions",
    "skill-filesystem",
    "attachment-local",
    "session-telemetry-otel",
)


class DshAdapter(Adapter):
    def run(self, request):
        mode = os.getenv("MOSAIC_DSH_MODE", "headless")
        if mode == "pty":
            return self._pty(request)
        if mode != "headless":
            raise ValueError("MOSAIC_DSH_MODE must be headless or pty")
        return super().run(request)

    def command(self, root, server, env):
        if not (key := os.getenv("DEEPSEEK_API_KEY")):
            raise AdapterError("MISSING_CREDENTIALS", "set DEEPSEEK_API_KEY or MOSAIC_DSH_MODE=pty")
        env.update(
            DSH_HOME=str(root / "dsh"), DSH_PERMISSION_MODE="read-only", DEEPSEEK_API_KEY=key
        )
        plugins = [{"id": name, "disabled": True} for name in _DISABLED]
        plugins.append(
            {
                "insert": [
                    {
                        "id": "mosaic",
                        "name": "@deepseek-ai/dsh-mcp-client",
                        "config": {
                            "serverName": "mosaic",
                            "transport": "stdio",
                            **server,
                            "failOnStartupError": True,
                        },
                    }
                ],
            }
        )
        patch = root / "cordis.patch.yml"
        patch.write_text(json.dumps(plugins), encoding="utf-8")
        return [
            os.getenv("MOSAIC_DSH_BIN", "dsh"),
            "headless",
            "--patch",
            str(patch),
            "--json",
            "-",
        ]

    def consume(self, event):
        kind = event.get("type")
        if kind == "text":
            self.delta(event["text"])
        elif kind == "final":
            self.result = event["text"]
        elif kind == "status" and event.get("phase") == "step_end":
            usage = event.get("usage") or {}
            self.usage["prompt_tokens"] += usage.get("inputTokens", 0) + usage.get(
                "cacheReadTokens", 0
            )
            self.usage["completion_tokens"] += usage.get("outputTokens", 0)
        elif kind in ("tool_call", "tool_result"):
            # Observational events only. An MCP tool must separately cross the
            # worker's socket before it can access the HTTP API.
            self.emit(
                {
                    "event": "tool_notice",
                    "tool": event.get("tool", "tool_result"),
                    "call_id": event.get("callId"),
                    "status": event.get("status", "requested"),
                }
            )

    def _pty(self, request):
        text = request.get("text")
        if not isinstance(text, str) or "\n" in text or "\r" in text or "\0" in text:
            raise ValueError("expected one line of command arguments")
        argv = shlex.split(text)
        if not argv or not argv[0] or ("/" in argv[0] and not os.path.isabs(argv[0])):
            raise ValueError("expected an executable name or absolute path")
        self.authorize("shell", {"argv": argv})
        self.remaining = OUTPUT_LIMIT
        output = bytearray()
        truncated = False
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        master, slave = os.openpty()
        try:
            with subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=slave,
                stderr=slave,
                env={**user_settings(os.environ), "LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"},
            ) as proc:
                os.close(slave)
                slave = None
                while True:
                    try:
                        chunk = os.read(master, 16384)
                    except OSError as exc:
                        if exc.errno == errno.EIO:  # last PTY slave closed
                            break
                        raise
                    if not chunk:
                        break
                    size = OUTPUT_LIMIT - len(output)
                    truncated |= len(chunk) > size
                    output.extend(chunk[:size])
                    self.delta(decoder.decode(chunk[:size]))
        finally:
            if slave is not None:
                os.close(slave)
            os.close(master)
        return {
            "text": output.decode("utf-8", "replace"),
            "returncode": proc.returncode,
            "truncated": truncated,
        }


class DshSessionAdapter(SessionHarness, DshAdapter):
    def command(self, root, server, env):
        model = os.environ["MOSAIC_HARNESS_MODEL"]
        env.update(
            DSH_HOME=str(self.session_root / "dsh"),
            DSH_PERMISSION_MODE="read-only",
            MOSAIC_HARNESS_KEY=os.environ["MOSAIC_HARNESS_KEY"],
        )
        plugins = bailian_profile(model, os.environ["MOSAIC_HARNESS_URL"])
        plugins.append(
            {
                "insert": [
                    {
                        "id": "mosaic",
                        "name": "@deepseek-ai/dsh-mcp-client",
                        "config": {
                            "serverName": "mosaic",
                            "transport": "stdio",
                            **server,
                            "failOnStartupError": True,
                        },
                    }
                ]
            }
        )
        patch = root / "cordis.patch.yml"
        patch.write_text(json.dumps(plugins))
        command = [os.environ["MOSAIC_DSH_BIN"], "headless", "--patch", str(patch), "--json"]
        if self.native_id:
            command.extend(["--session-id", self.native_id])
        return [*command, "-"]

    def consume(self, event):
        if event.get("type") == "session":
            self.native_id = event["sessionId"]
        return super().consume(event)


def bailian_profile(model, base_url):
    """Create a restricted DSH profile for the model gateway."""
    provider = {
        "api": "openai-completions",
        "apiKeyEnv": "MOSAIC_HARNESS_KEY",
        "baseURL": base_url,
        "models": [{"id": model, "contextWindow": 32768, "maxTokens": 2048}],
    }
    return [
        *({"id": name, "disabled": True} for name in _DISABLED),
        {"id": "agent-default-model", "config": {"provider": "mosaic-bailian", "model": model}},
        {"id": "llm-pi-ai", "config": {"providers": {"mosaic-bailian": provider}}},
        {"id": "session-title-llm", "disabled": True},
    ]
