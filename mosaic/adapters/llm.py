"""OpenAI-compatible HTTP LLM adapter (Ollama, llama.cpp, DeepSeek, OpenAI, Gemini, OpenRouter)."""

import json
import os
import urllib.error
import urllib.request
from pathlib import Path

from .base import AdapterError


class LlmAdapter:
    def __init__(self, scratch: Path, emit):
        self.scratch = scratch
        self.emit = emit

    def run(self, request: dict) -> dict:
        text = request.get("text")
        if not isinstance(text, str) or not text.strip():
            raise AdapterError("INVALID_REQUEST", "LLM agent requires non-empty text prompt")

        base_url = (os.environ.get("MOSAIC_LLM_BASE_URL") or "http://127.0.0.1:11434/v1").rstrip(
            "/"
        )
        model = os.environ.get("MOSAIC_LLM_MODEL") or "qwen2.5-coder:7b"
        api_key = os.environ.get("MOSAIC_LLM_API_KEY") or "ollama"
        system_prompt = os.environ.get("MOSAIC_LLM_SYSTEM_PROMPT") or ""
        timeout_s = float(os.environ.get("MOSAIC_LLM_TIMEOUT_S") or "120")

        messages = []
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": text})

        payload = dict(model=model, messages=messages, stream=False)
        meta = request.get("coordinator", {})
        tools = bool(meta and not meta["direct"] and os.getenv("MOSAIC_LLM_TOOLS") == "1")
        if tools:
            from .tool_chat import COMPLETE

            payload["tools"] = [COMPLETE]
            messages[:-1] = [
                dict(
                    role="system",
                    content=system_prompt
                    + "\n必须调用一次 complete_step，以 summary 提交本步骤的完整最终内容。不要填 run_id 或 step_id，由系统绑定。",
                )
            ]
        body = json.dumps(payload, ensure_ascii=False).encode()
        url = f"{base_url}/chat/completions"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        }
        req = urllib.request.Request(url, data=body, headers=headers, method="POST")

        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                raw = resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            detail = "provider request failed"
            raise AdapterError("LLM_HTTP_ERROR", f"HTTP {exc.code}: {detail}") from exc
        except urllib.error.URLError as exc:
            raise AdapterError("LLM_UNREACHABLE", f"Cannot reach {url}: {exc.reason}") from exc
        except TimeoutError as exc:
            raise AdapterError("LLM_TIMEOUT", f"Timed out calling {url}") from exc

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise AdapterError("LLM_BAD_RESPONSE", f"Invalid JSON from {url}") from exc

        choices = data.get("choices") or []
        if not choices:
            raise AdapterError("LLM_EMPTY", f"No choices returned by {model}")

        message = choices[0].get("message") or {}
        content = message.get("content")
        if tools:
            from .tool_chat import handoff

            content = handoff(request, message, self.emit) or content
        if content is None:
            content = ""
        if not isinstance(content, str):
            content = json.dumps(content, ensure_ascii=False)

        if not content.strip():
            raise AdapterError("LLM_EMPTY", "Empty model response")
        if content:
            self.emit({"event": "output_delta", "stream": "stdout", "text": content})

        usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
        return {
            "text": content,
            "model": data.get("model") or model,
            "usage": usage,
        }
