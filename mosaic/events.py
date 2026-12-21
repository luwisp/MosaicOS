"""Per-process SSE fanout. Events are hints. Durable state lives in Store."""

import asyncio
import json
import re
import secrets
import time
from collections import deque

from .protocol import node_of

_SECRET = re.compile(
    r"(?i)(bearer\s+|(?:token|password|api[_-]?key)\s*[=:]\s*)[^\s,;]+|\bsk-[\w-]{12,}"
)


class Events:
    def __init__(self, node="core"):
        self.node = node
        self.prefix = secrets.token_hex(6)
        self.seq = 0
        self.recent = deque(maxlen=256)
        self.listeners = {}
        self.secrets = ()

    def redact(self, text):
        for value in self.secrets:
            if value:
                text = text.replace(value, "[redacted]")
        return _SECRET.sub("[redacted]", text)

    def emit(self, event):
        if not self.listeners and not self.seq:
            return
        entry = dict(event)
        target = entry.get("target")
        entry.setdefault("node", node_of(target) if target else self.node)
        entry.setdefault("ts", time.time())
        for private in (
            "argv",
            "args",
            "fingerprint",
            "approval",
            "state_json",
            "token",
            "boot",
            "value",
        ):
            entry.pop(private, None)
        if "text" in entry:
            entry["text"] = self.redact(entry["text"])
        tid = entry.get("task_id")
        if target and tid:
            params = {"sessionId": target, "_meta": {"taskId": tid}}
            if entry["type"] == "output_delta":
                params["update"] = {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": entry["text"]},
                }
                entry["acp"] = {"jsonrpc": "2.0", "method": "session/update", "params": params}
            elif entry["type"] == "approval_needed":
                params["toolCall"] = {
                    "toolCallId": entry.get("approval_id", tid),
                    "title": "Mosaic permission",
                }
                params["options"] = [
                    {"optionId": kind, "name": kind, "kind": kind}
                    for kind in ("allow_once", "reject_once")
                ]
                entry["acp"] = {
                    "jsonrpc": "2.0",
                    "method": "session/request_permission",
                    "id": entry.get("approval_id", tid),
                    "params": params,
                }
        self.seq += 1
        uid = f"{self.prefix}-{self.seq}"
        self.recent.append((uid, entry))
        for queue, matches in self.listeners.items():
            if matches(entry):
                if queue.full():
                    queue.get_nowait()
                queue.put_nowait((uid, entry))

    async def stream(self, node=None, task_id=None, types=None, last_id=None):
        kinds = set(types.split(",")) if types else set()

        def matches(item):
            return (
                (not kinds or item["type"] in kinds)
                and (not node or item["node"] == node)
                and (not task_id or item.get("task_id") == task_id)
            )

        queue = asyncio.Queue(256)
        if last_id:
            found = False
            for uid, item in self.recent:
                if found and matches(item):
                    queue.put_nowait((uid, item))
                found |= uid == last_id
        self.listeners[queue] = matches
        try:
            yield ": connected\n\n"
            while True:
                try:
                    uid, item = await asyncio.wait_for(queue.get(), 10)
                except TimeoutError:
                    yield ": ping\n\n"
                    continue
                yield f"id: {uid}\ndata: {json.dumps(item, ensure_ascii=False)}\n\n"
        finally:
            self.listeners.pop(queue, None)
