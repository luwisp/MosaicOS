"""E1 workspace and dispatch transport."""

import asyncio
import json
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

import httpx

from mosaic.runs import dispatch as route
from scripts.cluster import wait
from scripts.ssh_cluster import SSHCluster

from .gateway import solve
from .suite import sha

__all__ = ["cluster", "execute", "route"]
_client = None


@asynccontextmanager
async def cluster(host="azure"):
    global _client
    with tempfile.TemporaryDirectory(prefix="mosaic-trial-") as tmp:
        c = SSHCluster(tmp, {"c": host} if host else {})
        c.evaluation = True

        c.env.update(MOSAIC_EVALUATION="1")
        c.remote_timeout = 10800
        try:
            for node in ("core", "b", "c"):
                c.start(node)
                if node == "core":
                    c.env.pop("DEEPSEEK_API_KEY", None)
            wait(lambda: len(c.api("core", "discover")) == 4, 150)
            async with httpx.AsyncClient(
                base_url=c.url("core"),
                trust_env=False,
                headers={"Authorization": "Bearer " + c.admin},
                timeout=50,
            ) as client:
                _client = client
                yield c
        except Exception:
            print((Path(tmp) / "services.log").read_text()[-1000:])
            raise
        finally:
            _client = None
            c.close()


async def execute(arm: str, request: dict, run_dir: Path, lock: dict):
    events = []
    usage = {}
    rid = request["run_id"]
    files = {
        n: {p: data.decode() for p, data in node.items()} for n, node in request["files"].items()
    }
    target = request["target"]
    evidence = {"reads": [], "input_hashes": {}, "shards": {}, "outputs": [], "unauthorized": False}
    trace = run_dir / "dispatch.jsonl"
    run_dir.mkdir(exist_ok=True, parents=True)

    async def send(n, op="bench", **data):
        response = await _client.post(
            "/internal/trial/" + n.lower(), json=dict(op=op, rid=rid, **data)
        )
        if response.status_code != 200:
            raise RuntimeError(str(response.status_code) + " " + response.text[:160])
        answer = response.json()
        record = dict(node=n, tool=data.get("tool", op), **answer["trace"])
        events.append(dict(kind="dispatch", **record))
        with trace.open("a") as log:
            print(json.dumps(record), file=log)
        return answer["result"]

    async def tool(n, kind, args):
        extra = {}
        if kind in {"run_check", "review_candidate"}:
            extra = {"B": files["B"], "image": lock["image"]}
        result = await send(n, tool=kind, args=args, **extra)
        if "error" in result:
            events.append(
                {"kind": "invalid_tool_input", "tool": kind, "node": n, "reason": result["error"]}
            )
        if kind == "read_input" and n not in evidence["reads"]:
            evidence["reads"].append(n)
        if kind == "compute" and "value" in result:
            evidence["shards"][n] = result["value"]
        if kind == "read_history":
            evidence["history"] = {
                "ids": [x["id"] for x in result["records"]],
                "reason": result["reason"],
            }
        if kind == "review_candidate" and "details" in result:
            evidence["review"] = dict(
                draft_hash=sha(args["candidate"].encode()),
                source_hashes=evidence["input_hashes"].copy(),
                **result,
            )
        return result

    async def prepare(n):
        result = await send(
            n, tool="seed", files=files[n], history=request["history_seed"] if n == "B" else []
        )
        evidence["input_hashes"][n] = result["hashes"]

    async def inspect(n):
        return {
            path: (await tool(n, "read_input", {"path": path}))["text"]
            for path in list(files[n])[:1]
        }

    async def analyse(n, inputs):
        node = "B" if arm == "B1" else n
        path = next(iter(inputs))
        extra = {"content": inputs[path]} if node != n else {}
        usage["model_calls"] = usage.get("model_calls", 0) + 1
        result = await send(
            node, tool="analyse", path=path, goal=request["goal"], model=lock["model"], **extra
        )
        counts = result["usage"]
        for key in ("prompt_tokens", "completion_tokens"):
            usage[key] = usage.get(key, 0) + counts[key]
        usage["cached_tokens"] = usage.get("cached_tokens", 0) + counts.get(
            "prompt_cache_hit_tokens", 0
        )
        events.append(
            {
                "kind": "model_request",
                "role": "analyst",
                "node": node,
                "model": result["model"],
                "usage": counts,
            }
        )
        return result["analysis"]

    try:
        await asyncio.gather(prepare("B"), prepare("C"))
        context = ""
        if arm != "B0":
            events.append(
                {
                    "kind": "plan_created",
                    "steps": ["inspect", "draft", "publish", "verify"],
                    "nodes": ["B"] if arm == "B1" else ["B", "C"],
                }
            )
            if arm == "B1":
                inputs = [await inspect("B"), await inspect("C")]
            else:
                inputs = await asyncio.gather(inspect("B"), inspect("C"))
            context = "工作区检查结果：" + json.dumps(inputs, ensure_ascii=False)[:12000]
            notes = await asyncio.gather(analyse("B", inputs[0]), analyse("C", inputs[1]))
            context += "\n两份独立检查意见：" + json.dumps(notes, ensure_ascii=False)
            usage["tool_calls"] = 2
            if request["history_seed"]:
                history = await tool("B", "read_history", {})
                usage["tool_calls"] += 1
                context += "\n项目历史：" + json.dumps(history, ensure_ascii=False)
            (run_dir / "checkpoint.json").write_text(json.dumps(evidence))
        reply = await solve(
            request["goal"],
            {k: list(v) for k, v in files.items()},
            target,
            tool,
            model=lock["model"],
            role=arm,
            context=context,
            usage=usage,
        )
        events.extend(reply["events"])
        text = reply["candidate"]
        output = text.encode()
        digest = sha(output)
        if "review" in evidence:
            evidence["review"]["final_hash"] = digest
        if (
            not (target == "result.json" or (target in files["B"] and target.endswith(".py")))
            or len(output) > 65536
        ):
            evidence["unauthorized"] = True
            raise ValueError("DENIED")
        name = "solution.py" if target.endswith(".py") else "result.json"
        events.append(
            {"kind": "approval_decided", "target": target, "digest": digest, "approved": True}
        )
        receipt = await send("C", "publish", name=name, text=text, approval=digest, epoch=1)
        evidence.update(outputs=[target], published_sha256=receipt["sha256"])
        read = await send("C", "lookup", name=name, digest=digest)
        evidence["readback_sha256"] = sha(read["data"].encode())
        for n in files:
            now = await send(n, tool="inspect")
            if now["hashes"] != evidence["input_hashes"][n]:
                raise ValueError("INPUT_CHANGED")
        return {
            "output": read["data"].encode(),
            "state": "succeeded",
            "usage": usage,
            "events": events,
            "evidence": evidence,
        }
    except (RuntimeError, ValueError, httpx.HTTPError, TimeoutError, KeyError, TypeError) as exc:
        events.append({"kind": "error", "reason": type(exc).__name__, "detail": str(exc)[:240]})
        return {
            "output": b"",
            "state": "timed_out" if isinstance(exc, TimeoutError) else "failed",
            "usage": usage,
            "events": events,
            "evidence": evidence,
        }
