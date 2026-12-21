"""One configured provider per process. Never guess a destination for another provider's key."""

import asyncio
import json
import os
import shutil
import tempfile
from contextlib import suppress
from pathlib import Path
import httpx
from .protocol import Problem


async def ask(system, text):
    if os.getenv("MOSAIC_COORDINATOR_NO_LLM") == "1":
        return None
    key = os.getenv("MOSAIC_COORDINATOR_API_KEY")
    if key:
        url = os.getenv("MOSAIC_COORDINATOR_BASE_URL")
        if not url:
            raise Problem("MODEL_CONFIG", "请为中心密钥指定对应的模型地址")
    else:
        key = os.getenv("DEEPSEEK_API_KEY")
        url = "https://api.deepseek.com/v1"
    if not key:
        return None
    if os.getenv("MOSAIC_HARNESS_ONLY") == "1":
        return await _ask_dsh(system, text, url, key)
    body = dict(
        model=os.getenv("MOSAIC_COORDINATOR_MODEL", "deepseek-flash"),
        max_tokens=2048,
        messages=[dict(role="system", content=system), dict(role="user", content=text)],
    )
    if "deepseek.com" in url:
        body["thinking"] = {"type": "disabled"}
    try:
        async with httpx.AsyncClient(timeout=70, trust_env=False) as client:
            r = await client.post(
                url.rstrip("/") + "/chat/completions",
                json=body,
                headers={"Authorization": "Bearer " + key},
            )
            if r.status_code >= 400:
                raise Problem(
                    "MODEL_UNAVAILABLE", f"中心模型返回 HTTP {r.status_code}，请检查服务和预算"
                )
            answer = r.json()["choices"][0]["message"]["content"]
            if isinstance(answer, str) and answer.strip():
                return answer.strip()
    except (httpx.HTTPError, TypeError, KeyError, IndexError, ValueError):
        pass
    raise Problem("MODEL_UNAVAILABLE", "中心模型没有返回有效回复，请稍后再试")


async def _ask_dsh(system, text, url, key):
    from .adapters.dsh import bailian_profile

    dsh = shutil.which("dsh")
    if not dsh:
        raise Problem("HARNESS_NOT_FOUND", "中心规划需要本机 DSH")
    model = os.environ["MOSAIC_COORDINATOR_MODEL"]
    with tempfile.TemporaryDirectory(prefix="mosaic-planner-") as tmp:
        root = Path(tmp)
        patch = root / "planner.json"
        patch.write_text(json.dumps(bailian_profile(model, url)))
        env = {
            "PATH": os.environ["PATH"],
            "HOME": tmp,
            "DSH_HOME": str(root / "dsh"),
            "DSH_PERMISSION_MODE": "read-only",
            "MOSAIC_HARNESS_KEY": key,
            "LANG": "C.UTF-8",
        }
        proc = await asyncio.create_subprocess_exec(
            dsh,
            "headless",
            "--patch",
            str(patch),
            "--json",
            "-",
            cwd=tmp,
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            prompt = f"{system}\n\n以下是本次输入：\n{text}"
            raw, _ = await asyncio.wait_for(proc.communicate(prompt.encode()), timeout=80)
            if proc.returncode == 0:
                for line in reversed(raw.splitlines()):
                    event = json.loads(line)
                    if event.get("type") == "final" and event.get("text", "").strip():
                        return event["text"].strip()
        except (TimeoutError, ValueError):
            pass
        finally:
            if proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                await proc.wait()
    raise Problem("MODEL_UNAVAILABLE", "中心 DSH 未返回有效回复")
