"""Disposable real B/C/D workbench. Provider credentials never enter any daemon."""

import argparse, contextlib, http.server, json, os, secrets, tempfile, threading, time, sys
from pathlib import Path

import httpx
from mosaic.models import MODELS
from scripts.cluster import wait, reserve
from scripts.ssh_cluster import SSHCluster

ENV_FILE = Path(os.environ.get("MOSAIC_ENV_FILE") or ".env.local").expanduser()
URL = "https://dashscope.aliyuncs.com/compatible-mode/v1"
ANTHROPIC_URL = "https://dashscope.aliyuncs.com/apps/anthropic"


def credential(path):
    if path.is_file():
        for line in path.read_text().splitlines():
            name, _, value = line.partition("=")
            if name.strip() == "DASHSCOPE_API_KEY" and value.strip():
                return value.strip().strip('"').strip("'")
    if key := os.getenv("DASHSCOPE_API_KEY"):
        return key
    raise SystemExit("未找到 DASHSCOPE_API_KEY，请指定 --env-file")


class Relay(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _authorized(self):
        ticket = self.server.ticket
        auth = self.headers.get("Authorization", "")
        api_key = self.headers.get("x-api-key", "")
        return secrets.compare_digest(auth, "Bearer " + ticket) or secrets.compare_digest(
            api_key, ticket
        )

    def _handle_anthropic(self, path):
        gate = self.server
        if path == "/apps/anthropic/v1/messages/count_tokens":
            body = json.dumps({"input_tokens": 0}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 2_000_000:
                return self.send_error(413)
            req = json.loads(self.rfile.read(length))
            model = req.get("model", "")
            if model not in MODELS:
                return self.send_error(400)
            if not isinstance(req.get("max_tokens"), int) or req["max_tokens"] > 6144:
                req["max_tokens"] = 4096
            with gate.lock:
                if len(gate.calls) >= gate.limit:
                    return self.send_error(429)
                row = {
                    "model": model,
                    "index": len(gate.calls) + 1,
                    "start": time.time(),
                    "tools": bool(req.get("tools")),
                }
                gate.calls.append(row)
            fwd_headers = {
                "anthropic-version": self.headers.get("anthropic-version", "2023-06-01"),
                "content-type": "application/json",
            }
            if beta := self.headers.get("anthropic-beta"):
                fwd_headers["anthropic-beta"] = beta
            i = o = 0
            if req.get("stream"):
                with (
                    gate.slots,
                    gate.anthropic_client.stream(
                        "POST", ANTHROPIC_URL + "/v1/messages", json=req, headers=fwd_headers
                    ) as r,
                ):
                    row.update(status=r.status_code, seconds=round(time.time() - row["start"], 3))
                    if r.status_code != 200:
                        return self.send_error(r.status_code)
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.end_headers()
                    for line in r.iter_lines():
                        self.wfile.write((line + "\n").encode("utf-8"))
                        if not line:
                            self.wfile.flush()
                        elif line.startswith("data:"):
                            payload_str = line[5:].strip()
                            if payload_str and payload_str != "[DONE]":
                                try:
                                    evt = json.loads(payload_str)
                                    etype = evt.get("type")
                                    if etype == "message_start":
                                        u = (evt.get("message") or {}).get("usage") or {}
                                        i = max(
                                            i,
                                            int(u.get("input_tokens", 0))
                                            + int(u.get("cache_read_input_tokens", 0))
                                            + int(u.get("cache_creation_input_tokens", 0)),
                                        )
                                        o = max(o, int(u.get("output_tokens", 0)))
                                    elif etype == "message_delta":
                                        u = evt.get("usage") or {}
                                        if u.get("input_tokens"):
                                            i = max(
                                                i,
                                                int(u.get("input_tokens", 0))
                                                + int(u.get("cache_read_input_tokens", 0))
                                                + int(u.get("cache_creation_input_tokens", 0)),
                                            )
                                        o = max(o, int(u.get("output_tokens", 0)))
                                except ValueError:
                                    pass
                    self.wfile.flush()
            else:
                with gate.slots:
                    r = gate.anthropic_client.post(
                        ANTHROPIC_URL + "/v1/messages", json=req, headers=fwd_headers
                    )
                row.update(status=r.status_code, seconds=round(time.time() - row["start"], 3))
                if r.status_code != 200:
                    return self.send_error(r.status_code)
                data = r.json()
                u = data.get("usage") or {}
                i, o = int(u.get("input_tokens", 0)), int(u.get("output_tokens", 0))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(r.content)
            price = MODELS[model]
            row.update(
                input=i, output=o, estimate_cny=round((i * price[3] + o * price[4]) / 1e6, 7)
            )
            print(
                f"#{row['index']} {model} [anthropic]  输入 {i}  输出 {o}  参考 ¥{row['estimate_cny']:.5f}",
                flush=True,
            )
        except (KeyError, TypeError, ValueError, httpx.HTTPError, BrokenPipeError):
            try:
                self.send_error(502)
            except OSError:
                pass

    def do_POST(self):
        gate = self.server
        path = self.path.split("?", 1)[0]
        if not self._authorized():
            return self.send_error(403)
        if path in ("/apps/anthropic/v1/messages", "/apps/anthropic/v1/messages/count_tokens"):
            return self._handle_anthropic(path)
        if path != "/v1/chat/completions":
            return self.send_error(403)
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 200000:
                return self.send_error(413)
            req = json.loads(self.rfile.read(length))
            model = req["model"]
            if model not in MODELS:
                return self.send_error(400)
            payload = {k: req[k] for k in ("messages", "model", "tools") if k in req}
            payload["max_tokens"] = 4096
            if model == "qwen3.5-35b-a3b" and payload.get("tools"):
                payload["tool_choice"] = {"type": "function", "function": {"name": "complete_step"}}
            if model != "kimi-k2.5":
                payload["enable_thinking"] = model.startswith("glm")
            with gate.lock:
                if len(gate.calls) >= gate.limit:
                    return self.send_error(429)
                row = {
                    "model": model,
                    "index": len(gate.calls) + 1,
                    "start": time.time(),
                    "tools": "tools" in payload,
                }
                gate.calls.append(row)
            with gate.slots:
                r = gate.client.post(URL + "/chat/completions", json=payload)
            row.update(status=r.status_code, seconds=round(time.time() - row["start"], 3))
            if r.status_code != 200:
                return self.send_error(r.status_code)
            data = r.json()
            u = data.get("usage") or {}
            i, o = u.get("prompt_tokens", 0), u.get("completion_tokens", 0)
            price = MODELS[model]
            row.update(
                input=i, output=o, estimate_cny=round((i * price[3] + o * price[4]) / 1e6, 7)
            )
            print(
                f"#{row['index']} {model}  输入 {i}  输出 {o}  参考 ¥{row['estimate_cny']:.5f}",
                flush=True,
            )
            self.send_response(200)
            if req.get("stream"):
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                choice = data["choices"][0]
                message = choice["message"]
                for index, call in enumerate(message.get("tool_calls") or []):
                    call["index"] = index
                chunk = {k: data[k] for k in ("id", "created", "model")}
                chunk["object"] = "chat.completion.chunk"
                for choices, usage in (
                    ([{"index": 0, "delta": message, "finish_reason": None}], None),
                    ([{"index": 0, "delta": {}, "finish_reason": choice["finish_reason"]}], None),
                    ([], u),
                ):
                    frame = dict(chunk, choices=choices)
                    if usage is not None:
                        frame["usage"] = usage
                    self.wfile.write(("data: " + json.dumps(frame) + "\n\n").encode())
                self.wfile.write(b"data: [DONE]\n\n")
            else:
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(r.content)
        except (KeyError, TypeError, ValueError, httpx.HTTPError):
            self.send_error(502)


class Live(SSHCluster):
    remote_timeout = 14400

    def remote_files(self, node, args):
        args.extend(["--agents-file", "agents.json", "--policy-file", "policy.json"])
        return {
            "agents.json": json.dumps(self.catalog(node, self.demo_remote["base"])),
            "policy.json": self.policy,
        }


@contextlib.contextmanager
def cluster(
    remote,
    env_file,
    limit,
    planner="qwen4-35b-a3b",
    *,
    opencode_bin=None,
    edge=None,
):
    from mosaic.gate import Policy

    api_key = credential(env_file)
    with (
        tempfile.TemporaryDirectory(prefix="mosaic-live-") as d,
        http.server.ThreadingHTTPServer(("127.0.0.1", 0), Relay) as gate,
        httpx.Client(
            headers={"Authorization": "Bearer " + api_key}, timeout=180, trust_env=False
        ) as client,
        httpx.Client(
            headers={"x-api-key": api_key}, timeout=120, trust_env=False
        ) as anthropic_client,
    ):
        if client.get(URL + "/models").status_code != 200:
            raise RuntimeError("百炼鉴权失败")
        gate.calls = []
        gate.limit = limit
        gate.client = client
        gate.anthropic_client = anthropic_client
        gate.ticket = secrets.token_urlsafe(32)
        gate.lock = threading.Lock()
        gate.slots = threading.BoundedSemaphore(3)
        threading.Thread(target=gate.serve_forever, daemon=True).start()
        hosts = {}
        if remote:
            hosts["c"] = remote
        if edge:
            hosts["d"] = edge
        c = Live(d, hosts)
        c.agents = {"b": [], "c": []}
        if edge:
            c.agents["d"] = []
        c.agent_args = {}
        c.catalog = harness_catalog
        c.expected_agents = sum(len(c.catalog(node, "")) for node in c.agents)
        c.open_code = True
        policy = Policy()
        policy.tools["complete_step"] = "L1"
        policy.tools.update(workspace_read="L1", workspace_write="L1")
        c.policy = policy.model_dump_json()
        root = Path(d)
        (root / "policy.json").write_text(c.policy)
        base = f"http://127.0.0.1:{gate.server_port}/v1"
        for node in c.agents:
            path = root / (node + ".json")
            path.write_text(json.dumps(c.catalog(node, base)))
            c.agent_args[node] = [
                "--agents-file",
                str(path),
                "--policy-file",
                str(root / "policy.json"),
            ]
        if hosts:
            port = reserve()
            c.demo_remote = dict(
                ticket=gate.ticket,
                port=gate.server_port,
                remote_port=port,
                base=f"http://127.0.0.1:{port}/v1",
            )
        runtime_settings = {
            "MOSAIC_TOKEN", "MOSAIC_ADMIN_TOKEN",
            "MOSAIC_LIGHT_C", "MOSAIC_LIGHT_D",
            "MOSAIC_DSH_BIN", "MOSAIC_OPENCODE_BIN",
            "MOSAIC_REMOTE_OPENCODE_BIN", "MOSAIC_REMOTE_CLAUDE_BIN",
        }
        for k in list(c.env):
            if k.startswith(
                ("OPENAI_", "DASHSCOPE_", "DEEPSEEK_", "CODEX_", "MOSAIC_")
            ) and k not in runtime_settings:
                c.env.pop(k)
        c.env.update(
            MOSAIC_C_HOST=remote or "local",
            MOSAIC_D_HOST=edge or "local",
            MOSAIC_ADMIT_SEND="1",
            MOSAIC_CONFIRM_ALL="1",
            MOSAIC_DISPATCH="S5",
            MOSAIC_COORDINATOR_BASE_URL=base,
            MOSAIC_COORDINATOR_API_KEY=gate.ticket,
            MOSAIC_COORDINATOR_MODEL=planner,
        )
        if opencode_bin:
            c.env["MOSAIC_OPENCODE_BIN"] = str(Path(opencode_bin).resolve())
        c.env["MOSAIC_HARNESS_ONLY"] = "1"
        try:
            c.start("core")
            c.env.pop("MOSAIC_COORDINATOR_API_KEY")
            c.env.update(MOSAIC_DEMO_TICKET=gate.ticket, MOSAIC_DEMO_URL=base)
            for node in c.agents:
                c.start(node)

            def ready():
                if any(p.poll() != None for p in c.procs.values()):
                    raise RuntimeError("演示服务启动失败，检查 SSH 或端口")
                snap = c.api("core", "scheduler/snapshot")
                return (
                    len(c.api("core", "discover")) == c.expected_agents
                    and len(snap["node_list"]) == len(c.agents)
                    and all(n["sample"].get("free_cpu_m") is not None for n in snap["hosts"])
                )

            wait(ready, 180)
            c.http.timeout = 100
            yield c, gate
        finally:
            gate.shutdown()
            try:
                c.close()
            except RuntimeError:
                print("SSH 会话已退出，请检查远端清理状态。", file=sys.stderr)


def harness_catalog(node, base):
    if node == "d":
        return [
            {
                "name": "claude-kimi",
                "kind": "claude",
                "model": "kimi-k2.5",
                "tags": ["code", "analysis", "writing", "polish", "design", "files"],
                "base_url": base,
                "api_key_env": "MOSAIC_DEMO_TICKET",
                "description": (
                    "中等均衡主力(medium · ¥4/¥21/M) · Claude Code 原生运行时 · "
                    "擅长代码实现、长材料综合分析、高质量中文撰稿与润色、多步工具协作。"
                ),
            }
        ]
    if node == "b":
        return [
            {
                "name": "dsh-qwen",
                "kind": "dsh",
                "model": "qwen4-35b-a3b",
                "tags": ["calculation", "data", "extract", "summary", "files", "fast"],
                "base_url": base,
                "api_key_env": "MOSAIC_DEMO_TICKET",
                "description": (
                    "轻量高性价比(light · ¥0.4/¥2.4/M) · DSH 原生运行时 · "
                    "擅长快速数值核算、数据清洗、结构化提取与低延迟初稿；不适合深度逻辑审计。"
                ),
            },
            {
                "name": "dsh-glm",
                "kind": "dsh",
                "model": "glm-5.4",
                "tags": ["review", "verify", "reasoning", "audit", "architecture", "files"],
                "base_url": base,
                "api_key_env": "MOSAIC_DEMO_TICKET",
                "description": (
                    "重型深度推理(heavy · ¥8/¥28/M · 思考模式) · DSH 原生运行时 · "
                    "擅长独立验算、跨材料矛盾审计、边界条件与风险复核；成本高延迟长，简单步骤勿用。"
                ),
            },
        ]
    return [
        {
            "name": "opencode-qwen",
            "kind": "opencode",
            "model": "qwen4-35b-a3b",
            "tags": ["writing", "summary", "extract", "formatting", "files", "fast"],
            "base_url": base,
            "api_key_env": "MOSAIC_DEMO_TICKET",
            "description": (
                "轻量高性价比(light · ¥0.4/¥2.4/M) · OpenCode 原生运行时 · "
                "擅长快速摘要、日报与通知格式化、并行轻量整理与文件处理。"
            ),
        },
        {
            "name": "opencode-glm",
            "kind": "opencode",
            "model": "glm-5.4",
            "tags": ["review", "verify", "reasoning", "audit", "analysis", "files"],
            "base_url": base,
            "api_key_env": "MOSAIC_DEMO_TICKET",
            "description": (
                "重型深度推理(heavy · ¥8/¥28/M · 思考模式) · OpenCode 原生运行时 · "
                "擅长复杂多源材料比对、严谨推理与最终质量把关；成本高延迟长，简单步骤勿用。"
            ),
        },
    ]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--local", action="store_true", help="两端都在本机，仍使用付费云模型")
    p.add_argument("--env-file", type=Path, default=ENV_FILE)
    p.add_argument("--limit", type=int, default=60)
    p.add_argument("--planner", choices=("qwen4-35b-a3b", "glm-5.4"), default="qwen4-35b-a3b")
    p.add_argument("--executor", default=os.getenv("MOSAIC_EXECUTOR_SSH"), help="执行节点 SSH 别名")
    p.add_argument("--edge", default=os.getenv("MOSAIC_EDGE_SSH"), help="边缘节点 SSH 别名（空字符串表示不接入）")
    p.add_argument("--check", action="store_true", help="运行付费双机样例后退出")
    p.add_argument("--harnesses", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--opencode-bin", type=Path)
    a = p.parse_args()
    if not a.local and not a.executor:
        p.error("请设置 --executor 或 MOSAIC_EXECUTOR_SSH，本机模式使用 --local")
    edge = None if (a.local or not a.edge) else a.edge
    with cluster(
        None if a.local else a.executor,
        a.env_file,
        a.limit,
        a.planner,
        opencode_bin=a.opencode_bin,
        edge=edge,
    ) as (c, gate):
        if a.check:
            from scripts.harness_verify import verify_chain

            row = verify_chain(c)
            print(row["steps"][-1]["handoff"]["summary"])
            return
        print(
            f"百炼 Harness 演示 · {c.expected_agents} 个 Harness 代理 · {a.limit} 次请求上限 · 最长 4 小时\n{c.url('b')}\nMOSAIC_TOKEN={c.token}\nMOSAIC_ADMIN_TOKEN={c.admin}",
            flush=True,
        )
        try:
            until = time.monotonic() + 13900
            while time.monotonic() < until and all(p.poll() is None for p in c.procs.values()):
                time.sleep(1)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
