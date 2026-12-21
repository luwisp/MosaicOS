"""Disposable GUI demo and real cross-machine MCP acceptance scenario.

Run 'python -m scripts.m4_demo --help'. Credentials stay on Node B.
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from scripts.cluster import ROOT, wait
from scripts.ssh_cluster import SSHCluster

PROMPT = """通过 mosaic 工具修复加法函数。依次执行，禁止使用其它工具。
1. discover 找到节点 c 的 shell，create_session 以该 URI 为 target。
2. 用 send_async 发 payload={"argv":["python3","build.py","test"]}，用 poll_task 查到终态，读取 result.text 和 returncode。
3. state_put 写入 ns=build、key=phase、value="failed"、expected_version=0。
4. 根据实测错误选择正确的运算符 OP，用 send_sync 发 {"argv":["python3","build.py","patch","OP"]}，把 OP 替换成一个正确符号。
5. 再次 send_async 运行同一测试，poll_task 到终态。如果通过，state_put 同一键为 "passed"，expected_version=1。
请直接执行完整流程，最后用中文简要报告两次返回码、修改和新版本号。"""


class Demo(SSHCluster):
    remote_timeout = 1800

    def __init__(self, data, hosts, *, real=False, dsh=False):
        super().__init__(data, hosts)
        self.interval = 1.0 if not hosts else 2.0
        self.real = real
        self.dsh = dsh
        self.core_args = ("--release-on-approval",)

    def files(self, key):
        policy = json.loads((ROOT / "examples/policy.json").read_text())
        files = {}
        if key == "b":
            agents = [{"name": "alice"}, {"name": "bob"}]
            if self.real:
                agents.append(
                    {
                        "name": "coder",
                        "kind": "codex",
                        "tags": ["code"],
                        "env_allowlist": ["CODEX_HOME", "CODEX_API_KEY"],
                    }
                )
            agents.append(
                {
                    "name": "review",
                    "kind": "dsh",
                    "tags": ["review"],
                    "env_allowlist": ["DEEPSEEK_API_KEY"] if self.dsh else ["MOSAIC_DSH_MODE"],
                }
            )
        elif key == "c":
            # Fixed, self-contained coursework commands. No general python allow rule.
            policy["audit"].extend(
                [["python3", "build.py", "test"], ["python3", "build.py", "patch", "+"]]
            )
            files.update({p.name: p.read_text() for p in (ROOT / "examples/build").glob("*.py")})
            agents = [
                {"name": "test", "tags": ["gpu"]},
                {"name": "shell", "kind": "cli", "tags": ["build"], "workdir": "."},
            ]
        else:
            agents = [{"name": "edge", "tags": ["edge"]}, {"name": "peer"}]
        return dict(files, **{"agents.json": json.dumps(agents), "policy.json": json.dumps(policy)})

    @staticmethod
    def options():
        return [
            "--agents-file",
            "agents.json",
            "--policy-file",
            "policy.json",
            "--approval-timeout",
            "90",
        ]

    def remote_files(self, key, args):
        del args[args.index("--approval-timeout") :]
        args.extend(["--heartbeat", str(self.interval), *self.options()])
        return self.files(key)

    def start(self, key):
        if key == "core" or key in self.hosts:
            return super().start(key)
        cwd = self.data / key
        cwd.mkdir(exist_ok=True)
        for name, content in self.files(key).items():
            (cwd / name).write_text(content)
        env = dict(self.env, PYTHONPATH=str(ROOT), MOSAIC_DSH_MODE="pty")
        if key == "b":
            env.setdefault("CODEX_HOME", str(Path.home() / ".codex"))
        else:
            for k in ("CODEX_HOME", "CODEX_API_KEY", "OPENAI_API_KEY", "DEEPSEEK_API_KEY"):
                env.pop(k, None)
        self.procs[key] = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "mosaic",
                "daemon",
                "--node",
                key,
                "--port",
                str(self.ports[key]),
                "--data",
                "state",
                "--core",
                self.url("core"),
                "--heartbeat",
                str(self.interval),
                *self.options(),
            ],
            env=env,
            cwd=cwd,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )

    def launch(self):
        for name in ("core", "b", "c", "d"):
            self.start(name)
        self.online()

    def online(self):
        def ready():
            for key, proc in self.procs.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"{key} exited {proc.returncode}")
            return len(self.api("b", "discover")) == 7 + int(self.real)

        wait(ready, 150)

    def prompt(self, name, prompt, timeout=210):
        uri = next(a["uri"] for a in self.api("b", "discover") if a["name"] == name)
        response = self.api(
            "b",
            "acp",
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "session/prompt",
                "params": {
                    "sessionId": uri,
                    "prompt": [{"type": "text", "text": prompt}],
                    "_meta": {"timeout_ms": timeout * 1000},
                },
            },
        )
        tid = response["result"]["taskId"]

        def done():
            row = self.api("b", "tasks/" + tid)
            return row if row["state"] in ("completed", "canceled", "failed") else None

        return wait(done, timeout + 5)

    def verify(self, tid):
        parent = self.api("b", "tasks/" + tid)
        children = [
            r for r in reversed(self.api("core", "tasks")) if r.get("origin_task_id") == tid
        ]
        phase = self.api("c", "state/build/phase")
        versions = [
            e["version"]
            for e in reversed(self.api("core", "audit", admin=True))
            if e["type"] == "state_updated" and e["ns"] == "build" and e["key"] == "phase"
        ]
        assert parent["state"] == "completed" and parent["last_step"] >= 8, parent.get("error")
        assert [r["result"]["returncode"] for r in children] == [1, 0, 0]
        assert [r["blocking"] for r in children] == [False, True, False]
        assert all(r["target"].startswith("mosaic://c/shell#") for r in children)
        assert versions == [1, 2] and phase["value"] == "passed" and phase["updated_by"] == "coder"
        return {
            "nodes": {n: ("ssh" if n in self.hosts else "local") for n in "bcd"},
            "task": tid,
            "checkpoints": parent["last_step"],
            "usage": parent["result"].get("usage"),
            "children": [
                {
                    k: r[k]
                    for k in ("task_id", "target", "blocking", "started_at", "ended_at", "result")
                }
                for r in children
            ],
            "versions": versions,
            "phase": phase,
        }

    def local_outage(self):
        self.crash_core()
        wait(lambda: self.api("b", "status")["state"] == "DEGRADED_LOCAL", 20)
        sid = self.session("mosaic://local/bob")
        local = self.send(sid, {"text": "offline exchange"})
        state = self.api(
            "b", "state/local:demo/status", {"actor": "alice", "value": "available"}, method="PUT"
        )
        offline = self.api("b", "state/build/phase", status=503)
        assert local["state"] == "completed" and offline["code"] == "OFFLINE"
        return {
            "mode": self.api("b", "status")["state"],
            "local_task": local["task_id"],
            "result": local["result"]["text"],
            "local_state": state["value"],
            "global": offline["code"],
            "outbox": self.api("b", "status")["outbox"],
        }

    def reconnect(self):
        self.start("core")
        self.online()
        wait(lambda: self.api("b", "status")["outbox"] == 0, 20)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssh", help="SSH alias for C, otherwise local")
    parser.add_argument("--edge", help="SSH alias for D, otherwise local")
    parser.add_argument("--codex", action="store_true", help="Enable real Codex on B")
    parser.add_argument("--dsh", action="store_true", help="Enable real dsh on B (otherwise PTY)")
    parser.add_argument(
        "--check", action="store_true", help="Run the real Codex scenario automatically"
    )
    parser.add_argument("--output", type=Path, help="Acceptance record for --check")
    args = parser.parse_args()
    hosts = {k: v for k, v in (("c", args.ssh), ("d", args.edge)) if v}
    with tempfile.TemporaryDirectory(prefix="mosaic-demo-") as d:
        c = Demo(d, hosts, real=args.codex or args.check, dsh=args.dsh)
        try:
            c.launch()
            if args.check:
                row = c.prompt("coder", PROMPT)
                print(row["state"], row.get("error"), "last_step", row.get("last_step"), flush=True)
                doc = c.verify(row["task_id"])
                if args.dsh:
                    review = c.prompt(
                        "review",
                        "用 mosaic 的 state_get 读取 ns=build 的 key=phase，原样回答值和版本。只调用此工具一次。",
                    )
                    assert (
                        review["state"] == "completed"
                        and review.get("last_step") == 1
                        and "passed" in review["result"]["text"]
                    )
                    doc["review"] = {
                        "task": review["task_id"],
                        "result": review["result"]["text"],
                        "usage": review["result"].get("usage"),
                    }
                print(json.dumps(doc, ensure_ascii=False, indent=2))
                if args.output:
                    args.output.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
                return
            print("Node B", c.url("b"), "\nMOSAIC_TOKEN", c.token, "\nMOSAIC_ADMIN_TOKEN", c.admin)
            if args.codex:
                print(PROMPT)
            while True:
                command = input("off / on / quit > ").strip()
                if command == "off" and "core" in c.procs:
                    print(c.local_outage())
                elif command == "on" and "core" not in c.procs:
                    c.reconnect()
                    print("CONNECTED, outbox=0")
                elif command == "quit":
                    break
        except (EOFError, KeyboardInterrupt):
            pass
        finally:
            c.close()


if __name__ == "__main__":
    main()
