"""Reproduce the acceptance exercise using one or two Linux SSH hosts."""

import argparse
import base64
import json
import os
import shlex
import subprocess
import tempfile

from scripts.cluster import AGENTS, ROOT, Cluster, exercise, reserve

# stdin is a private SSH channel. Neither credentials nor user data enter argv.
# Closing the controller shuts down the remote daemon and drops the temporary tree.
REMOTE = """
import base64, json, os, pathlib, subprocess, sys, tempfile
settings = json.loads(input())
with tempfile.TemporaryDirectory(prefix="mosaic-test-") as data:
    root = pathlib.Path(data)
    (root/"mosaic").mkdir()
    for name,content in settings["modules"].items():
        if not name.endswith(".py") or pathlib.Path(name).parent not in (pathlib.Path("."),pathlib.Path("adapters")):
            raise ValueError("unexpected module path")
        (root/"mosaic"/name).parent.mkdir(exist_ok=True)
        (root/"mosaic"/name).write_text(content)
    for name, content in settings.get("fixtures", {}).items():
        if name not in ("agents.json", "policy.json", "build.py", "arithmetic.py"):
            raise ValueError("unexpected fixture")
        (root/name).write_text(content)
    if settings.get("evaluation"):
        (root/"eval").mkdir()
        for part,content in settings["evaluation"].items():
            if part not in ("__init__.py","isolation.py","tools.py"):
                raise ValueError("unknown evaluation module")
            (root/"eval"/part).write_text(content)
    (root/"requirements.txt").write_text(settings["requirements"])
    subprocess.run([sys.executable,"-m","venv","env"],cwd=root,check=True)
    python = str(root/"env"/"bin"/"python")
    offline=[]
    if settings.get("wheels"):
        for name,content in settings["wheels"].items():
            if pathlib.Path(name).name!=name or not name.endswith(".whl"):
                raise ValueError("invalid wheel")
            (root/name).write_bytes(base64.b64decode(content))
        offline=["--no-index","--find-links",".","--only-binary=:all:"]
    subprocess.run([python,"-m","pip","install",*offline,"--disable-pip-version-check","--no-cache-dir",
                    "--require-hashes","--quiet","-r","requirements.txt"],cwd=root,check=True)
    env = dict(os.environ,MOSAIC_TOKEN=settings["token"],MOSAIC_ADMIN_TOKEN=settings["admin"])
    if settings.get("demo"):
        env.update(MOSAIC_DEMO_TICKET=settings["demo"]["ticket"],MOSAIC_DEMO_URL=settings["demo"]["base"])
    if settings.get("open_code"):
        env["MOSAIC_HARNESS_ONLY"] = "1"
        env["MOSAIC_OPENCODE_BIN"] = str(pathlib.Path(settings["opencode_bin"]).expanduser())
        env["MOSAIC_CLAUDE_BIN"] = str(pathlib.Path(settings["claude_bin"]).expanduser())
    if settings.get("trial"):
        env["MOSAIC_TRIAL"]="1"
    if settings.get("light"):
        env["MOSAIC_LIGHT"]="1"
    proc = subprocess.Popen([python,"-m","mosaic","daemon",*settings["args"]],env=env,
                            cwd=root,stdin=subprocess.DEVNULL)
    try:
        sys.stdin.readline()
    finally:
        proc.terminate()
        proc.wait(timeout=12)
"""


class SSHCluster(Cluster):
    remote_timeout = 300

    def remote_files(self, key, args):
        return {}

    def __init__(self, data, hosts):
        super().__init__(data, heartbeat=3)
        self.hosts = hosts
        if "c" in hosts:
            self.env["MOSAIC_C_HOST"] = hosts["c"]
        if "d" in hosts:
            self.env["MOSAIC_D_HOST"] = hosts["d"]
        if not hosts:
            self.requirements = ""
            return
        self.requirements = subprocess.check_output(
            ["uv", "export", "--locked", "--no-dev", "--no-emit-project"],
            cwd=ROOT,
            text=True,
        )

    def start(self, key):
        if key not in self.hosts:
            return super().start(key)
        port, tunnel = self.ports[key], reserve()
        while tunnel in self.ports.values():
            tunnel = reserve()
        cmd = [
            "ssh",
            "-F",
            os.path.expanduser("~/.ssh/config"),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=15",
            "-o",
            "ExitOnForwardFailure=yes",
            "-o",
            "ServerAliveInterval=5",
            "-o",
            "IPQoS=none",
            "-R",
            f"127.0.0.1:{tunnel}:127.0.0.1:{self.ports['core']}",
            "-L",
            f"127.0.0.1:{port}:127.0.0.1:{port}",
            "--",
            self.hosts[key],
            f"timeout {int(self.remote_timeout)} python3 -c " + shlex.quote(REMOTE),
        ]
        if demo := getattr(self, "demo_remote", None):
            cmd[1:1] = ["-R", f"127.0.0.1:{demo['remote_port']}:127.0.0.1:{demo['port']}"]
        args = [
            "--node",
            key,
            "--port",
            str(port),
            "--core",
            f"http://127.0.0.1:{tunnel}",
            "--data",
            "state",
            "--approval-timeout",
            "6",
        ]
        for spec in getattr(self, "agents", AGENTS)[key]:
            args.extend(["--agent", spec])
        config = {
            "fixtures": self.remote_files(key, args),
            "args": args,
            "token": self.token,
            "admin": self.admin,
            "modules": {
                str(f.relative_to(ROOT / "mosaic")): f.read_text()
                for f in (ROOT / "mosaic").rglob("*.py")
            },
            "requirements": self.requirements,
        }
        if demo:
            config["demo"] = demo
        if getattr(self, "offline_remote", True):
            config["wheels"] = {
                p.name: base64.b64encode(p.read_bytes()).decode()
                for p in (ROOT / "offline" / "wheels").glob("*.whl")
                if "-cp313-" not in p.name
            }
        config["open_code"] = getattr(self, "open_code", False)
        config["opencode_bin"] = self.env.get("MOSAIC_REMOTE_OPENCODE_BIN", "opencode")
        config["claude_bin"] = self.env.get("MOSAIC_REMOTE_CLAUDE_BIN", "claude")
        config["trial"] = self.env.get("MOSAIC_TRIAL") == "1"
        config["light"] = (
            (key == "c" and self.env.get("MOSAIC_LIGHT_C") == "1")
            or (key == "d" and self.env.get("MOSAIC_LIGHT_D") == "1")
        )
        if getattr(self, "evaluation", False):
            config["evaluation"] = {
                name: (ROOT / "eval" / name).read_text()
                for name in ("__init__.py", "isolation.py", "tools.py")
            }
        p = self.procs[key] = subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=self.log, stderr=subprocess.STDOUT
        )
        p.stdin.write((json.dumps(config) + "\n").encode())
        p.stdin.flush()

    def ready(self, timeout=150):
        super().ready(timeout)

    def stop(self, key):
        if key not in self.hosts:
            return super().stop(key)
        proc = self.procs.pop(key)
        proc.stdin.close()
        try:
            code = proc.wait(timeout=25)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=10)
            raise
        if code != 0:
            raise RuntimeError(f"SSH {key} exited with {code}; verify remote shutdown")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executor", required=True, help="SSH alias for Node C")
    parser.add_argument("--edge", help="SSH alias for Node D (otherwise local)")
    opts = parser.parse_args()
    hosts = {"c": opts.executor}
    if opts.edge:
        hosts["d"] = opts.edge
    with tempfile.TemporaryDirectory(prefix="mosaic-ssh-") as d:
        exercise(SSHCluster(d, hosts))
