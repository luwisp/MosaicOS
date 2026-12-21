"""Start an isolated task console, optionally on an SSH node."""

import argparse
import os
import tempfile
import time
import uuid
from pathlib import Path

from scripts.cluster import wait
from scripts.ssh_cluster import SSHCluster


def demo(c, ws, crash=False, approve=True):
    path = "runs"
    spec = next(w for w in c.api("b", "workspaces") if w["id"] == ws)
    r = c.api(
        "b",
        path,
        {
            "request_id": uuid.uuid4().hex,
            "goal": spec["example"],
            "workspace_id": ws,
            "inputs": spec.get("sample"),
        },
        admin=True,
        status=202,
    )
    path += "/" + r["run_id"]

    def until(states):
        return wait(
            lambda: (
                x if (x := c.api("b", path))["state"] in states | {"failed", "timed_out"} else False
            ),
            100,
        )

    r = until({"waiting_approval"})
    assert r["approval"], r
    if crash:
        c.crash_core()
        c.start("core")
        c.ready()
        r = until({"paused"})
        c.api("b", path + "/resume", {"expected_version": r["version"]}, admin=True)
        r = until({"waiting_approval"})
    c.api(
        "b",
        path + "/decision",
        {"approval_id": r["approval"]["approval_id"], "approve": approve},
        admin=True,
    )
    r = until({"succeeded"})
    assert r["state"] == ("succeeded" if approve else "failed"), r
    print(ws, r["state"], r["used"], r["artifacts"], flush=True)
    return r


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--remote", help="SSH alias for execution node C")
    p.add_argument("--light", action="store_true", help="use reduced limits on remote node C")
    p.add_argument("--planner", choices=("dynamic", "rule"))
    p.add_argument(
        "--dispatch",
        choices=("adaptive", "fifo", "S0", "S1", "S2", "S3", "S4", "S5"),
        default="adaptive",
    )
    p.add_argument("--check", action="store_true")
    p.add_argument("--output", type=Path)
    p.add_argument(
        "--model",
        action="store_true",
        help="enable DeepSeek and rootless Podman solve(x) workspace",
    )
    p.add_argument("--dsh", action="store_true", help="use local dsh credential for --model")
    p.add_argument("--policy", choices=["fifo", "static", "static_aging", "mlfq"], default="mlfq")
    p.add_argument("--slots", type=int, choices=range(1, 17), default=4)
    opts = p.parse_args()
    if opts.dsh:
        opts.model = True
    with tempfile.TemporaryDirectory() as tmp:
        c = SSHCluster(tmp, {"c": opts.remote} if opts.remote else {})
        if opts.light:
            if not opts.remote:
                p.error("--light requires --remote")
            c.env["MOSAIC_LIGHT_C"] = "1"
        if opts.planner:
            if opts.planner == "dynamic" and not opts.model:
                p.error("dynamic requires --dsh or --model")
            c.env["MOSAIC_PLANNER"] = "G2" if opts.planner == "dynamic" else "G1"
        c.env["MOSAIC_DISPATCH"] = {"adaptive": "S5", "fifo": "S0"}.get(
            opts.dispatch, opts.dispatch
        )
        c.env["MOSAIC_ADMIT_SEND"] = "1" if opts.dispatch == "adaptive" else "0"
        c.remote_timeout = 3600
        c.core_args = ("--policy", opts.policy, "--max-inflight", str(opts.slots))
        if opts.dsh:
            secrets_file = Path.home() / ".dsh" / ".credentials.yaml"
            value = next(
                (
                    line.partition(":")[2].strip().strip(chr(34)).strip(chr(39))
                    for line in secrets_file.read_text().splitlines()
                    if line.strip().startswith("DEEPSEEK_API_KEY:")
                ),
                "",
            )
            if not value:
                p.error("Missing local dsh key")
            c.env["DEEPSEEK_API_KEY"] = value
        if opts.model:
            from eval.isolation import DEFAULT_IMAGE, image_id

            if not c.env.get("DEEPSEEK_API_KEY"):
                p.error("DEEPSEEK_API_KEY is required")
            c.env.update(
                MOSAIC_RUN_MODEL="deepseek-flash", MOSAIC_JUDGE_IMAGE=image_id(DEFAULT_IMAGE)
            )
            c.evaluation = True
        try:
            key = c.env.get("DEEPSEEK_API_KEY")
            c.start("core")
            for node in ["b", "c", "d"]:
                c.env.pop("DEEPSEEK_API_KEY", None)
                c.start(node)
            c.ready()
            if key:
                c.env["DEEPSEEK_API_KEY"] = key
            if opts.check:
                import json

                if opts.planner:
                    from scripts.lab import development

                    runs = development(c)
                    if opts.output:
                        opts.output.write_text(json.dumps(runs, ensure_ascii=False, indent=2))
                    return
                runs = [
                    demo(c, "shipping-demo"),
                    demo(c, "sum-demo", True),
                    demo(c, "shipping-demo", approve=False),
                    demo(c, "orders"),
                    *([demo(c, "python-repair")] if opts.model else []),
                ]
                if opts.output:
                    opts.output.write_text(json.dumps(runs, ensure_ascii=False, indent=2))
            else:
                print(c.url("b") + "?demo=legacy", "admin", c.admin, "viewer", c.token, flush=True)
                while True:
                    time.sleep(2)
        except KeyboardInterrupt:
            pass
        except Exception:
            print((Path(tmp) / "services.log").read_text()[-2000:])
            raise
        finally:
            c.close()


if __name__ == "__main__":
    main()
