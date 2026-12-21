"""Own an isolated acceptance cluster for console.mjs. EOF always closes the workers."""

import json
import os
from pathlib import Path
from hashlib import sha256
import sys
import tempfile

from scripts.cluster import Cluster, wait


def serve():
    with tempfile.TemporaryDirectory(prefix="mosaic-ui-") as path:
        for key in ("DEEPSEEK_API_KEY", "MOSAIC_RUN_MODEL", "MOSAIC_TRIAL"):
            os.environ.pop(key, None)
        os.environ.update(MOSAIC_PLANNER="G1", MOSAIC_C_HOST="local")
        cluster = Cluster(path)
        try:
            for name in ("core", "b", "c", "d"):
                cluster.start(name)
            cluster.ready()
            # Credentials only cross the private pipe to the parent test process.
            config = {
                "b": cluster.url("b"),
                "c": cluster.url("c"),
                "token": cluster.token,
                "admin": cluster.admin,
            }
            print(json.dumps(config), flush=True)
            for command in sys.stdin:
                if command.strip() == "files":
                    files = (Path(path) / "b/runs/shared").glob("*.json")
                    print(json.dumps({p.name: sha256(p.read_bytes()).hexdigest() for p in files}), flush=True)
                    continue
                if command.strip() == "offline":
                    cluster.stop("c")
                    wait(lambda: not any(n["node"] == "c" and n["online"]
                                         for n in cluster.api("core","scheduler/snapshot")["node_list"]))
                elif command.strip() == "online":
                    cluster.start("c")
                    cluster.ready()
                elif command.strip() == "crash":
                    cluster.crash_core()
                elif command.strip() == "recover":
                    cluster.start("core")
                    cluster.ready()
                else:
                    raise ValueError("Unknown test control")
                print("{}", flush=True)
        finally:
            cluster.close()


if __name__ == "__main__":
    serve()
