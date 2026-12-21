"""Launch the current workbench with local deterministic execution agents."""

import argparse
import tempfile
import time
from pathlib import Path

from mosaic.demo_scenario import PROMPT
from scripts.cluster import Cluster, wait


def check(cluster):
    path = "/hub/v1/coordinator/runs"
    run = cluster.api("b", path, {"prompt": PROMPT}, admin=True)
    assert run["status"] == "awaiting_confirm", run["status"]
    task_path = f"{path}/{run['run_id']}"
    cluster.api("b", task_path + "/confirm", {}, admin=True)

    def finished():
        current = cluster.api("b", task_path)
        return current if current["status"] in {"completed", "failed", "needs_attention"} else None

    final = wait(finished, timeout=20)
    assert final["status"] == "completed", final
    assert {step["assigned_node"] for step in final["steps"]} == {"b", "c", "d"}
    assert "1000 元" in final["steps"][-1]["output"]
    assert all(step["session_id"] and step["handoff"] for step in final["steps"])
    print("离线自检通过：三节点、四步骤、全部交接完成。")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="mosaic-offline-") as directory:
        cluster = Cluster(directory)
        cluster.agents = {
            "b": ["demo-orders:mock:calculation", "demo-report:mock:summary"],
            "c": ["demo-logs:mock:extract"],
            "d": ["demo-sla:mock:code"],
        }
        cluster.env.update(MOSAIC_OFFLINE_DEMO="1", MOSAIC_ADMIT_SEND="1")
        try:
            for name in ("core", *cluster.agents):
                cluster.start(name)
            wait(lambda: len(cluster.api("b", "discover")) == 4 and all(
                cluster.api(node, "status")["state"] == "CONNECTED" for node in cluster.agents
            ))
            if args.check:
                check(cluster)
                return
            print(f"{cluster.url('b')}?demo=offline\nMOSAIC_TOKEN={cluster.token}\n"
                  f"MOSAIC_ADMIN_TOKEN={cluster.admin}\n示例任务：{PROMPT}", flush=True)
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        except Exception:
            print((Path(directory) / "services.log").read_text()[-2000:])
            raise
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
