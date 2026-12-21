from contextlib import contextmanager

import pytest

from scripts.cluster import Cluster, wait


@pytest.fixture
def live_cluster(tmp_path):
    @contextmanager
    def start(policy="mlfq", slots=4):
        root = tmp_path / policy
        root.mkdir()
        c = Cluster(
            root, heartbeat=0.25, core_args=("--policy", policy, "--max-inflight", str(slots))
        )
        try:
            for name in ("core", "b", "c"):
                c.start(name)
            wait(lambda: len(c.api("b", "discover")) == 4)
            yield c
        finally:
            c.close()

    return start
