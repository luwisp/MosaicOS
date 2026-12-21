import json
from contextlib import contextmanager

import pytest

from mosaic.scheduler import ScheduleError, Scheduler


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


def agent(node, name="bot", instance="i", tags=("mock",), state="RUNNING"):
    return {
        "uri": f"mosaic://{node}/{name}#{instance}",
        "name": name,
        "instance_id": instance,
        "kind": "mock",
        "tags": list(tags),
        "state": state,
        "card": {"name": name},
    }


def cluster(**limits):
    scheduler = Scheduler(**limits)
    for node in ("a", "b", "c"):
        scheduler.register(node, [agent(node)], 120)
    return scheduler


def session(scheduler, source, target, *, ttl=60, turns=20):
    return scheduler.create_session(f"mosaic://{source}/bot", f"mosaic://{target}/bot", ttl, turns)[
        "session_id"
    ]


@contextmanager
def rejected(code):
    with pytest.raises(ScheduleError) as exc:
        yield
    assert exc.value.code == code


def test_discovery_routing_and_snapshot_isolation():
    scheduler = Scheduler()
    snapshot = [agent("a"), agent("a", "idle", state="SUSPENDED")]
    scheduler.register("a", snapshot, float("inf"))
    scheduler.register("b", [agent("b", tags=("mock", "gpu"))], 60)
    snapshot[0]["card"].clear()
    scheduler.discover()[0]["card"].clear()
    topology = scheduler.topology()
    json.dumps(topology, allow_nan=False)
    assert len(topology[0]["agents"]) == 2
    assert len(scheduler.discover()) == 2
    assert (
        scheduler.discover("@gpu")
        == scheduler.discover("gpu")
        == [agent("b", tags=("mock", "gpu"))]
    )
    assert scheduler.resolve("a", "mosaic://local/bot") == agent("a")
    assert scheduler.resolve("a", "mosaic://any/@gpu")["uri"] == "mosaic://b/bot#i"
    assert scheduler.resolve("mosaic://a/bot#i", "mosaic://any/@mock")["uri"] == "mosaic://b/bot#i"
    with rejected("AGENT_UNAVAILABLE"):
        scheduler.resolve("a", "mosaic://local/idle")
    with rejected("AGENT_NOT_FOUND"):
        scheduler.resolve("a", "mosaic://any/@disk")
    with rejected("INVALID_AGENT"):
        scheduler.register("a", [agent("b")], 10)
    with rejected("INVALID_AGENT"):
        scheduler.register("a", [agent("a"), agent("a")], 10)
    with rejected("INVALID_AGENT"):
        scheduler.register("a", [agent("a") | {"tags": None}], 10)
    assert scheduler.resolve("a", "mosaic://local/bot") == agent("a")


@pytest.mark.parametrize(
    "bad", ["mosaic://a", "mosaic://b/@gpu#1", "http://b/bot", "mosaic://a/b/c"]
)
def test_invalid_uri(bad):
    with rejected("INVALID_URI"):
        cluster().resolve("a", bad)


def test_lease_expiry_renewal_and_bound_session():
    clock = Clock()
    scheduler = cluster(clock=clock)
    scheduler.register("b", [agent("b", tags=("gpu",))], 3)
    binding = scheduler.create_session("mosaic://a/bot", "mosaic://any/@gpu", 60, 4)
    assert (binding["source"], binding["target"]) == ("mosaic://a/bot#i", "mosaic://b/bot#i")
    clock.now = 2
    scheduler.register("b", [agent("b", tags=("gpu",))], 3)
    clock.now = 3
    assert not scheduler.expire()
    clock.now = 5
    assert scheduler.discover("gpu") == []
    with rejected("NODE_OFFLINE"):
        scheduler.begin(binding["session_id"], "a1", True)
    assert scheduler.expire() == ["b"]
    assert scheduler.expire() == []
    assert not scheduler.topology()[1]["online"]
    scheduler.register("b", [agent("b", instance="replacement", tags=("gpu",))], 3)
    assert scheduler.topology()[1]["online"]
    with rejected("STALE_INSTANCE"):
        scheduler.begin(binding["session_id"], "a1", True)
    clock.now = 8
    assert scheduler.expire() == ["b"]


def test_deadlock_rejects_newest_blocking_edge_and_preserves_parallel_waits():
    scheduler = cluster()
    ab = session(scheduler, "a", "b")
    bc = session(scheduler, "b", "c")
    ca = session(scheduler, "c", "a", turns=1)
    scheduler.begin(ab, "one", True)
    scheduler.begin(ab, "two", True)
    scheduler.begin(bc, "three", True)
    with rejected("DEADLOCK"):
        scheduler.begin(ca, "last", True, parent_id="three")
    scheduler.finish("one")
    scheduler.finish("one")
    with rejected("DEADLOCK"):
        scheduler.begin(ca, "last", True)
    assert [task["task_id"] for task in scheduler.active()] == ["two", "three"]
    scheduler.finish("two")
    assert scheduler.begin(ca, "last", True)["turn"] == 1
    with rejected("DEADLOCK"):
        scheduler.begin(session(scheduler, "a", "a"), "self", True)


def test_async_parent_chain_is_bounded_and_tracks_cancellation_after_middle_finishes():
    scheduler = cluster()
    ab = session(scheduler, "a", "b")
    ba = session(scheduler, "b", "a")
    scheduler.begin(ab, "1", True)
    with rejected("INVALID_PARENT"):
        scheduler.begin(ab, "2", False, "1")
    with rejected("DEADLOCK"):
        scheduler.begin(ba, "2", True, "1")
    for hop, sid in enumerate([ba, ab, ba, ab], start=2):
        assert scheduler.begin(sid, str(hop), False, str(hop - 1))["hop_count"] == hop
    with rejected("HOP_LIMIT"):
        scheduler.begin(ba, "6", False, "5")
    scheduler.finish("2")
    assert scheduler.descendants("1") == ["3", "4", "5"]
    with rejected("TASK_EXISTS"):
        scheduler.begin(ba, "2", False, "1")
    with rejected("INVALID_PARENT"):
        scheduler.begin(ab, "6", False, "2")
    for task_id in [*scheduler.descendants("1"), "1"]:
        scheduler.finish(task_id)
    assert scheduler.active() == []


def test_shared_budget_and_sliding_rate_window():
    clock = Clock()
    scheduler = cluster(clock=clock, rate_limit=2, rate_window=1)
    ab = session(scheduler, "a", "b", turns=3)
    bc = session(scheduler, "b", "c")
    scheduler.begin(ab, "1", True)
    clock.now = 0.5
    scheduler.begin(bc, "2", False, "1")
    clock.now = 0.999
    with rejected("RATE_LIMIT"):
        scheduler.begin(bc, "3", False, "1")
    clock.now = 1.0
    assert scheduler.begin(bc, "3", False, "1")["turn"] == 2
    clock.now = 2.0
    with rejected("TURN_LIMIT"):
        scheduler.begin(session(scheduler, "b", "c"), "4", False, "1")
    with rejected("TURN_LIMIT"):
        scheduler.begin(ab, "4", False)


def test_ttl_also_applies_to_descendants_and_survives_pruning():
    clock = Clock()
    scheduler = cluster(clock=clock)
    ab = session(scheduler, "a", "b", ttl=3)
    bc = session(scheduler, "b", "c")
    scheduler.begin(ab, "1", False)
    clock.now = 3
    with rejected("SESSION_EXPIRED"):
        scheduler.begin(ab, "2", False)
    scheduler.prune()
    with rejected("SESSION_NOT_FOUND"):
        scheduler.begin(ab, "2", False)
    with rejected("SESSION_EXPIRED"):
        scheduler.begin(bc, "2", False, "1")
    assert scheduler.begin(bc, "2", False)["turn"] == 1
