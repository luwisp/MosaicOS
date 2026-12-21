from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from scripts import bench_dispatch, bench_goals, goals_matrix, lab


@pytest.mark.parametrize("experiment", ["E4", "E6"])
def test_goal_groups_dispose_state_and_never_replay_started_rows(tmp_path, monkeypatch, experiment):
    rows = goals_matrix.matrix(experiment)[:3]
    monkeypatch.setattr(goals_matrix, "matrix", lambda name: rows)
    monkeypatch.setattr(goals_matrix, "selftest", lambda image: {})
    sessions, attempts = [], []

    @contextmanager
    def fake_lab(**options):
        assert not sessions or sessions[-1].closed
        session = SimpleNamespace(
            options=options,
            closed=False,
            env={"MOSAIC_JUDGE_IMAGE": "test"},
            registered=lambda: {"hosts": ["local", "remote"], "leases": [], "ready": []},
        )
        sessions.append(session)
        try:
            yield session
        finally:
            session.closed = True

    def stop_second(session, root, row, spec, image):
        arm = row["arm"]
        assert session.options["policy"] == (arm[2:] or "S0")
        assert session.options["planner"] == arm[:2]
        attempts.append(row)
        if len(attempts) == 2:
            raise RuntimeError("interrupted")

    monkeypatch.setattr(lab, "Lab", fake_lab)
    monkeypatch.setattr(goals_matrix, "_batch", stop_second)
    root = tmp_path / experiment
    with pytest.raises(RuntimeError, match="interrupted"):
        goals_matrix.run(experiment, root, remote="test-executor")
    assert attempts == rows[:2] and all(s.closed for s in sessions)
    goals_matrix.run(experiment, root, remote="test-executor", resume=True)
    assert attempts == rows and len(sessions) == 3 and all(s.closed for s in sessions)
    assert len(list((root / "attempts").glob("*/aborted.json"))) == 1


def test_formal_dispatch_requires_verified_setup_and_real_client(tmp_path):
    with pytest.raises(RuntimeError, match="preflight"):
        bench_dispatch.run(tmp_path)
    with pytest.raises(ValueError, match="Fixture"):
        bench_dispatch.run(tmp_path, client=object())
    assert not (tmp_path / "E5").exists()


def test_unsealed_or_different_hosts_cannot_start_formal_run(tmp_path, monkeypatch):
    bench_goals.write(
        tmp_path / "manifest.json",
        {
            "sources": {},
            "remote": {"distinct": True, "alias": "school", "capacity": True},
        },
    )
    monkeypatch.setattr(bench_goals, "frozen", dict)
    with pytest.raises(RuntimeError, match="preflight"):
        bench_goals.require_formal(tmp_path, "school")
    (tmp_path / "E7").mkdir()
    (tmp_path / "E7/SHA256SUMS").touch()
    with pytest.raises(RuntimeError, match="preflight"):
        bench_goals.require_formal(tmp_path, "azure")


def test_dispatch_aborted_batches_dispose_labs_and_resume_once(tmp_path, monkeypatch):
    closed = []

    @contextmanager
    def fake_lab(**options):
        assert options["trial"] and options["policy"] == "S5"
        session = SimpleNamespace(batch=fail_batch)
        try:
            yield session
        finally:
            closed.append(session)

    def fail_batch(workload, seed, policy):
        raise RuntimeError(f"stop {workload}")

    monkeypatch.setattr(lab, "Lab", fake_lab)
    for index in (1, 2):
        with pytest.raises(RuntimeError, match=f"stop W{index}"):
            bench_dispatch.run(tmp_path, development=True, resume=index > 1)
    assert len(closed) == 2 and closed[0] is not closed[1]
    summary = bench_dispatch.verify(tmp_path)
    assert len(summary["aborted"]) == 2 and summary["formal_batches"] == 0
