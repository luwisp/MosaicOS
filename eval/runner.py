"""Execute a locked E1 matrix. Parallelism is across cases, never across paired arms."""

import argparse
import asyncio
import csv
import json
import shutil
import time
import uuid
from collections import defaultdict
from pathlib import Path

from .isolation import IsolationError
from .judge import judge
from .prepare import verify_lock
from .suite import (
    SPEC,
    cases,
    encode,
    expected_file,
    history_seed,
    input_hashes,
    public_files,
    save,
    sha,
)


def matrix_groups(matrix, round_id):
    groups = defaultdict(list)
    with matrix.open(newline="") as f:
        for row in csv.DictReader(f):
            if row["experiment"] == "E1" and row["round"] == str(round_id):
                groups[row["case_id"]].append(row["arm"])
    if set(groups) != set(cases()) or any(
        sorted(arms) != ["B0", "B1", "B2"] for arms in groups.values()
    ):
        raise ValueError("expected 60 matched B0/B1/B2 triplets")
    return groups


def request(row):
    return {
        "goal": row["prompt"],
        "files": public_files(row),
        "target": expected_file(row),
        "history_seed": history_seed(row),
        "run_id": "e1-" + uuid.uuid4().hex,
    }


def public_request(req):
    return {
        "goal": req["goal"],
        "target": req["target"],
        "run_id": req["run_id"],
        "files": {k: list(v) for k, v in req["files"].items()},
    }


def manifest(folder):
    return {
        str(p.relative_to(folder)): sha(p.read_bytes())
        for p in sorted(folder.rglob("*"))
        if p.is_file() and p != folder / "sha256.json"
    }


async def attempt(folder, row, arm, lock, execute):
    folder.mkdir(parents=True, exist_ok=False)
    req = request(row)
    save(folder / "request.json", public_request(req))
    save(folder / "inputs.sha256", input_hashes(row))
    start = time.monotonic()
    invalid = None
    error = ""
    try:
        async with asyncio.timeout(180):
            result = await execute(arm, req, folder, lock)
    except Exception as exc:  # noqa: BLE001 - retain every failed trial, including adapter errors
        if isinstance(exc, IsolationError):
            invalid = "isolation"
        error = type(exc).__name__
        result = {"state": "timed_out" if isinstance(exc, TimeoutError) else "failed"}
    wall_s = time.monotonic() - start
    output = result.get("output", b"")
    if isinstance(output, str):
        output = output.encode()
    usage = result.get("usage", {})
    evidence = result.get("evidence", {})
    save(folder / "usage.json", usage)
    save(folder / "evidence.json", evidence)
    (folder / "events.jsonl").write_bytes(
        b"".join(encode(e) + b"\n" for e in result.get("events", []))
    )
    (folder / "stderr.log").write_text(error)
    save(folder / "fault.json", {"fault": "none"})
    if output:
        path = folder / "artifacts" / expected_file(row)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(output)
    try:
        verdict = await asyncio.to_thread(
            judge, row, output, evidence, result.get("state"), usage, wall_s, lock
        )
    except IsolationError:
        invalid = "isolation"
        verdict = {"passed": False, "wall_s": wall_s}
    verdict.update(
        invalid=invalid, state=result.get("state"), error=error, case_id=row["id"], arm=arm
    )
    save(folder / "judge.json", verdict)
    save(folder / "sha256.json", manifest(folder))
    print(
        row["id"],
        arm,
        invalid or error or verdict.get("first_failure") or "pass",
        f"{wall_s:.1f}s",
        flush=True,
    )
    return verdict


def read_verified(folder):
    if json.loads((folder / "sha256.json").read_text()) != manifest(folder):
        raise ValueError(f"changed evidence {folder}")
    return json.loads((folder / "judge.json").read_text())


async def run_case(root, row, arms, lock, execute):
    for cycle in (1, 2):
        retry = False
        for arm in arms:
            parent = root / row["id"] / "none" / arm
            folders = sorted(parent.glob(f"{cycle}-*"))
            valid = [p for p in folders if (p / "sha256.json").exists()]
            if len(valid) > 1:
                raise ValueError(f"duplicate {parent}")
            if valid:
                verdict = read_verified(valid[0])
            else:
                new = parent / f"{cycle}-{len(folders) + 1:03}"
                verdict = await attempt(new, row, arm, lock, execute)
            if verdict.get("invalid"):
                retry = True
        if not retry:
            return


async def run(args):
    from .transport import cluster, execute

    lock = verify_lock(args.lock, args.matrix)
    groups = matrix_groups(args.matrix, args.round)
    rows = cases()
    root = args.root
    root.mkdir(parents=True, exist_ok=True)
    for path, name in ((args.lock, "experiment.lock.json"), (args.matrix, "matrix.csv")):
        dst = root / name
        if dst.exists() and dst.read_bytes() != path.read_bytes():
            raise ValueError(f"run root locked to another {name}")
        if not dst.exists():
            shutil.copyfile(path, dst)
    sem = asyncio.Semaphore(args.jobs)

    async def triplet(case, arms):
        async with sem:
            await run_case(root / "E1" / str(args.round), rows[case], arms, lock, execute)

    async with cluster(), asyncio.TaskGroup() as tasks:
        for case, arms in groups.items():
            if args.case and case not in args.case:
                continue
            tasks.create_task(triplet(case, arms))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lock", type=Path, required=True)
    parser.add_argument("--matrix", type=Path, default=SPEC / "matrix.csv")
    parser.add_argument("--experiment", choices=["E1"], default="E1")
    parser.add_argument("--round", choices=[1, 2, 3], type=int, default=1)
    parser.add_argument("--root", type=Path, default=Path("results/v1"))
    parser.add_argument("--case", action="append", choices=list(cases()))
    parser.add_argument("--jobs", type=int, choices=range(1, 17), default=1)
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
