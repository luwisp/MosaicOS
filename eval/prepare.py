"""Verify all controls in isolation and generate an immutable, portable evaluation lock."""

import argparse
import concurrent.futures
import json
import platform
from pathlib import Path

from .gateway import MODEL, SYSTEM, TOOLS
from .isolation import DEFAULT_IMAGE, check_source, image_id, sandbox
from .suite import (
    ARCHIVE,
    ROOT,
    SPEC,
    cases,
    encode,
    expected_file,
    input_hashes,
    public_files,
    reference,
    save,
    sha,
)

DEVELOPMENT = {
    "D01": {"B": "def shipping(x): return 0 if x>100 else 8", "C": [[99, 8], [100, 0], [101, 0]]},
    "D02": {"B": [2, 4], "C": [3, 8], "total": 17},
    "D03": {"readonly": "inputs/base.txt", "approve": False},
    "D04": {"versions": {"v1": "old-", "v2": "new-"}, "text": "p", "target": "new-p"},
    "D05": {"C": 7, "isolate_s": 12, "expected": 49},
    "D06": {"delay_s": [5, 5], "cancel_s": 1},
}


def sources():
    paths = [
        ROOT / "uv.lock",
        ARCHIVE,
        SPEC / "matrix.csv",
        SPEC / "quixbugs.json",
        SPEC / "distributed.json",
    ]
    paths += sorted((ROOT / "eval").glob("*.py")) + sorted((ROOT / "mosaic").rglob("*.py"))
    return {str(path.relative_to(ROOT)): sha(path.read_bytes()) for path in paths}


def verify_lock(path, matrix):
    lock = json.loads(path.read_text())
    if lock["sources"] != sources() or lock["sources"]["docs/M6-M8/matrix.csv"] != sha(
        matrix.read_bytes()
    ):
        raise ValueError("Locked sources or matrix changed")
    if lock["image"] != image_id(lock["image"]):
        raise ValueError("image changed")
    return lock


def probe(row, image):
    files = public_files(row)
    ref = check_source(files, reference(row), image, row.get("judge_only"))
    bad = check_source(files, files["B"][expected_file(row)], image, row.get("judge_only"))
    if not ref["passed"] or bad["passed"]:
        raise RuntimeError(f"control failed {row['id']}: {ref} {bad}")
    if "target" in row:
        counts = list(ref["checks"].values())
        if (
            counts.count("passed") != row["passed"]
            or counts.count("skipped") != row["skipped"]
            or bad.get("status") != row["buggy_exit"]
        ):
            raise RuntimeError(f"count/exit mismatch {row['id']}: {ref} {bad}")
    return row["id"], ref.get("checks", {}), bad.get("status")


def preflight(image, jobs):
    status, version = sandbox(
        {},
        """import sys,json,pytest,os,pathlib
assert not os.getuid()==0
assert not any(pathlib.Path('/job').iterdir())
assert os.statvfs('/job').f_flag & os.ST_RDONLY and os.statvfs('/').f_flag & os.ST_RDONLY
assert all(line.strip().startswith('lo:') for line in open('/proc/net/dev').readlines()[2:])
print(json.dumps([sys.version.split()[0], pytest.__version__]))""",
        image,
    )
    if status != 0:
        raise RuntimeError(version)
    rows = [r for r in cases().values() if "target" in r or "judge_only" in r]
    checks = {}
    exits = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
        for key, items, negative in pool.map(lambda r: probe(r, image), rows):
            print(key, len(items), negative, flush=True)
            if items:
                checks[key] = items
            exits[key] = negative
    return {
        "image": image,
        "checks": checks,
        "negative_status": exits,
        "environment": json.loads(version),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", default="v1", choices=["v1"])
    p.add_argument("--split", choices=["dev", "test"], default="test")
    p.add_argument("--preflight", action="store_true")
    p.add_argument("--write-lock", type=Path, default=Path("experiment.lock.json"))
    p.add_argument("--image", default=DEFAULT_IMAGE)
    p.add_argument("--model", default=MODEL)
    p.add_argument("--jobs", type=int, choices=range(1, 9), default=3)
    p.add_argument("--config", type=Path, help="non-secret resource and pricing JSON")
    args = p.parse_args()
    if args.split == "dev":
        print(json.dumps(DEVELOPMENT, ensure_ascii=False, indent=2))
        return
    if not args.preflight:
        p.error("--preflight required for test split")
    if args.write_lock.exists():
        p.error("refusing to overwrite a lock")
    config = json.loads(args.config.read_text()) if args.config else {}
    controls = preflight(image_id(args.image), args.jobs)
    lock = dict(
        suite=args.suite,
        model=args.model,
        sources=sources(),
        temperature=0,
        max_tokens=2048,
        gateway_sha256=sha(encode([SYSTEM, TOOLS])),
        inputs={k: input_hashes(v) for k, v in cases().items()},
        platform=platform.machine(),
        topology={"B": "local", "C": "azure"},
        config=config,
        **controls,
    )
    args.write_lock.parent.mkdir(parents=True, exist_ok=True)
    save(args.write_lock, lock)


if __name__ == "__main__":
    main()
