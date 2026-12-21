"""Development gates and opt-in model experiments. Preflight never calls a model."""

import argparse
import csv
import hashlib
import json
import platform
import subprocess
import time
from collections import Counter
from pathlib import Path

from mosaic.capabilities import TOOLS
from mosaic.resources import Sampler
from scripts import faults, goals_matrix

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs/M9-M11"


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def write(p, data):
    p.parent.mkdir(exist_ok=True, parents=True)
    with p.open("x") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, allow_nan=False)


def read(p):
    return json.loads(p.read_text())


def frozen():
    paths = [ROOT / "uv.lock", ROOT / "pyproject.toml", SPEC / "matrix.csv", SPEC / "cases.json"]
    for d in ("mosaic", "scripts", "eval"):
        paths.extend(sorted((ROOT / d).rglob("*.py")))
    return {str(p.relative_to(ROOT)): digest(p) for p in paths if p.name != "report_v2.py"}


def preflight(root, spec, remote, local_only=False):
    if spec.resolve() != SPEC or (root / "manifest.json").exists():
        raise ValueError("Use the frozen project specification and a new output path")
    for row in (spec / "SHA256SUMS").read_text().splitlines():
        sha, name = row.split()
        if sha != digest(spec / name):
            raise ValueError("Specification mismatch: " + name)
    with (spec / "matrix.csv").open() as f:
        counts = Counter(row["experiment"] for row in csv.DictReader(f))
    if counts != {"E4": 216, "E5": 144, "E6": 9}:
        raise ValueError("Unexpected matrix")
    from eval.isolation import DEFAULT_IMAGE, image_id

    image = image_id(DEFAULT_IMAGE)
    controls = goals_matrix.selftest(image)
    sampler = Sampler()
    sampler.sample()
    report = {
        "python": platform.python_version(),
        "arch": platform.machine(),
        "image": image,
        "judge": controls,
        "model": {
            "name": "deepseek-flash",
            "temperature": 0,
            "max_output_tokens": 2048,
            "gateway_slots": 2,
            "paid_probe": False,
            "max_calls": 2592,
        },
        "remote": None,
        "matrix": dict(counts),
        "sources": frozen(),
        "capabilities": TOOLS,
        "freeze_time": time.time(),
    }
    if not local_only:
        if remote.startswith("-"):
            raise ValueError("Require an SSH alias")
        cmd = [
            "ssh",
            "-F",
            str(Path.home() / ".ssh/config"),
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=12",
            remote,
        ]
        remote_code = "import json, platform; print(json.dumps([platform.python_version(),platform.machine(),platform.node()]))"
        from shlex import quote

        info = json.loads(
            subprocess.check_output(cmd + ["python3 -c " + quote(remote_code)], timeout=30)
        )
        from scripts.lab import Lab

        with Lab(remote=remote, trial=True) as c:
            snap = c.registered()
            latencies = []
            for n in [0, 0, 0, 262144]:
                start = time.monotonic()
                c.api(
                    "core",
                    "assets",
                    {"name": "probe", "kind": "text", "value": "p" * max(n, 1), "node": "c"},
                    admin=True,
                )
                latencies.append(time.monotonic() - start)
            report["remote"] = {
                "alias": remote,
                "python": info[0],
                "arch": info[1],
                "distinct": info[2] != platform.node(),
                "roundtrip_ms": [t * 1000 for t in latencies[:3]],
                "upload_bytes_per_s": int(262144 / latencies[-1]),
                "snapshot": snap,
                "capacity": bool(c.capacity()),
            }
    report["local"] = sampler.sample()
    write(root / "manifest.json", report)
    print(
        "preflight",
        counts,
        "verified hidden controls",
        controls["hidden_verified"],
        "remote",
        remote if not local_only else None,
    )


def e7(root, resume):
    manifest = root / "manifest.json"
    if not manifest.exists() or read(manifest)["sources"] != frozen():
        raise ValueError("Run preflight on this exact source first")
    rows = faults.run(root, resume=resume)
    folder = root / "E7"
    write(
        folder / "manifest.json",
        {
            "scenarios": faults.NAMES,
            "repetitions": 3,
            "transport": "loopback",
            "inputs": digest(manifest),
        },
    )
    with (folder / "verdicts.csv").open("x") as f:
        writer = csv.writer(f)
        writer.writerow(["round", "scenario", "passed", "elapsed_ms", "error"])
        for r in rows:
            writer.writerow(
                [r.get(k) for k in ("round", "scenario", "passed", "elapsed_ms", "error")]
            )
    for category, kinds in [
        ("events", None),
        ("decisions", {"ready", "scored", "blocked", "reserved"}),
        ("leases", {"reserved", "claimed", "started", "released", "draining", "reconciled"}),
    ]:
        with (folder / (category + ".jsonl")).open("x") as f:
            for row in rows:
                events = (
                    row.get("events", [])
                    if kinds
                    else [
                        dict(e, run_id=r["run_id"])
                        for r in row.get("runs", [])
                        for e in r["events"]
                    ]
                )
                for e in events:
                    if not kinds or e["type"] in kinds:
                        f.write(
                            json.dumps(
                                dict(e, scenario=row["scenario"], round=row["round"]),
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
    write(
        folder / "report" / "summary.json",
        {"planned": 24, "observed": len(rows), "passed": sum(r["passed"] for r in rows)},
    )
    (folder / "SHA256SUMS").write_text(
        "".join(
            f"{digest(p)}  {p.relative_to(folder)}\n"
            for p in sorted(folder.rglob("*"))
            if p.is_file()
        )
    )
    if not all(r["passed"] for r in rows):
        raise RuntimeError("E7 invariant failure: keep this directory for diagnosis")


def require_formal(root, alias):
    """Bind the full matrix to the preflight and the sealed recovery suite."""
    from scripts.report_v2 import verify_e7

    if not (root / "manifest.json").is_file() or not (root / "E7/SHA256SUMS").is_file():
        raise RuntimeError("Missing matching preflight / E7")
    manifest = read(root / "manifest.json")
    remote = manifest["remote"] or {}
    if (
        manifest["sources"] != frozen()
        or not remote.get("distinct")
        or remote.get("alias") != alias
        or not remote.get("capacity")
        or verify_e7(root)["passed"] != 24
    ):
        raise RuntimeError("Missing matching preflight / E7")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=("preflight", "run"))
    p.add_argument("--spec", type=Path, default=SPEC)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--remote", help="SSH alias for node C")
    p.add_argument("--local-only", action="store_true")
    p.add_argument("--experiment", choices=("E7", "E4", "E6"))
    p.add_argument("--resume", action="store_true")
    p.add_argument(
        "--allow-paid",
        action="store_true",
        help="Explicit authorization of the formal model budget",
    )
    a = p.parse_args()
    if a.command == "preflight":
        preflight(a.out, a.spec, a.remote, a.local_only)
    elif a.experiment == "E7":
        e7(a.out, a.resume)
    elif a.experiment in {"E4", "E6"} and a.allow_paid and not a.local_only:
        require_formal(a.out, a.remote)
        from scripts.lab import Lab, development

        with Lab(remote=a.remote, planner="G2", model=True) as c:
            if not development(c)[0].get("correct"):
                raise RuntimeError("Development model probe failed")
        goals_matrix.run(a.experiment, a.out / a.experiment, a.remote, resume=a.resume)
    else:
        p.error("Choose E7, or explicitly authorize formal E4/E6 with --allow-paid")


if __name__ == "__main__":
    main()
