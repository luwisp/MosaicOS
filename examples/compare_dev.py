"""One development pair per hypothesis. No paid calls or formal matrix rows."""

import argparse
import gzip
import json
from pathlib import Path

from scripts.bench_goals import digest, frozen, read, write
from scripts.bench_dispatch import COMPARISONS, score, trace
from scripts.lab import Lab

SEED = 11227


def schedule():
    # Alternate which arm goes first. Isolate each batch with Lab.reset.
    return [
        (workload, arm)
        for i, (workload, new, old, _, _) in enumerate(COMPARISONS)
        for arm in ((new, old) if i % 2 else (old, new))
    ]


def run(folder, remote):
    folder.mkdir(parents=True, exist_ok=False)
    order = schedule()
    write(
        folder / "manifest.json",
        dict(
            order=order,
            seed=SEED,
            script=digest(Path(__file__)),
            sources=frozen(),
            remote=remote,
            traces={w: trace(w, SEED) for w, _ in order},
            mode="development",
        ),
    )
    with Lab(remote=remote, trial=True, policy=order[0][1]) as c:
        for w, arm in order:
            data = c.batch(w, SEED, arm)
            path = folder / f"{w}-{arm}.json.gz"
            path.write_bytes(gzip.compress(json.dumps(data, ensure_ascii=False).encode(), mtime=0))
            r = score(trace(w, SEED), data, arm)
            print(w, arm, r["correct"], r["batch_ms"], r["violations"], flush=True)
            if r["violations"]:
                raise RuntimeError("E5 development safety stop")
    write(folder / "summary.json", reduce_pairs(folder))


def reduce_pairs(folder):
    manifest = read(folder / "manifest.json")
    if manifest["order"] != [list(x) for x in schedule()] or manifest["seed"] != SEED:
        raise ValueError("Unknown development trace")
    scores = {}
    for w, arm in schedule():
        raw = json.loads(gzip.decompress((folder / f"{w}-{arm}.json.gz").read_bytes()))
        if manifest["traces"][w] != trace(w, SEED):
            raise ValueError("Development trace changed")
        scores[w, arm] = score(trace(w, SEED), raw, arm)
    pairs = []
    for w, new, old, metric, _ in COMPARISONS:
        n = scores[w, new]
        o = scores[w, old]
        pairs.append(
            dict(
                workload=w,
                new=new,
                old=old,
                metric=metric,
                new_ms=n[metric],
                old_ms=o[metric],
                ratio=n[metric] / o[metric] if o[metric] else None,
                correct=[n["correct"], o["correct"]],
                ui_p95_ms=[n["ui_p95_ms"], o["ui_p95_ms"]],
                protected=[n["protected_count"], o["protected_count"]],
            )
        )
    return dict(
        seed=SEED,
        formal_batches=0,
        total=24 * len(scores),
        correct=sum(s["correct"] for s in scores.values()),
        violations=sum(len(s["violations"]) for s in scores.values()),
        pairs=pairs,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--remote", default="school")
    args = parser.parse_args()
    run(args.out, args.remote)
