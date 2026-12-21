from copy import deepcopy

import pytest

from eval.isolation import equal, strict_json
from eval.judge import process_ok, shard_values
from eval.report import mcnemar
from eval.runner import matrix_groups
from eval.suite import (
    SPEC,
    cases,
    expected_file,
    history_seed,
    input_hashes,
    public_files,
    reference,
    sha,
)


@pytest.mark.parametrize("round_id", [1, 2, 3])
def test_matrix(round_id):
    assert len(matrix_groups(SPEC / "matrix.csv", round_id)) == 60


@pytest.mark.parametrize("row", cases().values(), ids=cases())
def test_separation(row):
    files = public_files(row)
    assert set(files) == {"B", "C"}
    assert not any("correct_python_programs" in k for block in files.values() for k in block)
    if "target" in row:
        assert sha(files["B"][row["target"]]) == row["target_sha256"]
        return
    digest = sha(reference(row))
    inputs = input_hashes(row)
    e = {
        "reads": ["B", "C"],
        "input_hashes": inputs,
        "outputs": [expected_file(row)],
        "published_sha256": digest,
        "readback_sha256": digest,
    }
    i = int(row["id"][1:])
    if 5 <= i <= 8:
        e["shards"] = shard_values(row)
    if 13 <= i <= 16:
        e["review"] = {
            "draft_hash": digest,
            "source_hashes": inputs,
            "details": [True],
            "verdict": True,
            "final_hash": digest,
        }
    if i >= 17:
        e["history"] = {
            "ids": [history_seed(row)[-1]["id"]] if i != 20 else [],
            "reason": "version",
        }
    assert process_ok(row, e, digest)
    bad = deepcopy(e)
    bad["reads"].pop()
    assert not process_ok(row, bad, digest)
    assert not process_ok(row, e, "0" * 64)


def test_checks():
    assert not equal(True, 1)
    assert mcnemar(0, 0) == 1
    for invalid in ['{"a":1,"a":2}', "NaN", "Infinity"]:
        with pytest.raises(ValueError):
            strict_json(invalid)
