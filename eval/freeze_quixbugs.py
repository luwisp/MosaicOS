"""Rebuild the offline subset from an unmodified upstream commit, without Git history."""

import json
import subprocess
import zipfile
from pathlib import Path

from .suite import ARCHIVE, SPEC


def freeze(repo):
    source = json.loads((SPEC / "quixbugs.json").read_text())
    commit = source["commit"]
    names = {
        "LICENSE",
        "conftest.py",
        "python_testcases/load_testdata.py",
        "python_testcases/node.py",
    }
    for row in source["cases"]:
        names.update([row["test"], row["target"], "correct_" + row["target"]])
        data = "json_testcases/" + row["name"] + ".json"
        if (repo / data).is_file():
            names.add(data)
    with zipfile.ZipFile(ARCHIVE, "w") as z:
        for name in sorted(names):
            text = subprocess.check_output(["git", "-C", repo, "show", commit + ":" + name])
            z.writestr(zipfile.ZipInfo(name), text, zipfile.ZIP_DEFLATED)


if __name__ == "__main__":
    import sys

    freeze(Path(sys.argv[1]))
