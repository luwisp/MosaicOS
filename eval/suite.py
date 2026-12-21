"""Frozen inputs. Private data is never included in the agent payload."""

import hashlib
import json
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "docs" / "M6-M8"
ARCHIVE = ROOT / "eval" / "fixtures" / "quixbugs.zip"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode()


def save(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + "\n")


def cases():
    rows = json.loads((SPEC / "quixbugs.json").read_text())["cases"] + json.loads(
        (SPEC / "distributed.json").read_text()
    )
    return {r["id"]: r for r in rows}


def public_files(row):
    """Return per-node immutable files; never unpack the source archive in the workspace."""
    if row["id"].startswith("Q"):
        with zipfile.ZipFile(ARCHIVE) as z:
            names = [
                row["test"],
                "python_testcases/load_testdata.py",
                "python_testcases/node.py",
                "conftest.py",
            ]
            name = "json_testcases/" + row["name"] + ".json"
            if name in z.namelist():
                names.append(name)
            b = {row["target"]: z.read(row["target"])}
            c = {key: z.read(key) for key in names}
            if (
                sha(b[row["target"]]) != row["target_sha256"]
                or sha(c[row["test"]]) != row["test_sha256"]
            ):
                raise ValueError("QuixBugs hash mismatch")
    else:
        b = (
            {"solution.py": row["B"].encode()}
            if "judge_only" in row
            else {"input.json": encode(row["B"])}
        )
        c = {"input.json": encode(row["C"])}
    return {"B": b, "C": c}


def history_seed(row):
    if "history" not in row:
        return []
    version = "v1" if row["id"] == "M20" else "v2"
    return [
        {
            "owner": project,
            "version": version,
            "key": "rule",
            "content": text,
            "id": sha(encode([project, version, text])),
        }
        for project, text in [
            ("P" if row["id"] == "M19" else "Z", row["distractor"]),
            ("P", row["history"]),
        ]
    ]


def expected_file(row):
    return row.get("target") or ("solution.py" if "judge_only" in row else "result.json")


def input_hashes(row):
    return {
        node: {path: sha(content) for path, content in files.items()}
        for node, files in public_files(row).items()
    }


def reference(row):
    if "target" in row:
        with zipfile.ZipFile(ARCHIVE) as z:
            return z.read("correct_" + row["target"])
    if "judge_only" in row:
        return (
            "def solve(x):\n"
            + {
                "M09": "    return x * 9 // 10",
                "M10": "    return [x[i:i+3] for i in range(0,len(x),3)]",
                "M11": '    return "-".join(x.lower().split())',
                "M12": """    out=[]
    for a,b in x:
        if out and a <= out[-1][1]: out[-1][1]=max(b,out[-1][1])
        else: out.append([a,b])
    return out""",
            }[row["id"]]
            + "\n"
        ).encode()
    return encode(row["expected"])
