"""Bounded, rootless, network-free evaluation. No host interpreter fallback."""

import ast
import json
import os
import re
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

DEFAULT_IMAGE = "localhost/mosaic-judge:local"


class IsolationError(RuntimeError):
    pass


def image_id(image):
    return subprocess.check_output(
        ["podman", "image", "inspect", "--format", "{{.Id}}", image], text=True
    ).strip()


def sandbox(files, script, image, limit=10):
    if limit <= 0:
        return 124, "timeout"
    if os.getuid() == 0:
        raise IsolationError("Rootless Podman required")
    name = "mosaic-eval-" + uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix="mosaic-check-") as work:
        folder = Path(work)
        for path, content in files.items():
            child = folder / path
            if not child.resolve().is_relative_to(folder):
                raise ValueError("unsafe input")
            child.parent.mkdir(exist_ok=True, parents=True)
            child.write_bytes(content)
            child.chmod(0o644)
        for child in folder.rglob("*"):
            if child.is_dir():
                child.chmod(0o755)
        folder.chmod(0o755)
        cmd = [
            "podman",
            "run",
            "--name",
            name,
            "--rm",
            "--pull=never",
            "--network=none",
            "--http-proxy=false",
            "--read-only",
            "--user=65534:65534",
            "--cap-drop=all",
            "--security-opt=no-new-privileges",
            "--pids-limit=64",
            "--memory=512m",
            "--cpus=1",
            "--volume",
            f"{folder}:/job:ro,Z",
            "--workdir=/job",
            "--env=PYTEST_DISABLE_PLUGIN_AUTOLOAD=1",
            "--env=PYTHONHASHSEED=0",
            "--log-driver=none",
            "--timeout=11",
            image,
            "python",
            "-B",
            "-c",
            "import resource;resource.setrlimit(resource.RLIMIT_AS,(536870912,536870912))\n"
            + script,
        ]
        with tempfile.TemporaryFile() as log:
            proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
            end = time.monotonic() + limit
            try:
                while proc.poll() is None:
                    if time.monotonic() >= end or log.tell() > 1048576:
                        return 124, "timeout or output limit"
                    time.sleep(0.02)
                log.seek(0)
                detail = log.read(1048576).decode(errors="replace")
                if proc.returncode in (125, 126, 127):
                    raise IsolationError(detail[:1000])
                return proc.returncode, detail
            finally:
                if proc.poll() is None:
                    subprocess.run(
                        ["podman", "rm", "-f", "-t", "0", name],
                        capture_output=True,
                        timeout=15,
                        check=False,
                    )
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait()


def strict_json(data):
    from decimal import Decimal

    def reject(*args):
        raise ValueError("invalid JSON")

    def unique(items):
        result = dict(items)
        if len(result) != len(items):
            reject()
        return result

    if isinstance(data, bytes):
        data = data.decode("utf-8")
    return json.loads(data, parse_float=Decimal, parse_constant=reject, object_pairs_hook=unique)


def equal(a, b):
    if isinstance(a, bool) or isinstance(b, bool):
        return a is b
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    return a == b


def signature(src):
    return {
        f.name: ast.dump(f.args)
        for f in ast.parse(src.decode("utf-8")).body
        if isinstance(f, ast.FunctionDef)
    }


def check_public(files, candidate, image=DEFAULT_IMAGE):
    return check_source(files, candidate, image)


def check_source(files, candidate, image, extra=None):
    target, original = next(iter(files["B"].items()))
    if not re.fullmatch(r"(python_programs/\w+|solution)\.py", target):
        return {"passed": False, "detail": "not a source file"}
    try:
        api = signature(original)
        actual = signature(candidate)
        if not api or any(actual.get(k) != v for k, v in api.items()):
            return {"passed": False, "detail": "public API changed"}
    except (SyntaxError, ValueError, RecursionError):
        return {"passed": False, "detail": "invalid Python source"}
    if target == "solution.py":
        end = time.monotonic() + 10
        for samples in [json.loads(files["C"]["input.json"]), extra]:
            if not samples:
                continue
            inputs = [x for x, y in samples]
            script = (
                "import json,solution;print(json.dumps([solution.solve(x) for x in "
                + repr(inputs)
                + "],allow_nan=False))"
            )
            status, detail = sandbox({target: candidate}, script, image, end - time.monotonic())
            try:
                passed = not status and equal(strict_json(detail), [y for x, y in samples])
            except (ValueError, RecursionError):
                passed = False
            if not passed:
                return {"passed": False, "detail": "test failed", "status": status}
        return {"passed": True, "detail": "passed", "status": 0}
    test = "python_testcases/test_" + Path(target).name
    if test not in files["C"]:
        raise ValueError("missing public test")
    script = (
        """import pytest,json
class Collect:
    outcomes={}
    def pytest_runtest_logreport(self,report):
        if report.when=='call' or report.skipped:self.outcomes[report.nodeid]=report.outcome
plugin=Collect()
status=pytest.main(['-p','no:cacheprovider','-q','-x','--tb=short',"""
        + repr(test)
        + """],plugins=[plugin])
print('MOSAIC_REPORT='+json.dumps(plugin.outcomes))
raise SystemExit(int(status))
"""
    )
    status, output = sandbox({**files["C"], target: candidate}, script, image)
    summary = {}
    if "MOSAIC_REPORT=" in output:
        try:
            summary, output = (
                json.loads(output.rsplit("MOSAIC_REPORT=", 1)[1]),
                output.rsplit("MOSAIC_REPORT=", 1)[0],
            )
        except ValueError:
            pass
    return {
        "passed": bool(summary) and status == 0,
        "status": status,
        "detail": output[-3000:],
        "checks": summary,
    }
