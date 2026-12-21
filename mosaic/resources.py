"""Linux host and cgroup-v2 samples. Core and Daemon use the same budget rule."""

import math
import os
import shutil
import subprocess
import time
from pathlib import Path

DIMS = ("cpu_m", "mem_mib", "gpu_mib")
_MIB = 1024 * 1024


def _sample_gpu():
    """Return (total_mib, free_mib, gpu_name, gpu_util_pct) via nvidia-smi, or zeros if unavailable."""
    binary = shutil.which("nvidia-smi")
    if not binary:
        return 0, 0, None, None
    try:
        proc = subprocess.run(
            [
                binary,
                "--query-gpu=memory.total,memory.free,utilization.gpu,name",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=1.5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return 0, 0, None, None
    if proc.returncode != 0 or not proc.stdout.strip():
        return 0, 0, None, None
    total_mib, free_mib = 0, 0
    utils, names = [], []
    for raw in proc.stdout.strip().splitlines():
        parts = [p.strip() for p in raw.split(",", 3)]
        if len(parts) < 4:
            continue
        try:
            t_val = int(float(parts[0]))
            f_val = int(float(parts[1]))
        except ValueError:
            continue
        total_mib += max(0, t_val)
        free_mib += max(0, min(t_val, f_val))
        try:
            utils.append(int(float(parts[2])))
        except ValueError:
            pass
        if parts[3]:
            names.append(parts[3])
    if total_mib <= 0:
        return 0, 0, None, None
    avg_util = round(sum(utils) / len(utils)) if utils else None
    label = names[0] if len(names) == 1 else (f"{len(names)}x {names[0]}" if names else None)
    return total_mib, min(total_mib, free_mib), label, avg_util


def _read(path):
    try:
        return path.read_text().strip()
    except FileNotFoundError:
        return ""


class Sampler:
    """Retain counters across heartbeats. First CPU observation cannot admit work."""

    def __init__(self, proc="/proc", cgroup="/sys/fs/cgroup", disk="/tmp", clock=time.monotonic):
        self.proc = Path(proc)
        self.cgroup = Path(cgroup)
        self.disk = disk
        self.clock = clock
        self.previous = None

    def _hierarchy(self):
        # In a cgroup namespace / is already the container root. Enforce any
        # ancestor quotas visible to this process as well as the leaf limit.
        for line in _read(self.proc / "self/cgroup").splitlines():
            if line.startswith("0::"):
                relative = Path(line[3:].lstrip("/"))
                if ".." not in relative.parts:
                    leaf = self.cgroup / relative
                    while leaf != self.cgroup:
                        yield leaf
                        leaf = leaf.parent
                break
        yield self.cgroup

    def _observe(self):
        lines = (self.proc / "stat").read_text().splitlines()
        times = [int(x) for x in lines[0].split()[1:9]]  # exclude guest counters
        cores = sum(line.startswith("cpu") and line[3:4].isdigit() for line in lines)
        cpu = cores * 1000
        if not cpu:
            raise ValueError("CPU count unavailable")
        total, idle = sum(times), times[3]
        mem = {
            line.split()[0]: int(line.split()[1]) // 1024
            for line in (self.proc / "meminfo").read_text().splitlines()
            if line.startswith(("MemTotal:", "MemAvailable:"))
        }
        memory, free_memory = mem["MemTotal:"], mem["MemAvailable:"]
        groups = {}
        if self.proc == Path("/proc"):
            cpu = min(cpu, len(os.sched_getaffinity(0)) * 1000)
        for path in self._hierarchy():
            limit = _read(path / "memory.max")
            if limit and limit != "max":
                current = int((path / "memory.current").read_text())
                memory = min(memory, int(limit) // _MIB)
                free_memory = min(free_memory, max(0, int(limit) - current) // _MIB)
            quota = _read(path / "cpu.max").split()
            if quota and quota[0] != "max":
                cap = int(quota[0]) * 1000 // int(quota[1])
                stat = dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())
                groups[path] = (cap, int(stat["usage_usec"]))
                cpu = min(cpu, cap)
        now = self.clock()
        free = None
        if self.previous:
            then, old_total, old_idle, old_groups, old_free = self.previous
            if total == old_total and now - then < 0.1 and old_groups.keys() == groups.keys():
                # Two starts can be closer together than one kernel clock tick.
                # Reuse the last valid CPU observation, never invent idle time.
                free = old_free
            elif total > old_total and now > then and idle >= old_idle:
                free = (idle - old_idle) * cores * 1000 // (total - old_total)
                for path, (cap, usage) in groups.items():
                    if path not in old_groups or usage < old_groups[path][1]:
                        free = None
                        break
                    used = math.ceil((usage - old_groups[path][1]) / (1000 * (now - then)))
                    free = min(free, max(0, cap - used))
        if free is not None:
            free = min(cpu, free)
        gpu_mib, free_gpu_mib, gpu_name, gpu_util_pct = (
            _sample_gpu() if self.proc == Path("/proc") else (0, 0, None, None)
        )
        self.previous = now, total, idle, groups, free
        sample = {
            "cpu_m": cpu,
            "mem_mib": memory,
            "free_cpu_m": free,
            "free_mem_mib": min(memory, free_memory),
            "gpu_mib": gpu_mib,
            "free_gpu_mib": free_gpu_mib,
            "disk_mib": shutil.disk_usage(self.disk).free // _MIB,
        }
        if gpu_name is not None:
            sample["gpu_name"] = gpu_name
        if gpu_util_pct is not None:
            sample["gpu_util_pct"] = gpu_util_pct
        return sample

    def sample(self):
        try:
            return self._observe()
        except (OSError, KeyError, IndexError, ValueError, ZeroDivisionError):
            self.previous = None
            return {}  # legacy heartbeat still works, no v2 admissions


def valid_sample(sample):
    if not isinstance(sample, dict):
        return False
    for dim in DIMS:
        cap = sample.get(dim, 0 if dim == "gpu_mib" else None)
        available = sample.get("free_" + dim, 0 if dim == "gpu_mib" else None)
        if type(cap) is not int or cap < 0 or (cap == 0 and dim != "gpu_mib"):
            return False
        if dim == "cpu_m" and "free_cpu_m" in sample and available is None:
            continue
        if type(available) is not int or not 0 <= available <= cap:
            return False
    return True


def budget(sample, profiles=(), caps=None, attributed=None, *, development=False):
    """Only pass attributed for exact same-sample usage of still live leases."""
    caps = caps or {}
    capacity, static, allowed, reserved, grantable = {}, {}, {}, {}, {}
    profiles = list(profiles)
    for dim in DIMS:
        c = capacity[dim] = sample.get(dim, 0)
        free = sample.get("free_" + dim) or 0
        r = reserved[dim] = sum(p.get(dim, 0) for p in profiles)
        used = max(0, (attributed or {}).get(dim, 0))
        headroom = 0 if dim == "gpu_mib" else (15 * c + 99) // 100
        if dim == "mem_mib":
            headroom = 96 if development else max(512, headroom)
        static[dim] = max(0, min(caps.get(dim, c), c - headroom))
        if development and dim == "mem_mib":
            static[dim] = min(static[dim], 64)
        allowed[dim] = max(0, min(static[dim], free + min(used, r) - headroom))
        grantable[dim] = max(0, allowed[dim] - r)
    return {
        "capacity": capacity,
        "static": static,
        "budget": allowed,
        "reserved": reserved,
        "grantable": grantable,
        "conservative": attributed is None,
    }


def local_check(sample, requested_profile, active_profiles, *, development=False):
    if not valid_sample(sample) or sample["free_cpu_m"] is None:
        return "SAMPLE_UNKNOWN"
    if (
        any(
            type(requested_profile.get(d, 0)) is not int or requested_profile.get(d, 0) < 0
            for d in DIMS
        )
        or not {"cpu_m", "mem_mib"} <= requested_profile.keys()
    ):
        return "INVALID_PROFILE"
    active_profiles = list(active_profiles)
    if development and active_profiles:
        return "DEVELOPMENT_LIMIT"
    available = budget(sample, active_profiles, development=development)
    for dim in DIMS:
        if requested_profile.get(dim, 0) > available["grantable"][dim]:
            return "INSUFFICIENT_" + dim.upper()
    return None
