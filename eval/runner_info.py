#!/usr/bin/env python3
"""Describes and calibrates the machine a performance measurement ran on.

GitHub-hosted runners share a label (and advertised size) but not a CPU model,
so absolute numbers move from night to night without any code change. The
nightly-perf workflow records what this module returns next to every
measurement, which lets the performance page tell "XDN changed" apart from
"the runner changed":

  - collect_runner_info(): hardware and software identity (CPU model, vCPUs,
    caches, memory, disk, virtualization, OS, kernel, runner image, Docker).
  - calibrate(): short sysbench/fio scores of the machine's actual speed.
  - StealMeter: share of CPU time the hypervisor withheld during a pass.

Everything is best effort: a missing tool or unreadable file yields None for
that field and never fails the measurement. Run directly to print the result:

    python3 eval/runner_info.py [--calibrate]
"""

import argparse
import json
import os
import platform
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

CALIBRATION_SECONDS = 5


def _output(cmd: list, timeout=30):
    """stdout of cmd, or None when it is missing, fails, or times out."""
    try:
        proc = subprocess.run(cmd, check=False, timeout=timeout, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.stdout if proc.returncode == 0 else None


def _read(path: str) -> str:
    try:
        return Path(path).read_text()
    except OSError:
        return ""


# ── identity ─────────────────────────────────────────────────────────────────


def parse_lscpu(text: str) -> dict:
    """Flattens `lscpu -J`, whose newer versions nest fields under children."""
    fields = {}

    def visit(entries):
        for entry in entries:
            fields.setdefault(entry.get("field", "").rstrip(":"), entry.get("data"))
            visit(entry.get("children", []))

    try:
        visit(json.loads(text).get("lscpu", []))
    except (ValueError, AttributeError):
        return {}
    return fields


def parse_os_release(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        key, sep, value = line.partition("=")
        if sep:
            out[key.strip()] = value.strip().strip('"')
    return out


def _memory_gb():
    match = re.search(r"^MemTotal:\s+(\d+) kB", _read("/proc/meminfo"), re.MULTILINE)
    return round(int(match.group(1)) / 1024 / 1024, 1) if match else None


def _image_digest(image: str):
    """The registry digest a service image resolved to; tags are mutable."""
    out = _output(["docker", "image", "inspect", image,
                   "--format", "{{range .RepoDigests}}{{println .}}{{end}}"])
    digests = (out or "").split()
    return digests[0].partition("@")[2] or None if digests else None


def collect_runner_info(images=()) -> dict:
    cpu = parse_lscpu(_output(["lscpu", "-J"], timeout=10) or "")
    os_release = parse_os_release(_read("/etc/os-release"))
    return {
        "cpu_model": cpu.get("Model name"),
        "vcpus": os.cpu_count(),
        "arch": platform.machine(),
        "cache": {name: cpu.get(f"{name} cache") for name in ("L1d", "L1i", "L2", "L3")},
        "memory_gb": _memory_gb(),
        "disk_gb": round(shutil.disk_usage(tempfile.gettempdir()).total / 1024 ** 3, 1),
        # exits non-zero on bare metal, so None also means "not virtualized"
        "virtualization": (_output(["systemd-detect-virt"], timeout=10) or "").strip() or None,
        "os": os_release.get("PRETTY_NAME"),
        "kernel": platform.release(),
        # set by GitHub on its hosted runners, e.g. ubuntu24 / 20261213.1.0
        "image_os": os.environ.get("ImageOS"),
        "image_version": os.environ.get("ImageVersion"),
        "docker": (_output(["docker", "version", "--format", "{{.Server.Version}}"])
                   or "").strip() or None,
        "service_images": {image: _image_digest(image) for image in images},
    }


# ── calibration ──────────────────────────────────────────────────────────────


def parse_sysbench_cpu(text):
    match = re.search(r"events per second:\s*([\d.]+)", text or "")
    return float(match.group(1)) if match else None


def parse_sysbench_memory(text):
    match = re.search(r"\(([\d.]+) MiB/sec\)", text or "")
    return float(match.group(1)) if match else None


def parse_fio(text) -> dict:
    """Write IOPS and mean fsync latency from `fio --output-format=json`."""
    try:
        # fio may print notices ahead of the JSON document
        job = json.loads(text[text.index("{"):])["jobs"][0]
        return {
            "fio_write_iops": round(job["write"]["iops"], 1),
            "fio_fsync_ms": round(job["sync"]["lat_ns"]["mean"] / 1e6, 3),
        }
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return {"fio_write_iops": None, "fio_fsync_ms": None}


def calibrate(seconds=CALIBRATION_SECONDS) -> dict:
    """Short, code-independent speed scores for CPU, memory and storage."""
    timeout = seconds + 30

    def sysbench_cpu(threads):
        return parse_sysbench_cpu(_output(
            ["sysbench", "cpu", f"--threads={threads}", f"--time={seconds}", "run"], timeout))

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="xdn-fio-") as workdir:
        # 4 KiB writes, each followed by an fsync: the shape of a commit log
        fio = _output([
            "fio", "--name=calibration", f"--directory={workdir}", "--rw=write", "--bs=4k",
            "--size=64m", "--fsync=1", "--ioengine=sync", "--time_based",
            f"--runtime={seconds}", "--output-format=json"], timeout)
    return {
        "sysbench_cpu_1t_eps": sysbench_cpu(1),
        "sysbench_cpu_all_eps": sysbench_cpu(os.cpu_count() or 1),
        "sysbench_mem_mib_s": parse_sysbench_memory(_output(
            ["sysbench", "memory", "--memory-total-size=1T", f"--time={seconds}", "run"],
            timeout)),
        **parse_fio(fio),
    }


class StealMeter:
    """CPU steal between construction and percent(), from /proc/stat."""

    def __init__(self):
        self._start = self.sample()

    @staticmethod
    def sample(text=None):
        """(steal, total) jiffies. guest time is already part of user/nice."""
        fields = (text if text is not None else _read("/proc/stat")).split("\n", 1)[0].split()
        if len(fields) < 9 or fields[0] != "cpu":
            return None
        values = [int(v) for v in fields[1:9]]
        return values[7], sum(values)

    def percent(self):
        end = self.sample()
        if self._start is None or end is None or end[1] <= self._start[1]:
            return None
        return round((end[0] - self._start[0]) / (end[1] - self._start[1]) * 100, 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--calibrate", action="store_true", help="also run the speed scores")
    args = parser.parse_args()
    result = {"runner": collect_runner_info()}
    if args.calibrate:
        result["calibration"] = calibrate()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
