#!/usr/bin/env python3
"""Mutation-order test: two threads race on one file, thousands of times.

ordering_workload.c gives every trial its own file, or its own region of a shared
file, so the final state records which thread won each trial. This harness
captures the run, replays it, and compares A with C trial by trial. A trial that
differs means the capturer recorded two mutations in the opposite order to the
one the primary applied.

Batches are harvested at random moments during the race rather than once at the
end, so a batch boundary can fall anywhere, including inside an fallocate.

The payload bytes and creations seen in the batches must also match what the
workload performed, which catches an event that was sent twice or not at all.

Scenarios:
  write      pwrite vs. pwrite or pwritev, same offset
  append     O_APPEND write vs. O_APPEND write
  truncate   write vs. ftruncate
  create     open(O_CREAT) + write vs. unlink
  fallocate  write vs. fallocate (punch hole, zero range, extend)
  resize     ftruncate vs. fallocate
  direct     O_DIRECT, single-threaded, partly falling back to the page cache
  rename     write vs. rename; not part of the default set, see
             experiments/bpflog/README.md

write, truncate, and fallocate also have a -dsync variant in which the first
writer uses O_DSYNC. It releases the inode lock long before the syscall returns,
so a capturer that waits for the return gets most of those trials wrong.

Run (the filesystem under test is the one that holds /tmp/xdn-fuselog):
  sudo CAPTURE_BACKEND=bpflog ./xdn-fs/test/fuzz_ordering.py
  sudo CAPTURE_BACKEND=bpflog ./xdn-fs/test/fuzz_ordering.py write truncate
"""

import argparse
import os
import random
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fuzz_differential import (  # noqa: E402
    APPLY_DIR, BACKEND, BASE_DIR, MOUNT_DIR, STATEDIFF_FILE, CaptureFailed,
    ensure_clean_dirs, harvest_statediff, log, run_apply, start_fuselog,
    stop_fuselog, tail_file,
)
from correctness_auto.parser import (  # noqa: E402
    SD_TYPE_CREATE, SD_TYPE_WRITE, Vfs1Parser,
)

WORKLOAD_SOURCE = Path(__file__).resolve().parent / "ordering_workload.c"
WORKLOAD_BIN = BASE_DIR / "ordering_workload"

# Mirrored in ordering_workload.c.
STRIDE = 6144
APPEND_SIZE = 64
DIRECT_STRIDE = 16384

# Trials per scenario. An O_DSYNC trial waits for the disk, so it runs fewer.
TRIALS = {
    "write": 20000, "write-dsync": 2000, "append": 5000,
    "truncate": 5000, "truncate-dsync": 2000, "create": 5000,
    "fallocate": 5000, "fallocate-dsync": 2000, "resize": 5000,
    "direct": 1000, "rename": 20000,
}
DEFAULT_SCENARIOS = [s for s in TRIALS if s != "rename"]


class Harvester(threading.Thread):
    """Collects batches at random intervals until stopped."""

    def __init__(self, seed):
        super().__init__(name="harvester")
        self.rng = random.Random(seed)
        self.done = threading.Event()
        self.batches = []
        self.error = None

    def run(self):
        try:
            while not self.done.wait(self.rng.uniform(0, 0.02)):
                self.collect()
        except (CaptureFailed, RuntimeError, OSError) as e:
            self.error = e

    def collect(self):
        batch = harvest_statediff()
        if batch:
            self.batches.append(batch)


def read_or_none(path):
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def describe(data):
    if data is None:
        return "absent"
    return f"{len(data)} bytes starting {data[:12]!r}"


def differing_trials(scenario, trials, primary, replica):
    """Yields (trial, primary data, replica data) where the two disagree."""
    if scenario in ("write", "write-dsync", "append", "direct"):
        name = "direct.dat" if scenario == "direct" else "shared.dat"
        width = {"append": 2 * APPEND_SIZE,
                 "direct": DIRECT_STRIDE}.get(scenario, STRIDE)
        a = read_or_none(primary / name) or b""
        c = read_or_none(replica / name) or b""
        for trial in range(trials):
            region = slice(trial * width, (trial + 1) * width)
            if a[region] != c[region]:
                yield trial, a[region], c[region]
        if len(a) != len(c):
            yield trials, a[trials * width:], c[trials * width:]
        return
    for trial in range(trials):
        for name in (f"t{trial:05d}", f"t{trial:05d}.new"):
            a = read_or_none(primary / name)
            c = read_or_none(replica / name)
            if a != c:
                yield trial, a, c
                break


def count_events(batches):
    """(WRITE payload bytes, CREATE records) over all batches."""
    written = created = 0
    for batch in batches:
        for diff in Vfs1Parser().parse_batch(batch).statediffs:
            if diff.sd_type == SD_TYPE_WRITE:
                written += len(diff.data)
            elif diff.sd_type == SD_TYPE_CREATE:
                created += 1
    return written, created


def run_scenario(scenario, trials, seed):
    """Returns a list of problems, empty when the scenario passed."""
    ensure_clean_dirs()
    subprocess.run(["cc", "-O2", "-Wall", "-pthread", str(WORKLOAD_SOURCE),
                    "-o", str(WORKLOAD_BIN)], check=True)
    race, _, dsync = scenario.partition("-")
    cmd = [str(WORKLOAD_BIN), race, str(MOUNT_DIR), str(trials)]
    if dsync:
        cmd.append("--dsync")

    proc = start_fuselog()
    harvester = Harvester(seed)
    try:
        harvester.start()
        workload = subprocess.run(cmd, capture_output=True, text=True)
        harvester.done.set()
        harvester.join()
        if workload.returncode:
            return [f"workload failed: {workload.stderr.strip()}"]
        if harvester.error is None:
            harvester.collect()
    except (CaptureFailed, RuntimeError, OSError) as e:
        harvester.error = e
    finally:
        harvester.done.set()
        stop_fuselog(proc)
    if harvester.error is not None:
        return [f"capture failed: {harvester.error}",
                tail_file(BASE_DIR / "fuselog.log")]

    for index, batch in enumerate(harvester.batches):
        STATEDIFF_FILE.write_bytes(batch)
        applied = run_apply()
        if applied.returncode:
            return [f"replay of batch {index} failed: {applied.stderr.strip()}"]

    problems = []
    wrong = list(differing_trials(scenario, trials, MOUNT_DIR, APPLY_DIR))
    if wrong:
        trial, a, c = wrong[0]
        problems.append(
            f"{len(wrong)} of {trials} trials differ; first is trial {trial}: "
            f"primary {describe(a)}, replica {describe(c)}")
    # Writes and creations that lose to an unlink are legitimately absent.
    if scenario != "create":
        want = tuple(int(field.split("=")[1])
                     for field in workload.stdout.split()[-2:])
        got = count_events(harvester.batches)
        if got != want:
            problems.append(f"(bytes, creates) captured {got}, performed {want}")
    if not problems:
        log(f"  {len(harvester.batches)} batches, {trials} trials identical")
    return problems


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("scenarios", nargs="*", metavar="SCENARIO",
                        help=f"default: {' '.join(DEFAULT_SCENARIOS)}")
    parser.add_argument("--trials", type=int, default=None,
                        help="override the number of trials per scenario")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    unknown = set(args.scenarios) - set(TRIALS)
    if unknown:
        parser.error(f"unknown scenario: {', '.join(sorted(unknown))}")

    problem = BACKEND.preflight()
    if problem:
        log(f"error: {problem}")
        return 2

    seed = args.seed if args.seed is not None else int(time.time())
    ensure_clean_dirs()
    fs_type = subprocess.run(
        ["stat", "-f", "-c", "%T", str(BASE_DIR)],
        capture_output=True, text=True).stdout.strip()
    log(f"seed={seed} filesystem={fs_type} capturer={BACKEND.capture_bin}")

    failed = []
    for scenario in args.scenarios or DEFAULT_SCENARIOS:
        trials = args.trials or TRIALS[scenario]
        started = time.time()
        log(f"[{scenario}] {trials} trials")
        problems = run_scenario(scenario, trials, seed)
        for line in problems:
            log(f"  FAIL: {line}")
        if problems:
            failed.append(scenario)
        log(f"  {'FAIL' if problems else 'PASS'} in {time.time() - started:.1f}s")
    log(f"RESULT: {'FAIL: ' + ', '.join(failed) if failed else 'PASS'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
