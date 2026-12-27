#!/usr/bin/env python3
"""Regression cases for changes that a recorder once failed to capture.

fuzz_differential.py harvests once, at the end of a run. These cases harvest
the way XDN does, many times over the life of a file, and replay each batch
onto the same directory. Every case checks tree(A) == tree(C) after its last
harvest, and the content of A against what the application wrote.

With the fuselog backend, every case runs with FUSELOG_WRITEBACK_CACHE off and
on. test_bpflog_cases.py holds the cases that only concern bpflog.

Run:
  ./xdn-fs/test/test_capture_cases.py
  ./xdn-fs/test/test_capture_cases.py mmap        # only cases matching "mmap"
  FUSELOG_BIN=bin/fusenode ./xdn-fs/test/test_capture_cases.py
  CAPTURE_BACKEND=bpflog ./xdn-fs/test/test_capture_cases.py      # as root
"""

import mmap
import os
import random
import shutil
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fuzz_differential import (  # noqa: E402
    APPLY_DIR, BACKEND, BASE_DIR, MOUNT_DIR, STATEDIFF_FILE,
    apply_op, compare_trees, ensure_clean_dirs, harvest_statediff, log,
    op_summary, pick_op, run_apply, snapshot_tree, start_fuselog,
    stop_fuselog, tail_file, update_state,
)

A = MOUNT_DIR
PAGE = mmap.PAGESIZE


def replicate():
    """Harvest one batch and replay it onto the backup directory."""
    payload = harvest_statediff()
    if not payload:
        return
    STATEDIFF_FILE.write_bytes(payload)
    result = run_apply()
    # fuselog-apply can report an error and still exit with 0.
    if result.returncode != 0 or "error:" in result.stdout:
        raise AssertionError(f"apply failed (rc={result.returncode}): "
                             f"{result.stdout[-2000:]}{result.stderr[-500:]}")


def put(path, data, flags=os.O_WRONLY | os.O_CREAT, mode=0o644):
    fd = os.open(path, flags, mode)
    try:
        if data:
            os.write(fd, data)
    finally:
        os.close(fd)


def expect(path, data):
    got = path.read_bytes()
    assert got == data, (f"{path.name} on the primary is {got[:32]!r} "
                         f"({len(got)} bytes), expected {data[:32]!r} "
                         f"({len(data)} bytes)")


# ---- open(O_TRUNC) ----

def case_trunc_open_shorter_content():
    put(A / "f", b"x" * 100)
    replicate()
    put(A / "f", b"short", os.O_WRONLY | os.O_TRUNC)
    expect(A / "f", b"short")


def case_trunc_open_without_write():
    put(A / "f", b"x" * 100)
    replicate()
    put(A / "f", b"", os.O_WRONLY | os.O_TRUNC)
    expect(A / "f", b"")


def case_trunc_open_same_batch():
    put(A / "f", b"x" * 100)
    put(A / "f", b"short", os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
    expect(A / "f", b"short")


# ---- a write that overlaps the end of the file ----

def case_extending_write_over_old_end():
    put(A / "f", b"-aaa")
    replicate()
    fd = os.open(A / "f", os.O_WRONLY)
    # The last old byte does not change.
    os.pwrite(fd, b"bbaCCCC", 1)
    os.close(fd)
    expect(A / "f", b"-bbaCCCC")


# ---- unlink, then recreate ----

def case_recreate_existing_file():
    put(A / "f", b"old content", mode=0o644)
    replicate()
    os.unlink(A / "f")
    put(A / "f", b"new", mode=0o600)
    expect(A / "f", b"new")


def case_recreate_many_times():
    put(A / "f", b"old content")
    replicate()
    for i in range(5):
        os.unlink(A / "f")
        put(A / "f", b"v%d" % i)
    expect(A / "f", b"v4")


def case_recreate_then_delete():
    put(A / "f", b"old content")
    replicate()
    os.unlink(A / "f")
    put(A / "f", b"new")
    os.unlink(A / "f")
    assert not (A / "f").exists()


def case_recreate_as_directory():
    put(A / "f", b"old content")
    replicate()
    os.unlink(A / "f")
    os.mkdir(A / "f")
    os.chmod(A / "f", 0o700)


# ---- deletions that must not hide older changes ----

def case_unlink_one_of_two_links():
    put(A / "f", b"old")
    os.link(A / "f", A / "g")
    replicate()
    put(A / "f", b"new")
    os.unlink(A / "f")
    expect(A / "g", b"new")


def case_unlink_open_file_with_other_link():
    put(A / "f", b"old")
    os.link(A / "f", A / "g")
    replicate()
    fd = os.open(A / "f", os.O_WRONLY)
    os.write(fd, b"new")
    os.fsync(fd)
    os.unlink(A / "f")
    os.close(fd)
    expect(A / "g", b"new")


def case_unlink_one_link_then_reuse_its_name():
    put(A / "f", b"old")
    os.link(A / "f", A / "g")
    replicate()
    put(A / "f", b"new")
    os.unlink(A / "f")
    put(A / "f", b"temporary")
    os.unlink(A / "f")
    expect(A / "g", b"new")


def case_unlink_all_links():
    put(A / "f", b"old content")
    os.link(A / "f", A / "g")
    os.truncate(A / "g", 3)
    os.unlink(A / "g")
    os.unlink(A / "f")
    put(A / "after", b"applied")


def case_unlink_old_path_after_directory_rename():
    os.mkdir(A / "d")
    put(A / "d" / "f", b"old")
    replicate()
    put(A / "d" / "f", b"new")
    os.rename(A / "d", A / "e")
    os.mkdir(A / "d")
    put(A / "d" / "f", b"temporary")
    os.unlink(A / "d" / "f")
    expect(A / "e" / "f", b"new")


# ---- stores through a shared mmap ----

def case_mmap_msync():
    put(A / "f", b"0" * 2 * PAGE)
    replicate()
    fd = os.open(A / "f", os.O_RDWR)
    m = mmap.mmap(fd, 2 * PAGE)
    m[0:4] = b"MMAP"
    m.flush()
    replicate()  # still mapped and open
    assert not compare_trees("A", snapshot_tree(A), "C",
                             snapshot_tree(APPLY_DIR))
    m[PAGE:PAGE + 4] = b"MMAP"
    m.flush()
    m.close()
    os.close(fd)
    page = b"MMAP" + b"0" * (PAGE - 4)
    expect(A / "f", page + page)


def case_mmap_close_without_msync():
    put(A / "f", b"0" * PAGE)
    replicate()
    fd = os.open(A / "f", os.O_RDWR)
    m = mmap.mmap(fd, PAGE)
    os.close(fd)
    m[0:4] = b"MMAP"
    m.close()
    expect(A / "f", b"MMAP" + b"0" * (PAGE - 4))


def case_mmap_append_handle():
    fd = os.open(A / "f", os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
    os.write(fd, b"0" * PAGE)
    m = mmap.mmap(fd, PAGE)
    m[0:4] = b"MMAP"
    m.flush()
    os.write(fd, b"tail")
    m.close()
    os.close(fd)
    expect(A / "f", b"MMAP" + b"0" * (PAGE - 4) + b"tail")


# ---- whole workloads ----

def case_sqlite_batch_inside_transaction():
    """Every batch after the first holds the end of one transaction and half of
    the next, so it deletes one rollback journal and creates another. Without
    the new journal the backup cannot roll the half-written transaction back."""
    db = sqlite3.connect(A / "s.db", isolation_level=None)
    db.execute("pragma journal_mode=delete")
    db.execute("pragma synchronous=full")
    db.execute("pragma cache_size=10")  # spill pages before the commit
    db.execute("create table t(k integer primary key, v int, p blob)")
    db.execute("begin")
    for k in range(300):
        db.execute("insert into t values(?, 0, randomblob(900))", (k,))
    for v in range(4):
        # Commit version v, then write half of version v + 1.
        db.execute("commit")
        db.execute("begin")
        db.execute("update t set v=?, p=randomblob(900)", (v + 1,))
        replicate()
        assert (A / "s.db-journal").exists()
        # Recover a copy: opening the backup itself would change it.
        copy = BASE_DIR / "recovered"
        shutil.rmtree(copy, ignore_errors=True)
        shutil.copytree(APPLY_DIR, copy)
        backup = sqlite3.connect(copy / "s.db")
        integrity = backup.execute("pragma integrity_check").fetchone()[0]
        rows = backup.execute(
            "select v, count(*) from t group by v").fetchall()
        backup.close()
        assert integrity == "ok", f"backup is corrupt: {integrity[:200]}"
        assert rows == [(v, 300)], f"backup has {rows}, expected v={v}"
    db.execute("commit")
    db.close()


def case_random_ops_small_batches():
    """fuzz_differential's random ops, harvested every few ops."""
    writeback = os.environ.get("FUSELOG_WRITEBACK_CACHE") == "1"
    if writeback:
        # Known limitation of fuselog (see fuselog_init): with the writeback
        # cache, the kernel caches each name of a hard-linked file separately.
        os.environ["FUZZ_NO_HARDLINK"] = "1"
    rng = random.Random(7)
    entries = {}
    recent = []
    for i in range(1500):
        op = pick_op(rng, entries)
        if op is None:
            continue
        apply_op(op, A)
        update_state(op, entries)
        recent.append(op_summary(op))
        if rng.random() < 0.15:
            if writeback:
                os.sync()
            replicate()
            # Compare the backing data only now and then: it is slow.
            if rng.random() < 0.2:
                diffs = compare_trees("A", snapshot_tree(A), "C",
                                      snapshot_tree(APPLY_DIR))
                assert not diffs, (f"after op {i}:\n" + "\n".join(diffs[:5]) +
                                   "\nlast ops:\n" + "\n".join(recent[-15:]))
                recent.clear()


class ExpectedFailure(Exception):
    """Raised by a case whose capture had to fail, and did."""


def run_case(case):
    ensure_clean_dirs()
    proc = start_fuselog()
    try:
        try:
            case()
        except ExpectedFailure:
            return
        os.sync()
        replicate()
        diffs = compare_trees("A", snapshot_tree(A), "C",
                              snapshot_tree(APPLY_DIR))
        assert not diffs, "backup differs:\n" + "\n".join(diffs[:10])
    finally:
        os.environ.pop("FUZZ_NO_HARDLINK", None)
        stop_fuselog(proc)


def run_cases(cases, label=""):
    """Run (name, function) pairs and return how many failed."""
    failed = 0
    for name, fn in cases:
        start = time.time()
        try:
            run_case(fn)
            verdict = "PASS"
        except Exception as e:  # report every case, not only the first
            failed += 1
            verdict = f"FAIL\n{type(e).__name__}: {e}"
            if not isinstance(e, AssertionError):
                verdict += "\n" + tail_file(BASE_DIR / "fuselog.log", 1500)
        log(f"{label}{name} ({time.time() - start:.1f}s): {verdict}")
    return failed


def select_cases(namespace):
    """The case_* functions of a module whose name contains an argument."""
    wanted = sys.argv[1:] or [""]
    return [(name[len("case_"):], fn) for name, fn in namespace.items()
            if name.startswith("case_") and any(w in name for w in wanted)]


def finish(total, failed):
    shutil.rmtree(BASE_DIR, ignore_errors=True)
    log(f"{total - failed} passed, {failed} failed")
    return 1 if failed or not total else 0


def main():
    problem = BACKEND.preflight()
    if problem:
        log(f"error: {problem}")
        return 2
    cases = select_cases(globals())
    if BACKEND.name != "fuselog":
        return finish(len(cases), run_cases(cases))
    failed = 0
    for writeback in ("0", "1"):
        os.environ["FUSELOG_WRITEBACK_CACHE"] = writeback
        failed += run_cases(cases, f"writeback={writeback} ")
    return finish(2 * len(cases), failed)


if __name__ == "__main__":
    sys.exit(main())
