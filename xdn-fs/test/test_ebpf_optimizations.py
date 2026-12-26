#!/usr/bin/env python3
"""Checks that the eBPF recorder's optimizations take effect and are safe.

Coalescing, pruning, and compression must make batches smaller without changing
what a backup ends up with. Every case therefore looks at the records of a batch
and also compares the trees. Run it as root:
  CAPTURE_BACKEND=ebpf ./xdn-fs/test/test_ebpf_optimizations.py
  CAPTURE_BACKEND=ebpf ./xdn-fs/test/test_ebpf_optimizations.py prune  # by name
"""

import ctypes
import mmap
import os
import socket
import sqlite3
import struct
import sys
from collections import namedtuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fuzz_differential import (  # noqa: E402
    APPLY_DIR, BACKEND, MOUNT_DIR, SOCKET_PATH, STATEDIFF_FILE,
    compare_trees, harvest_statediff, log, run_apply, snapshot_tree,
)
from test_capture_cases import (  # noqa: E402
    PAGE, expect, finish, put, run_cases, select_cases,
)

A = MOUNT_DIR
C = APPLY_DIR
LIBC = ctypes.CDLL(None, use_errno=True)
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
OPS = {1: "CREATE", 2: "WRITE", 3: "TRUNCATE", 4: "UNLINK", 5: "RENAME",
       6: "MKDIR", 7: "RMDIR"}
HEADER = "<QIIQQIIII"

Record = namedtuple("Record", "op path offset size data")


def decode(payload):
    """The records of an uncompressed VFS1 batch."""
    if not payload:
        return []
    _, _, count, _ = struct.unpack_from("<IIQQ", payload)
    pos = 24
    records = []
    for _ in range(count):
        (_, op, _, offset, size, _, path_len, new_path_len,
         data_len) = struct.unpack_from(HEADER, payload, pos)
        pos += struct.calcsize(HEADER)
        path = payload[pos:pos + path_len].decode()
        pos += path_len + new_path_len
        records.append(Record(OPS.get(op, op), path, offset, size,
                              bytes(payload[pos:pos + data_len])))
        pos += data_len
    assert pos == len(payload)
    return records


def capture():
    """Harvest a batch, replay it, compare the trees, and return its bytes."""
    payload = harvest_statediff()
    if payload:
        STATEDIFF_FILE.write_bytes(payload)
        result = run_apply()
        assert result.returncode == 0, result.stderr[-1500:]
    diffs = compare_trees("A", snapshot_tree(A), "C", snapshot_tree(C))
    assert not diffs, "backup differs:\n" + "\n".join(diffs[:10])
    return payload


def records():
    return decode(capture())


def written(batch, path):
    return sum(len(r.data) for r in batch if r.op == "WRITE" and r.path == path)


def clear():
    """Send 'c', which discards what is pending."""
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(60)
        s.connect(str(SOCKET_PATH))
        s.sendall(b"c")
        assert s.recv(8, socket.MSG_WAITALL) == bytes(8)


# ---- pruning ----

def case_prune_temporary_file():
    put(A / "t", b"x" * 100000)
    os.chmod(A / "t", 0o600)
    os.truncate(A / "t", 10)
    os.unlink(A / "t")
    os.symlink("target", A / "s")
    os.unlink(A / "s")
    assert records() == []


def case_prune_older_file():
    put(A / "f", b"old")
    records()
    put(A / "f", b"x" * 100000)
    os.unlink(A / "f")
    assert [(r.op, r.path) for r in records()] == [("UNLINK", "f")]


def case_prune_keeps_recreated_file():
    put(A / "f", b"old")
    records()
    for i in range(4):
        os.unlink(A / "f")
        put(A / "f", b"v%d" % i)
    batch = records()
    assert [r.op for r in batch] == ["UNLINK", "CREATE", "WRITE"], batch
    expect(C / "f", b"v3")


def case_prune_many_reused_inodes():
    """ext4 gives the inode of a deleted file to the next one it creates."""
    for i in range(300):
        put(A / f"t{i}", b"%d" % i)
        if i % 3:
            os.unlink(A / f"t{i}")
    batch = records()
    assert {r.path for r in batch} == {f"t{i}" for i in range(0, 300, 3)}


def case_prune_stops_at_rename_and_link():
    put(A / "f", b"content")
    os.rename(A / "f", A / "g")
    os.unlink(A / "g")
    put(A / "h", b"content")
    os.link(A / "h", A / "i")
    os.unlink(A / "h")
    records()
    expect(C / "i", b"content")


def case_prune_sqlite_journals():
    """Each transaction creates a rollback journal and deletes it again."""
    db = sqlite3.connect(A / "s.db", isolation_level=None)
    db.execute("pragma journal_mode=delete")
    db.execute("create table t(k integer primary key, p blob)")
    records()
    for k in range(40):
        db.execute("insert into t values(?, randomblob(200))", (k,))
    batch = records()
    assert {r.path for r in batch} == {"s.db"}, {r.path for r in batch}
    db.close()
    copy = sqlite3.connect(C / "s.db")
    assert copy.execute("pragma integrity_check").fetchone()[0] == "ok"
    assert copy.execute("select count(*) from t").fetchone()[0] == 40
    copy.close()


# ---- coalescing ----

BLOCK = os.urandom(PAGE)


def pwrite(name, data, offset=0):
    fd = os.open(A / name, os.O_WRONLY | os.O_CREAT, 0o644)
    os.pwrite(fd, data, offset)
    os.close(fd)


def flipped(data, *positions):
    changed = bytearray(data)
    for i in positions:
        changed[i] ^= 0xff
    return bytes(changed)


def case_coalesce_small_changes():
    pwrite("f", BLOCK * 3)
    assert written(records(), "f") == 3 * PAGE
    pwrite("f", flipped(BLOCK * 3, 10, 5000, 12287))
    batch = records()
    assert len(batch) == 3 and written(batch, "f") <= 24, batch
    # Nothing changed since.
    pwrite("f", flipped(BLOCK * 3, 10, 5000, 12287))
    assert records() == []


def case_coalesce_within_one_batch():
    pwrite("f", BLOCK)
    pwrite("f", flipped(BLOCK, 7))
    pwrite("f", BLOCK)
    assert written(records(), "f") <= PAGE + 16


def case_coalesce_after_the_content_is_gone():
    """The same bytes again, but the backup no longer has them."""
    pwrite("f", BLOCK)
    records()
    os.truncate(A / "f", 100)
    os.truncate(A / "f", PAGE)
    pwrite("f", BLOCK)
    records()
    expect(C / "f", BLOCK)
    fd = os.open(A / "f", os.O_RDWR)
    # FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE
    assert LIBC.fallocate(fd, 3, ctypes.c_long(1000), ctypes.c_long(500)) == 0
    os.close(fd)
    pwrite("f", BLOCK)
    records()
    expect(C / "f", BLOCK)
    os.unlink(A / "f")
    pwrite("f", BLOCK)
    records()
    expect(C / "f", BLOCK)
    pwrite("g", flipped(BLOCK, 0))
    os.rename(A / "g", A / "f")
    pwrite("f", BLOCK)
    records()
    expect(C / "f", BLOCK)


def case_coalesce_mapped_page():
    pwrite("f", BLOCK)
    with open(A / "f", "r+b") as f:
        m = mmap.mmap(f.fileno(), PAGE)
        m[0] ^= 0xff
        records()
        m[100] ^= 0xff
        assert 0 < written(records(), "f") <= 16
        m.close()


def case_coalesce_restarts_after_clear():
    pwrite("f", BLOCK)
    records()
    pwrite("f", flipped(BLOCK, 5))
    clear()  # The backup keeps the old content, so it needs both changes.
    pwrite("f", BLOCK)
    assert written(records(), "f") == PAGE


def case_unsent_batch_is_kept():
    """The client goes away while the batch is being sent."""
    big = os.urandom(8 << 20)
    pwrite("big", big)
    pwrite("f", BLOCK)
    with socket.socket(socket.AF_UNIX) as s:
        s.connect(str(SOCKET_PATH))
        s.sendall(b"g")
        s.recv(8, socket.MSG_WAITALL)
    pwrite("f", BLOCK, PAGE)  # continues the last write of the kept batch
    pwrite("f", BLOCK, PAGE)
    pwrite("big", flipped(big, 1 << 20))
    batch = records()
    assert written(batch, "f") == 2 * PAGE, written(batch, "f")
    assert written(batch, "big") <= len(big) + 8
    pwrite("f", flipped(BLOCK, 0), PAGE)
    assert written(records(), "f") <= 8


# ---- compression ----

def case_compress():
    put(A / "f", b"compressible " * 10000)
    payload = capture()
    assert payload[:4] == ZSTD_MAGIC and len(payload) < 2000, len(payload)
    put(A / "g", os.urandom(1000))
    assert len(capture()) < 1200


def main():
    if BACKEND.name != "ebpf":
        log("error: run with CAPTURE_BACKEND=ebpf")
        return 2
    problem = BACKEND.preflight()
    if problem:
        log(f"error: {problem}")
        return 2
    flags = os.environ.get("EBPF_FLAGS", "")
    cases = select_cases(globals())
    failed = 0
    for case in cases:
        os.environ["EBPF_FLAGS"] = flags + (
            " --compress" if case[0] == "compress" else "")
        failed += run_cases([case])
    return finish(len(cases), failed)


if __name__ == "__main__":
    sys.exit(main())
