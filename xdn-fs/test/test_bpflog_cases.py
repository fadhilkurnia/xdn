#!/usr/bin/env python3
"""Regression cases for bpflog.

The recorder only sees the kernel functions it hooks, so each way of changing a
file needs its own case. Run it as root:
  CAPTURE_BACKEND=bpflog ./xdn-fs/test/test_bpflog_cases.py
  CAPTURE_BACKEND=bpflog ./xdn-fs/test/test_bpflog_cases.py uring   # by name

A change that the recorder cannot replay must fail the capture. It must never
be left out of a batch that is reported as complete.
"""

import ctypes
import fcntl
import mmap
import os
import re
import socket
import stat
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fuzz_differential import (  # noqa: E402
    APPLY_DIR, BACKEND, BASE_DIR, MOUNT_DIR, CaptureFailed, SCRIPT_DIR, log,
)
from test_capture_cases import (  # noqa: E402
    ExpectedFailure, PAGE, expect, finish, put, replicate, run_cases, select_cases,
)

A = MOUNT_DIR
C = APPLY_DIR
LIBC = ctypes.CDLL(None, use_errno=True)
HELPER = None  # built by main()


def helper(*args):
    result = subprocess.run([HELPER, *map(str, args)], capture_output=True,
                            text=True)
    if result.returncode == 77:
        log("  io_uring is disabled here, skipped")
        return False
    assert result.returncode == 0, result.stderr
    return True


def owner(path):
    st = os.lstat(path)
    return st.st_uid, st.st_gid


def expect_failed_capture():
    """The capture must be reported as failed. The recorder then exits, so this
    also ends the case."""
    try:
        replicate()
    except (CaptureFailed, OSError):
        raise ExpectedFailure from None
    raise AssertionError("an unsupported change was reported as captured")


def replicate_unless_skipped():
    """Replicate, or end the case if the kernel skipped events. Kernels with full
    or lazy preemption do that when threads compete for a CPU. The recorder can't
    prevent it, but it has to report it."""
    try:
        replicate()
    except CaptureFailed:
        text = (BASE_DIR / "fuselog.log").read_text(errors="replace")
        if re.search(r"skipped_runs=[1-9]", text):
            log("  the kernel skipped events, and the capture reported it")
            raise ExpectedFailure from None
        raise


def outside(name, data):
    """A file next to the captured tree, on the same filesystem."""
    path = BASE_DIR / name
    path.write_bytes(data)
    return path


# ---- metadata ----

def case_chmod():
    put(A / "f", b"x", mode=0o644)
    os.mkdir(A / "d")
    replicate()
    os.chmod(A / "f", 0o4711)
    os.chmod(A / "d", 0o700)


def case_chown():
    put(A / "f", b"x")
    os.mkdir(A / "d")
    os.symlink("nowhere", A / "s")
    replicate()
    for name in ("f", "d", "s"):
        os.chown(A / name, 1234, 5678, follow_symlinks=False)
    replicate()
    for name in ("f", "d", "s"):
        assert owner(C / name) == (1234, 5678), (name, owner(C / name))


def case_owner_of_new_files():
    """A service that does not run as root must own its files on a backup."""
    os.chmod(BASE_DIR, 0o755)
    os.chown(A, 1234, 5678)
    os.setegid(5678)
    os.seteuid(1234)
    try:
        put(A / "f", b"x", mode=0o600)
        os.mkdir(A / "d", 0o700)
        os.symlink("nowhere", A / "s")
    finally:
        os.seteuid(0)
        os.setegid(0)
    replicate()
    for name in ("f", "d", "s"):
        assert owner(C / name) == (1234, 5678), (name, owner(C / name))


def case_root_directory_metadata():
    os.chown(A, 1234, 5678)
    os.chmod(A, 0o750)
    replicate()
    assert owner(C) == (1234, 5678), owner(C)
    assert stat.S_IMODE(os.stat(C).st_mode) == 0o750


# ---- names ----

def case_symlink():
    os.symlink("t" * 1000, A / "s")
    os.symlink("a", A / "gone")
    os.unlink(A / "gone")


def case_mknod_regular_file():
    os.mknod(A / "f", stat.S_IFREG | 0o600)


def case_link_shares_content():
    put(A / "f", b"old")
    replicate()
    os.link(A / "f", A / "g")
    replicate()
    put(A / "g", b"new")
    replicate()
    assert os.stat(C / "f").st_ino == os.stat(C / "g").st_ino
    expect(C / "f", b"new")


def case_link_from_outside():
    path = outside("outside", b"content")
    os.link(path, A / "f")
    os.unlink(path)


def case_write_after_unlinking_one_link():
    """The file is still reachable as g, but not under the name it was opened
    with, so the write must not recreate f."""
    put(A / "f", b"old")
    os.link(A / "f", A / "g")
    replicate()
    fd = os.open(A / "f", os.O_WRONLY)
    os.unlink(A / "f")
    os.write(fd, b"new")
    os.fchmod(fd, 0o600)
    os.close(fd)
    replicate()
    expect(C / "g", b"new")


def case_write_after_moving_the_other_link():
    os.mkdir(A / "d")
    put(A / "f", b"old")
    os.link(A / "f", A / "d" / "g")
    os.link(A / "f", A / "d" / "h")
    replicate()
    fd = os.open(A / "f", os.O_WRONLY)
    os.unlink(A / "f")
    os.rename(A / "d", A / "e")
    os.rename(A / "e" / "g", A / "g")
    os.unlink(A / "e" / "h")
    os.write(fd, b"new")
    os.close(fd)
    replicate()
    expect(C / "g", b"new")


def case_write_to_a_file_moved_out_by_link():
    """The only name left is outside the tree, so the write is not part of it.
    The recorder cannot tell that from a name it does not know."""
    put(A / "f", b"old")
    replicate()
    fd = os.open(A / "f", os.O_WRONLY)
    os.link(A / "f", BASE_DIR / "outside")
    os.unlink(A / "f")
    os.write(fd, b"new")
    os.close(fd)
    os.unlink(BASE_DIR / "outside")
    expect_failed_capture()


def link_fd(fd, path):
    """linkat(AT_SYMLINK_FOLLOW), which gives an O_TMPFILE file a name."""
    assert LIBC.linkat(-100, b"/proc/self/fd/%d" % fd, -100, bytes(path),
                       0x400) == 0, os.strerror(ctypes.get_errno())


def case_tmpfile_linked_later():
    fd = os.open(A, os.O_TMPFILE | os.O_RDWR, 0o640)
    os.write(fd, b"content" * 1000)
    link_fd(fd, A / "f")
    os.close(fd)
    expect(A / "f", b"content" * 1000)


def case_tmpfile_written_after_link():
    fd = os.open(A, os.O_TMPFILE | os.O_RDWR, 0o640)
    link_fd(fd, A / "f")
    os.write(fd, b"content")
    os.close(fd)
    replicate()
    expect(C / "f", b"content")


def case_rename_file_into_tree():
    put(A / "f", b"a longer old content")
    replicate()
    os.rename(outside("outside", b"new"), A / "f")
    expect(A / "f", b"new")


def case_replace_file_after_splice():
    """The spliced bytes were in a file that no longer exists."""
    put(A / "f", b"old")
    r, w = os.pipe()
    os.write(w, b"p" * 100)
    fd = os.open(A / "f", os.O_WRONLY)
    os.splice(r, fd, 100)
    os.close(fd)
    put(A / "g", b"new")
    os.rename(A / "g", A / "f")
    expect(A / "f", b"new")


def case_rename_one_link_over_the_other():
    put(A / "f", b"x")
    os.link(A / "f", A / "g")
    os.rename(A / "f", A / "g")
    put(A / "g", b"y")
    assert (A / "f").exists()


def case_rename_exchange():
    put(A / "f", b"f")
    put(A / "g", b"g")
    replicate()
    assert LIBC.renameat2(-100, bytes(A / "f"), -100, bytes(A / "g"), 2) == 0
    expect_failed_capture()


def case_socket_files_are_ignored():
    """Databases keep Unix sockets next to their data. They hold no state."""
    s = socket.socket(socket.AF_UNIX)
    s.bind(str(A / "sock"))
    s.close()
    os.chmod(A / "sock", 0o777)
    put(A / "f", b"x")
    os.unlink(A / "sock")


# ---- data that does not come from write(2) ----

DATA = b"0123456789abcdef" * 5000


def case_large_sequential_write():
    """More than replay accepts in one record."""
    piece = os.urandom(3 << 20)
    fd = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    for _ in range(8):
        os.write(fd, piece)
    os.close(fd)


def case_many_threads_in_pwritev():
    """More blocked calls than a kretprobe has instances for."""
    fd = os.open(A / "f", os.O_WRONLY | os.O_CREAT)

    def work(i):
        for k in range(20):
            os.pwritev(fd, [bytes([i]) * 700, bytes([k]) * 300],
                       (i * 20 + k) * 1000)
            os.fsync(fd)
    threads = [threading.Thread(target=work, args=(i,)) for i in range(32)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    os.close(fd)
    replicate_unless_skipped()


def case_threads_on_one_cpu():
    """The kernel can switch between threads while a BPF program copies the
    bytes of a write, so programs on one CPU must not share a buffer."""
    size = 1 << 20

    def write(i):
        os.sched_setaffinity(0, {0})
        fd = os.open(A / f"f{i}", os.O_WRONLY | os.O_CREAT, 0o644)
        for n in range(8):
            os.pwrite(fd, bytes([65 + i]) * size, n * size)
        os.close(fd)

    threads = [threading.Thread(target=write, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    replicate_unless_skipped()
    for i in range(8):
        expect(C / f"f{i}", bytes([65 + i]) * (8 * size))


def case_copy_file_range():
    put(A / "src", DATA)
    src = os.open(A / "src", os.O_RDONLY)
    dst = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    done = 0
    while done < len(DATA):
        done += os.copy_file_range(src, dst, len(DATA) - done)
    os.close(src)
    os.close(dst)
    expect(A / "f", DATA)


def case_reflink():
    put(A / "src", DATA)
    src = os.open(A / "src", os.O_RDONLY)
    dst = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    try:
        fcntl.ioctl(dst, 0x40049409, src)  # FICLONE
        expect(A / "f", DATA)
    except OSError as e:
        log(f"  no reflinks on this filesystem ({e}), skipped")
    finally:
        os.close(src)
        os.close(dst)


def case_sendfile():
    src = os.open(outside("outside", DATA), os.O_RDONLY)
    dst = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    done = 0
    while done < len(DATA):
        done += os.sendfile(dst, src, done, len(DATA) - done)
    os.close(src)
    os.close(dst)
    expect(A / "f", DATA)


def case_splice_then_overwrite():
    r, w = os.pipe()
    os.write(w, b"p" * PAGE)
    dst = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    os.splice(r, dst, PAGE)
    os.pwrite(dst, b"over", 10)
    os.rename(A / "f", A / "g")
    os.close(dst)
    expect(A / "g", b"p" * 10 + b"over" + b"p" * (PAGE - 14))


def case_splice_then_delete():
    r, w = os.pipe()
    os.write(w, b"p" * PAGE)
    dst = os.open(A / "f", os.O_WRONLY | os.O_CREAT)
    os.splice(r, dst, PAGE)
    os.close(dst)
    os.unlink(A / "f")


def case_uring_buffered():
    put(A / "f", b"0" * 2 * PAGE)
    replicate()
    if helper("uring", A / "f"):
        expect(A / "f", b"0" * 4096 + b"U" * 4096)


def case_uring_direct():
    put(A / "f", b"0" * 2 * PAGE)
    os.sync()
    replicate()
    if helper("uring", A / "f", "direct"):
        expect(A / "f", b"0" * 4096 + b"U" * 4096)


def case_direct_write():
    buf = mmap.mmap(-1, 8192)
    buf.write(b"D" * 8192)
    fd = os.open(A / "f", os.O_WRONLY | os.O_CREAT | os.O_DIRECT)
    os.write(fd, buf)
    os.close(fd)
    expect(A / "f", b"D" * 8192)


def case_aio_iocb_reused_after_deleted_file():
    """InnoDB reuses its iocbs, also after a write to a deleted file."""
    for _ in range(3):
        helper("aio-unlinked", A / "f")
        replicate()
    expect(A / "f", b"K" * 4096)


REUSED = b"".join(bytes([ord("a") + i % 16]) * 4096 for i in range(200))


def case_aio_buffer_reused_at_completion():
    """A buffered write completes before io_submit() returns. By the time the
    recorder reads the buffer, another thread may have filled it again."""
    helper("aio-reuse", A / "f")
    replicate()
    expect(C / "f", REUSED)


def case_aio_buffer_reused_at_direct_completion():
    helper("aio-reuse", A / "f", "direct")
    replicate()
    expect(C / "f", REUSED)


# ---- shared mmap ----

def case_mmap_file_renamed():
    os.mkdir(A / "d")
    put(A / "d" / "f", b"0" * PAGE)
    fd = os.open(A / "d" / "f", os.O_RDWR)
    m = mmap.mmap(fd, PAGE)
    os.rename(A / "d" / "f", A / "d" / "g")
    os.rename(A / "d", A / "e")
    replicate()
    m[0:4] = b"MMAP"
    replicate()
    expect(C / "e" / "g", b"MMAP" + b"0" * (PAGE - 4))
    m.close()
    os.close(fd)


def case_mmap_made_writable_later():
    put(A / "f", b"0" * PAGE)
    replicate()
    fd = os.open(A / "f", os.O_RDWR)
    m = mmap.mmap(fd, PAGE, prot=mmap.PROT_READ)
    mprotect_and_store(m, mmap.PROT_READ | mmap.PROT_WRITE)
    os.close(fd)
    expect(A / "f", b"MPRO" + b"0" * (PAGE - 4))


# ---- shared mmap without --mmap-snapshot ----

def map_file(size=2 * PAGE):
    put(A / "f", b"0" * size)
    replicate()
    fd = os.open(A / "f", os.O_RDWR)
    return fd, mmap.mmap(fd, size)


def case_synced_msync():
    fd, m = map_file()
    for i in range(3):  # a page is captured again after every sync
        m[0:4] = b"%04d" % i
        m[PAGE:PAGE + 4] = b"%04d" % i
        m.flush()
        replicate()
        page = b"%04d" % i + b"0" * (PAGE - 4)
        expect(C / "f", page + page)
    m.close()
    os.close(fd)


def case_synced_fsync():
    fd, m = map_file()
    for i, sync in enumerate((os.fsync, os.fdatasync)):
        m[0:4] = b"%04d" % i
        sync(fd)
        replicate()
        expect(C / "f", b"%04d" % i + b"0" * (2 * PAGE - 4))
    m.close()
    os.close(fd)


def case_synced_plain_write():
    """A write() to a mapped file is captured without a sync."""
    fd, m = map_file()
    os.pwrite(fd, b"WRITE", 100)
    replicate()
    expect(C / "f", b"0" * 100 + b"WRITE" + b"0" * (2 * PAGE - 105))
    m[0:4] = b"MMAP"  # not synced, on the page of the next write
    os.pwrite(fd, b"AGAIN", 200)
    replicate()
    assert (C / "f").read_bytes()[200:205] == b"AGAIN"
    m.flush()
    m.close()
    os.close(fd)


def case_synced_inode_reused():
    """A new file outside the tree gets the inode of a deleted mapped file. Its
    changes are none of our business."""
    for deletion in ("unlink", "rename"):
        fd, m = map_file()
        m[0:4] = b"MMAP"
        m.flush()
        ino = os.fstat(fd).st_ino
        m.close()
        os.close(fd)
        if deletion == "unlink":
            os.unlink(A / "f")
        else:
            put(A / "g", b"new")
            os.rename(A / "g", A / "f")
        for i in range(50):
            path = outside(f"o{deletion}{i}", b"x" * PAGE)
            if path.stat().st_ino == ino:
                break
        else:
            log("  the inode number was not reused, skipped")
            continue
        with open(path, "r+b") as f:
            f.write(b"y")
            f.flush()
            os.fsync(f.fileno())
        replicate()


def mprotect_and_store(m, prot):
    """mprotect a mapping, then store through it."""
    class Buffer(ctypes.Structure):
        _fields_ = [("buf", ctypes.c_void_p), ("obj", ctypes.py_object),
                    ("len", ctypes.c_ssize_t), ("itemsize", ctypes.c_ssize_t),
                    ("readonly", ctypes.c_int), ("ndim", ctypes.c_int),
                    ("format", ctypes.c_char_p), ("shape", ctypes.c_void_p),
                    ("strides", ctypes.c_void_p),
                    ("suboffsets", ctypes.c_void_p),
                    ("internal", ctypes.c_void_p)]
    view = Buffer()
    ctypes.pythonapi.PyObject_GetBuffer(ctypes.py_object(m),
                                        ctypes.byref(view), 0)
    assert LIBC.mprotect(ctypes.c_void_p(view.buf), len(m), prot) == 0
    ctypes.memmove(view.buf, b"MPRO", 4)


def main():
    global HELPER
    if BACKEND.name != "bpflog":
        log("error: run with CAPTURE_BACKEND=bpflog")
        return 2
    problem = BACKEND.preflight()
    if problem:
        log(f"error: {problem}")
        return 2
    with tempfile.TemporaryDirectory() as tmp:
        HELPER = os.path.join(tmp, "helper")
        subprocess.run(["cc", "-O2", "-Wall", "-pthread", "-o", HELPER,
                        str(SCRIPT_DIR / "bpflog_cases_helper.c")], check=True)
        cases = select_cases(globals())
        failed = 0
        for case in cases:
            os.environ["BPFLOG_MMAP_SNAPSHOT"] = (
                "0" if case[0].startswith("synced_") else "1")
            failed += run_cases([case])
        return finish(len(cases), failed)


if __name__ == "__main__":
    sys.exit(main())
