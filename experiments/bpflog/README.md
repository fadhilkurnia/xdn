# bpflog: eBPF state-diff recorder

`bpflog` captures filesystem mutations under one directory tree;
`bpflog-apply` replays a captured `VFS1` batch under a target tree.

## Build

Requires kernel BTF, Clang/LLVM with the BPF target, libelf, zlib,
libzstd, and git.

```bash
make
```

libbpf and bpftool are cloned into `.deps/` on the first build, pinned to one
libbpf-bootstrap commit (`LIBBPF_BOOTSTRAP_COMMIT` in the Makefile), so that
first build needs network access. They are build-time only; the binaries link
libbpf statically. `make clean` keeps them, `make distclean` removes them.

## Standalone mode

Start the capturer, then stop it with `SIGINT` or `SIGTERM` to write the batch:

```bash
sudo ./bpflog <target_dir> [output.sd]
./bpflog-apply <output.sd> <backup_dir>
```

## Socket mode

Start the capturer and stop it with `SIGINT` or `SIGTERM`:

```bash
sudo ./bpflog --socket <socket_path> <target_dir>
```

The client sends the byte `g` and reads an eight-byte little-endian length
followed by the batch, which also clears it; length `0` means no mutations and
`UINT64_MAX` means capture failed. After a failure the capturer exits, because
the changes it missed cannot be recovered.

The byte `c` discards the pending mutations and is answered with length `0`. Use
it when the backups get the current files some other way. Reading a batch with `g`
and ignoring it is not enough, because later batches only hold what changed since.

## Smaller batches

- **Pruning.** Changes to a file are dropped if a later unlink in the same batch
  removes its last name. If the batch also creates the file, nothing is left of
  it. This keeps SQLite's rollback journals out of the batches. A rename or a
  hard link ends the search, because older changes may be visible under the other
  name. `--no-prune` turns it off.
- **Diffing.** A `WRITE` only holds the bytes that differ from what earlier
  batches carried. The hooks do not see what a write replaces, so the capturer
  keeps the content of recent writes in a cache of 64 MiB. The first write to a
  page is sent in full. `--diff-cache BYTES` changes the size and `0` turns it
  off.
- **Compression.** `--compress` sends a batch as a zstd frame if that is smaller.
  It is off by default. `bpflog-apply` recognizes both forms.

Average size of the batch after a SQLite transaction that updates one row of
about 200 bytes (`journal_mode` as given, 200 transactions):

| Flags                             | `delete` | `wal`    |
|-----------------------------------|----------|----------|
| `--no-prune --diff-cache 0`       | 17,352 B | 12,560 B |
| `--diff-cache 0`                  |  8,320 B | 12,560 B |
| none                              |    353 B |  4,544 B |
| `--compress`                      |    254 B |  4,217 B |

## What is captured

Creation, content, size, mode, and owner of regular files; directories; symbolic
links; hard links; renames; and deletions. Content written with `write(2)` and
its variants and with Linux AIO is recorded as it is written. For io_uring,
`copy_file_range(2)`, reflinks, `splice(2)`, `sendfile(2)`, and shared mappings,
the capturer records which range changed and reads the bytes from the file at the
end of the capture.

A store through a shared mapping is captured once it is synced with `msync(2)` or
`fsync(2)`. A store that the application never synced is captured only after the
kernel has flushed it, so a capture can miss it. A plain `write(2)` to a mapped
file needs no sync. `--mmap-snapshot` also captures unsynced stores, but then
every capture flushes the mapped files and waits for the disk.

The capture fails, instead of leaving something out, for:

- a directory that is moved into or out of the tree,
- `RENAME_EXCHANGE` and `RENAME_WHITEOUT`,
- `fallocate(2)` modes that shift data,
- a change through a file descriptor whose file lost every name known here,
- events that the kernel skipped. With full or lazy preemption (the only choices
  since Linux 7.0), the kernel may switch threads inside one of the recorder's
  programs, and then skips that program for other threads on the same CPU. The
  kernel counts this for the whole machine, so a write by an unrelated process
  can also fail the capture. The recorder can't prevent it and prints a warning
  when it starts. Prefer a kernel with voluntary preemption
  (`preempt=voluntary`, the default of Ubuntu's 6.8 kernel).

Not captured, and not reported:

- extended attributes, ACLs, and timestamps,
- sockets, FIFOs, and device files,
- a change made through a hard link outside the tree,
- stores through a shared mapping that are not synced yet (see above), or that are
  on a filesystem without writeback, such as tmpfs,
- io_uring, `splice`, `sendfile`, and `copy_file_range` on filesystems other than
  ext4, XFS, and F2FS.
