// SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause)
#ifndef STATEDIFF_VFS_H
#define STATEDIFF_VFS_H

#define STATEDIFF_VFS_NAME_LEN 256
// Staging buffers in addition to one for each CPU.
#define STATEDIFF_VFS_SPARE_SCRATCH 4
#define STATEDIFF_VFS_MAX_WRITE_DATA_LEN (4 * 1024 * 1024)

/*
 * This bounds a single vfs_write capture at 32 MiB and keeps the unrolled
 * return-probe path within the BPF verifier's instruction budget.
 */
#define STATEDIFF_VFS_MAX_WRITE_CHUNKS 8

/*
 * Ring buffer size, and the part of it that write reservations may not use. That
 * margin is for the events that do not reserve: create, rename, truncate, AIO.
 */
#define STATEDIFF_VFS_RING_SIZE (64 * 1024 * 1024)
#define STATEDIFF_VFS_RING_MARGIN (1024 * 1024)

// "VFS1" file signature.
#define STATEDIFF_VFS_MAGIC 0x31534656U
#define STATEDIFF_VFS_VERSION 1
#define STATEDIFF_VFS_DEFAULT_OUTPUT "statediff_vfs.sd"

/*
 * A socket client sends 'g' and receives a little-endian 64-bit length followed
 * by a VFS1 batch, or by a zstd frame that holds one if --compress is given.
 * Zero means no mutations and UINT64_MAX means capture failed.
 *
 * 'c' discards the pending mutations and answers with a zero length. Use it when
 * the backups get the current files some other way, such as rsync. Reading a
 * batch with 'g' and throwing it away is not the same: later batches may hold
 * only what changed since that one.
 */
#define STATEDIFF_VFS_SOCKET_GET 'g'
#define STATEDIFF_VFS_SOCKET_CLEAR 'c'
#define STATEDIFF_VFS_SOCKET_ERROR_SIZE (~0ULL)

#define SD_VFS_EVENT_F_TRUNCATED 0x0001
#define SD_VFS_ZERO_RANGE_F_KEEP_SIZE 0x0001

/*
 * Set on a TRUNCATE or ZERO_RANGE event sent before its fallocate has finished.
 * The event fixes the record's place in the batch, and a later FALLOC_COMMIT or
 * FALLOC_ABORT with the same cookie keeps or removes it. Never serialized.
 */
#define SD_VFS_EVENT_F_TENTATIVE 0x0002

enum statediff_vfs_op {
	SD_VFS_OP_INVALID = 0,
	SD_VFS_OP_CREATE = 1,
	SD_VFS_OP_WRITE = 2,
	SD_VFS_OP_TRUNCATE = 3,
	SD_VFS_OP_UNLINK = 4,
	SD_VFS_OP_RENAME = 5,
	SD_VFS_OP_MKDIR = 6,
	SD_VFS_OP_RMDIR = 7,

	// These operations are internal and are never serialized.
	SD_VFS_OP_MMAP = 8,
	SD_VFS_OP_WRITEBACK = 9,
	SD_VFS_OP_DIO_SUBMIT = 10,
	SD_VFS_OP_DIO_COMPLETE = 11,
	SD_VFS_OP_DIO_SUBMIT_DONE = 12,
	SD_VFS_OP_DIO_ABORT = 13,

	// This operation is serialized as a logical zero-filled range.
	SD_VFS_OP_ZERO_RANGE = 14,

	// Internal as well. These settle a SD_VFS_EVENT_F_TENTATIVE event.
	SD_VFS_OP_FALLOC_COMMIT = 15,
	SD_VFS_OP_FALLOC_ABORT = 16,

	// Serialized. LINK carries the existing name first, SYMLINK its target as
	// data, CHMOD a mode, and CHOWN an owner (see below).
	SD_VFS_OP_LINK = 17,
	SD_VFS_OP_SYMLINK = 18,
	SD_VFS_OP_CHMOD = 19,
	SD_VFS_OP_CHOWN = 20,

	/*
	 * Internal. Bytes that did not come from a buffer the BPF side can read
	 * (io_uring, splice, sendfile, copy_file_range, reflink), and a whole
	 * file that got a name in the tree without ever being captured. The
	 * recorder reads both back from the file.
	 */
	SD_VFS_OP_READBACK = 21,
	SD_VFS_OP_IMPORT = 22,

	// Internal. Forget what DIO_SUBMIT staged. A READBACK covers it.
	SD_VFS_OP_DIO_DROP = 23,
};

/*
 * CREATE, MKDIR, SYMLINK, and CHOWN records carry the uid in `offset` and the
 * gid in `size`, fields that these operations do not use otherwise.
 */

/*
 * Never serialized. LAST_LINK on an UNLINK event says that the file has no other
 * name left, and on a RENAME event that this holds for the file it replaced.
 * FOREIGN on a RENAME event says that the file came from outside the tree.
 * NAME_GONE says that the file lost the name in the event but has another. The
 * low bits of a RENAME are the flags of renameat2(2).
 */
#define SD_VFS_EVENT_F_NAME_GONE 0x10000000
#define SD_VFS_EVENT_F_LAST_LINK 0x20000000
#define SD_VFS_EVENT_F_FOREIGN 0x40000000

/*
 * Filesystems whose write, truncate, create, and fallocate events are sent while
 * the inode lock is still held, so ring-buffer order is mutation order. Any other
 * filesystem falls back to the return hooks, which run after the lock is gone.
 */
#define STATEDIFF_VFS_EXT4_MAGIC 0xEF53U
#define STATEDIFF_VFS_F2FS_MAGIC 0xF2F52010U
#define STATEDIFF_VFS_XFS_MAGIC 0x58465342U

static inline __attribute__((always_inline)) int
statediff_vfs_fs_is_ordered(unsigned int magic)
{
	return magic == STATEDIFF_VFS_EXT4_MAGIC ||
	       magic == STATEDIFF_VFS_F2FS_MAGIC ||
	       magic == STATEDIFF_VFS_XFS_MAGIC;
}

struct statediff_vfs_inode_key {
	unsigned long long dev;
	unsigned long long ino;
};

#define STATEDIFF_VFS_EVENT_FIELDS \
	unsigned int op; \
	long long ret; \
	unsigned int mode; \
	unsigned int flags; \
	unsigned long long offset; \
	unsigned long long size; \
	unsigned long long cookie; \
	unsigned int is_dir; \
	unsigned int data_len; \
	struct statediff_vfs_inode_key parent; \
	struct statediff_vfs_inode_key object; \
	struct statediff_vfs_inode_key new_parent; \
	struct statediff_vfs_inode_key new_object; \
	char name[STATEDIFF_VFS_NAME_LEN]; \
	char new_name[STATEDIFF_VFS_NAME_LEN];

struct statediff_vfs_event {
	STATEDIFF_VFS_EVENT_FIELDS
	char data[];
};

struct statediff_vfs_event_storage {
	STATEDIFF_VFS_EVENT_FIELDS
	char data[STATEDIFF_VFS_MAX_WRITE_DATA_LEN];
};

#define STATEDIFF_VFS_EVENT_HEADER_LEN \
	((unsigned int)__builtin_offsetof(struct statediff_vfs_event, data))

// Capture errors are counted so userspace can reject incomplete batches.
struct statediff_vfs_stats {
	unsigned long long ringbuf_drops;
	unsigned long long write_bytes_dropped;
	unsigned long long path_read_failures;
	unsigned long long payload_read_failures;
	unsigned long long dio_iocb_read_failures;
	unsigned long long dio_iovec_read_failures;
	unsigned long long dio_payload_read_failures;
	unsigned long long fallocate_unsupported;
	unsigned long long internal_failures;
};

// These packed structures define the serialized VFS1 batch format.
struct statediff_vfs_file_header {
	unsigned int magic;
	unsigned short version;
	unsigned short flags;
	unsigned long long record_count;
	unsigned long long payload_size;
} __attribute__((packed));

struct statediff_vfs_record_header {
	unsigned long long seq;
	unsigned int op;
	unsigned int flags;
	unsigned long long offset;
	unsigned long long size;
	unsigned int mode;
	unsigned int path_len;
	unsigned int new_path_len;
	unsigned int data_len;
} __attribute__((packed));

#endif
