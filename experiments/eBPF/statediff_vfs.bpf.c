// SPDX-License-Identifier: GPL-2.0 OR BSD-3-Clause
#include "vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <bpf/bpf_core_read.h>
#include "statediff_vfs.h"

#define S_IFMT 00170000
#define S_IFDIR 0040000
#define S_IFREG 0100000
#define S_IFLNK 0120000

// From include/linux/fs.h, set on file->f_mode iff the open path created it.
#define FMODE_CREATED 0x100000

// From uapi/asm-generic/fcntl.h, the same bit on x86 and arm64.
#define O_CREAT 0100

// From uapi/linux/aio_abi.h, the libaio opcodes. We capture writes only.
#define IOCB_CMD_PWRITE 1
#define IOCB_CMD_PWRITEV 8

// From include/linux/fs.h, aio_prep_rw() marks write kiocbs with this bit.
#define IOCB_WRITE (1 << 18)

// From include/linux/iomap.h, a direct I/O that writes.
#define IOMAP_DIO_WRITE (1U << 30)

// From include/linux/fs.h, the iattr fields that an inode change sets.
#define ATTR_MODE (1 << 0)
#define ATTR_UID (1 << 1)
#define ATTR_GID (1 << 2)

// From include/linux/mm.h.
#define VM_SHARED 0x8

// Longest symlink target, PATH_MAX including the terminating NUL.
#define SYMLINK_MAX 4096

// mmap(2) prot/flags bits we care about (uapi/asm-generic/mman-common.h).
#define PROT_WRITE 0x2
#define MAP_SHARED 0x01
#define MAP_SHARED_VALIDATE 0x03
#define MAP_TYPE 0x0f

// From uapi/linux/falloc.h, modes whose logical effects we classify below.
#define FALLOC_FL_KEEP_SIZE 0x01
#define FALLOC_FL_PUNCH_HOLE 0x02
#define FALLOC_FL_ZERO_RANGE 0x10

// From include/linux/fs.h and uapi/asm-generic/errno-base.h.
#define MAY_WRITE 0x2
#define ENOSPC 28

/*
 * Page-cache geometry for the writeback hook. PAGE_SHIFT 12 means 4 KiB base
 * pages, which is correct on x86-64 (base pages are always 4 KiB, even when
 * large folios bundle several) but NOT portable -- arm64 and ppc64 can be 16K
 * or 64K. PG_head marks a multi-page "large" folio, whose page count then lives
 * in _folio_nr_pages. Note that these two are hardcoded literals read off this
 * kernel's BTF by hand -- only the struct-field *accesses* below are
 * CO-RE-relocated, not these numbers. To go cross-arch, feed page_shift from
 * userspace sysconf(_SC_PAGESIZE) via rodata and read PG_head with
 * bpf_core_enum_value(enum pageflags, PG_head).
 */
#define PAGE_SHIFT 12
#define PG_head 6

// In address_space->flags, these low bits mark an anon or movable mapping,
// which is not a file.
#define PAGE_MAPPING_FLAGS 0x3

char LICENSE[] SEC("license") = "Dual BSD/GPL";

/*
 * Copy `len` bytes of user memory into the staging buffer's data area, with the
 * clamp the verifier needs to accept a variable length.
 *
 * The barrier_var() is the load-bearing part. Without it the compiler is free to
 * re-materialize `len` after the range check -- it can sink the bound test, or
 * keep the checked value in one register and pass an unchecked recomputation to
 * the helper -- and the verifier then sees an unbounded length against a fixed
 * buffer and rejects the program with "invalid access to map value". The empty
 * asm with a "+r" constraint makes the checked value opaque, so the compiler
 * must commit it to a register there and hand the helper that same register,
 * so the bound the verifier proved is the bound the copy uses.
 *
 * Callers must have already established that len is within
 * STATEDIFF_VFS_MAX_WRITE_DATA_LEN. The re-check here is what the barrier
 * attaches to, not a substitute for the caller's own clamp.
 */
static __always_inline long read_user_chunk(struct statediff_vfs_event_storage *storage,
					    unsigned long long len,
					    const void *src)
{
	long chunk = (long)len;

	if (chunk <= 0 || chunk > STATEDIFF_VFS_MAX_WRITE_DATA_LEN)
		return -1;

	// Keep the compiler from undoing the check above.
	barrier_var(chunk);

	return bpf_probe_read_user(storage->data, chunk, src);
}

/*
 * Upper bound on iovec segments walked per writev/pwritev. bpf_loop() iterates
 * the user iovec array and emits one ring-buffer event per segment, so this is
 * only the loop trip cap, not the size of any staging array. 1024 is UIO_MAXIOV,
 * the kernel's own ceiling on iovec count, so a valid writev never exceeds it.
 * Anything past it leaves the tail uncaptured and is tallied as dropped.
 */
#define STATEDIFF_VFS_MAX_IOV_SEGS 1024

// Arguments retained between entry and return hooks.
struct statediff_vfs_pending {
	unsigned int op;
	unsigned int mode;
	unsigned int flags;
	unsigned long long offset;
	unsigned long long size;
	const char *buf;
	unsigned int is_dir;
	struct statediff_vfs_inode_key parent;
	struct statediff_vfs_inode_key object;
	struct statediff_vfs_inode_key new_parent;
	struct statediff_vfs_inode_key new_object;
	char name[STATEDIFF_VFS_NAME_LEN];
	char new_name[STATEDIFF_VFS_NAME_LEN];
	unsigned long long iov_ptr;
	unsigned long long pos_ptr;
	unsigned int iov_segs;
	/*
	 * The file (or, for a truncate, the dentry) the syscall was called on. It
	 * is not visible to kretprobe/vfs_writev, and the lock-held hooks compare
	 * it with their own argument so that a nested operation on another file
	 * is never mistaken for this one.
	 */
	unsigned long long target_ptr;
	// rename only: the dentry that is being moved.
	unsigned long long source_ptr;
	// Set when this filesystem's events are sent under the inode lock.
	unsigned int lock_ordered;
	// fallocate only: the tentative event has been sent.
	unsigned int tentative;
	/*
	 * write/writev only: source bytes [0, emitted) have been sent, and source
	 * byte 0 belongs at file offset `base`. The return hook sends the rest.
	 */
	unsigned long long emitted;
	unsigned long long base;
	// writev only: running total of the segment loops.
	unsigned long long walked;
	// write/writev only: this call's share of in_flight.
	unsigned long long reserved;
};

enum statediff_vfs_error {
	SD_VFS_ERROR_RINGBUF_DROP,
	SD_VFS_ERROR_WRITE_BYTES_DROPPED,
	SD_VFS_ERROR_PATH_READ,
	SD_VFS_ERROR_PAYLOAD_READ,
	SD_VFS_ERROR_DIO_IOCB_READ,
	SD_VFS_ERROR_DIO_IOVEC_READ,
	SD_VFS_ERROR_DIO_PAYLOAD_READ,
	SD_VFS_ERROR_FALLOCATE_UNSUPPORTED,
	SD_VFS_ERROR_INTERNAL,
};

// These maps deliver events and report whether a batch is complete.
struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, STATEDIFF_VFS_RING_SIZE);
} rb SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, unsigned int);
	__type(value, struct statediff_vfs_stats);
} stats SEC(".maps");

// These maps limit capture to the requested directory tree and mapped files.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 65536);
	__type(key, struct statediff_vfs_inode_key);
	__type(value, unsigned char);
} tracked_dirs SEC(".maps");

/*
 * Inodes of regular files under the tree that hold a writable shared mapping.
 * The mmap hook adds them, and the writeback hook checks membership to decide
 * whether a flushed folio belongs to a file we must snapshot. This is the file-
 * level analogue of tracked_dirs and the in-kernel half of "which files can be
 * written invisibly via mmap".
 */
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 65536);
	__type(key, struct statediff_vfs_inode_key);
	__type(value, unsigned char);
} mmap_files SEC(".maps");

// Per-thread maps pair operation arguments with their return values.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_mkdir SEC(".maps");

// Threads inside open(O_CREAT). The value turns 1 once CREATE has been handled.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned char);
} pending_open SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_write SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_writev SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_truncate SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_fallocate SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_unlink SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_rmdir SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, struct statediff_vfs_pending);
} pending_rename SEC(".maps");

// Threads inside vfs_link(). The value is the dentry of the existing name.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} pending_link SEC(".maps");

// Threads inside vfs_symlink(). The value is the target string.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} pending_symlink SEC(".maps");

/*
 * A staging buffer for each thread. It must not be one for each CPU: the kernel
 * can switch to another thread in the middle of a BPF program, and that thread
 * would then overwrite a buffer that is still in use.
 */
struct {
	__uint(type, BPF_MAP_TYPE_TASK_STORAGE);
	__uint(map_flags, BPF_F_NO_PREALLOC);
	__type(key, int);
	__type(value, struct statediff_vfs_pending);
} scratch SEC(".maps");

/*
 * Staging buffers for write events, one for each CPU and a few to spare. A
 * thread claims one while it uses it, for the reason given above. They are ~4
 * MiB each, too large for a BPF_MAP_TYPE_PERCPU_ARRAY, whose elements are limited
 * to 32 KiB. Userspace sets max_entries of both maps before load.
 */
struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, unsigned int);
	__type(value, struct statediff_vfs_event_storage);
} event_scratch SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, unsigned int);
	__type(value, unsigned long long);
} event_scratch_busy SEC(".maps");

// The spare buffers come after the ones of the CPUs.
const volatile unsigned int cpu_count = 1;

/*
 * libaio requests between their submission and their completion, by the address
 * of the user iocb. The value is the id of the request, shifted, and a state in
 * the low bits. The id is the cookie of the events, because the service can use
 * the iocb again as soon as the request is completed, even if the io_submit(2)
 * that issued it has not returned yet.
 */
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} dio_inflight SEC(".maps");

#define DIO_STATE_BITS 2
// There was no buffer for the payload, so the completion asks for a read-back.
#define DIO_NOT_STAGED 0ULL
// The payload is not staged yet.
#define DIO_SUBMITTING 1ULL
// The payload is staged, and userspace waits for the completion.
#define DIO_STAGED 2ULL
// Completed before the payload was staged.
#define DIO_COMPLETED_EARLY 3ULL

unsigned long long dio_last_id;

// Threads that stage a payload. The value is the address of the user iocb.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} staging_aio SEC(".maps");

// Threads inside io_submit_one(). The value is the id of the request.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} pending_aio SEC(".maps");

/*
 * Direct I/O on its way through iomap_dio_complete(), which frees the iomap_dio.
 * The key is its address, which is all that the return hook still has.
 */
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8192);
	__type(key, unsigned long long);
	__type(value, unsigned long long);
} dio_iocbs SEC(".maps");

// Tells libaio writes, which have their own hooks, from other direct writes.
extern const void aio_complete_rw __ksym;

// Position of the dentry among the arguments of vfs_create().
const volatile unsigned int vfs_create_dentry_arg = 2;

// PID of the capturer itself, so its own filesystem activity is skipped.
const volatile unsigned int ignored_pid = 0;

/*
 * Cleared by --no-lock-order. Every mutation is then sent after the lock is
 * released, as on a filesystem without lock-held hooks.
 */
const volatile unsigned int lock_order = 1;

// Actual size of rb, which --ring-size can change.
const volatile unsigned long long ring_size = STATEDIFF_VFS_RING_SIZE;

// Ring-buffer bytes promised to writes that have not returned yet.
unsigned long long in_flight = 0;

static __always_inline void count_error(enum statediff_vfs_error error,
					unsigned long long value)
{
	unsigned int key = 0;
	struct statediff_vfs_stats *s;

	s = bpf_map_lookup_elem(&stats, &key);
	if (!s)
		return;

	if (error == SD_VFS_ERROR_RINGBUF_DROP)
		__sync_fetch_and_add(&s->ringbuf_drops, value);
	else if (error == SD_VFS_ERROR_WRITE_BYTES_DROPPED)
		__sync_fetch_and_add(&s->write_bytes_dropped, value);
	else if (error == SD_VFS_ERROR_PATH_READ)
		__sync_fetch_and_add(&s->path_read_failures, value);
	else if (error == SD_VFS_ERROR_PAYLOAD_READ)
		__sync_fetch_and_add(&s->payload_read_failures, value);
	else if (error == SD_VFS_ERROR_DIO_IOCB_READ)
		__sync_fetch_and_add(&s->dio_iocb_read_failures, value);
	else if (error == SD_VFS_ERROR_DIO_IOVEC_READ)
		__sync_fetch_and_add(&s->dio_iovec_read_failures, value);
	else if (error == SD_VFS_ERROR_DIO_PAYLOAD_READ)
		__sync_fetch_and_add(&s->dio_payload_read_failures, value);
	else if (error == SD_VFS_ERROR_FALLOCATE_UNSUPPORTED)
		__sync_fetch_and_add(&s->fallocate_unsupported, value);
	else if (error == SD_VFS_ERROR_INTERNAL)
		__sync_fetch_and_add(&s->internal_failures, value);
}

static __always_inline unsigned long long current_key(void)
{
	return bpf_get_current_pid_tgid();
}

/*
 * Scope is enforced entirely by tracked_dirs (an event fires only when its
 * parent directory's inode is tracked). The only blanket filter here is the
 * capturer's own PID, so its setup and scan activity never lands in the batch.
 */
static __always_inline int filtered_out(void)
{
	unsigned long long pid_tgid = bpf_get_current_pid_tgid();

	if (ignored_pid && (unsigned int)(pid_tgid >> 32) == ignored_pid)
		return 1;
	return 0;
}

static __always_inline void init_pending(struct statediff_vfs_pending *p,
					 unsigned int op)
{
	p->op = op;
	p->mode = 0;
	p->flags = 0;
	p->offset = 0;
	p->size = 0;
	p->buf = 0;
	p->is_dir = 0;
	p->iov_ptr = 0;
	p->pos_ptr = 0;
	p->iov_segs = 0;
	p->target_ptr = 0;
	p->source_ptr = 0;
	p->lock_ordered = 0;
	p->tentative = 0;
	p->emitted = 0;
	p->base = 0;
	p->walked = 0;
	p->reserved = 0;
	p->parent.dev = 0;
	p->parent.ino = 0;
	p->object.dev = 0;
	p->object.ino = 0;
	p->new_parent.dev = 0;
	p->new_parent.ino = 0;
	p->new_object.dev = 0;
	p->new_object.ino = 0;
	p->name[0] = '\0';
	p->new_name[0] = '\0';
}

static __always_inline struct statediff_vfs_pending *get_scratch(unsigned int op)
{
	struct statediff_vfs_pending *p;

	p = bpf_task_storage_get(&scratch, bpf_get_current_task_btf(), 0,
				 BPF_LOCAL_STORAGE_GET_F_CREATE);
	if (!p) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}
	init_pending(p, op);
	return p;
}

static __always_inline int inode_to_key(struct inode *inode,
					struct statediff_vfs_inode_key *key)
{
	struct super_block *sb;

	if (!inode)
		return 0;

	sb = BPF_CORE_READ(inode, i_sb);
	if (!sb)
		return 0;

	key->ino = BPF_CORE_READ(inode, i_ino);
	key->dev = BPF_CORE_READ(sb, s_dev);
	return key->ino != 0;
}

/*
 * A write may complete against an inode whose last link has already been
 * removed by another thread. Such bytes are unreachable once the descriptor
 * is closed, so they cannot appear in the final tree, and the name they would
 * be recorded under no longer refers to this inode -- replaying it would
 * recreate a file that must not exist. These writes are therefore dropped,
 * and are not counted as capture loss. The same holds for truncate and
 * fallocate. vfs_unlink() and vfs_rename() clear the link count under the inode
 * lock, so a hook that holds that lock gets a final answer.
 */
static __always_inline int inode_unlinked(struct inode *inode)
{
	if (!inode)
		return 0;
	return BPF_CORE_READ(inode, i_nlink) == 0;
}

static __always_inline int write_target_unlinked(struct file *file)
{
	if (!file)
		return 0;
	return inode_unlinked(BPF_CORE_READ(file, f_inode));
}

static __always_inline int inode_lock_ordered(struct inode *inode)
{
	if (!lock_order || !inode)
		return 0;
	return statediff_vfs_fs_is_ordered(
		(unsigned int)BPF_CORE_READ(inode, i_sb, s_magic));
}

static __always_inline int dentry_to_key(struct dentry *dentry,
					 struct statediff_vfs_inode_key *key)
{
	struct inode *inode;

	if (!dentry)
		return 0;
	inode = BPF_CORE_READ(dentry, d_inode);
	return inode_to_key(inode, key);
}

static __always_inline int dentry_parent_key(struct dentry *dentry,
					     struct statediff_vfs_inode_key *key)
{
	struct dentry *parent;

	if (!dentry)
		return 0;
	parent = BPF_CORE_READ(dentry, d_parent);
	if (!parent)
		return 0;
	return dentry_to_key(parent, key);
}

static __always_inline int inode_is_dir(struct inode *inode)
{
	umode_t mode;

	if (!inode)
		return 0;
	mode = BPF_CORE_READ(inode, i_mode);
	return (mode & S_IFMT) == S_IFDIR;
}

static __always_inline int dentry_is_dir(struct dentry *dentry)
{
	struct inode *inode;

	if (!dentry)
		return 0;
	inode = BPF_CORE_READ(dentry, d_inode);
	return inode_is_dir(inode);
}

static __always_inline int dir_is_tracked(const struct statediff_vfs_inode_key *key)
{
	void *tracked;

	tracked = bpf_map_lookup_elem(&tracked_dirs, key);
	if (tracked)
		return 1;
	return 0;
}

static __always_inline int read_dentry_name(struct dentry *dentry, char *name)
{
	struct qstr q = {};
	long n;

	if (!dentry)
		return 0;

	BPF_CORE_READ_INTO(&q, dentry, d_name);
	if (!q.name || !q.len || q.len >= STATEDIFF_VFS_NAME_LEN)
		return 0;

	n = bpf_probe_read_kernel_str(name, STATEDIFF_VFS_NAME_LEN, q.name);
	return n > 1 && n <= STATEDIFF_VFS_NAME_LEN;
}

/*
 * A dentry leaves the hash table when its name is removed. The inode can live on
 * under another hard link, so the change is real, but nothing here leads to that
 * other name. The same goes for an O_TMPFILE descriptor after linkat() gave its
 * file a name. SD_VFS_EVENT_F_NAME_GONE asks the recorder to find the name.
 */
static __always_inline int name_is_gone(struct dentry *dentry)
{
	return BPF_CORE_READ(dentry, d_hash.pprev) == 0;
}

static __always_inline unsigned int gone_flag(struct dentry *dentry)
{
	return name_is_gone(dentry) ? SD_VFS_EVENT_F_NAME_GONE : 0;
}

/*
 * The name and parent that a write is recorded under are resolved at
 * completion rather than at entry. The file may be renamed by another thread
 * in between, after which the entry-time name no longer refers to it: the
 * write would then be replayed against the old path, recreating a file there
 * with O_CREAT and breaking every later operation on that name.
 *
 * The tracked check is repeated for the same reason -- a file renamed out of
 * the tree mid-write is no longer part of the captured state.
 */
static __always_inline int refresh_target(struct dentry *dentry,
					  struct statediff_vfs_pending *p)
{
	if (!dentry_parent_key(dentry, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}
	p->flags |= gone_flag(dentry);
	return 1;
}

// Decide whether a write to this file belongs in the batch, and under what name.
static __always_inline int write_target_live(struct file *file,
					     struct statediff_vfs_pending *p)
{
	if (!file || write_target_unlinked(file))
		return 0;
	return refresh_target(BPF_CORE_READ(file, f_path.dentry), p);
}

static __always_inline void fill_common(struct statediff_vfs_event *e,
					const struct statediff_vfs_pending *p,
					long long ret)
{
	e->op = p->op;
	e->ret = ret;
	e->mode = p->mode;
	e->flags = p->flags;
	e->offset = p->offset;
	e->size = p->size;
	e->cookie = 0;
	e->is_dir = p->is_dir;
	e->data_len = 0;
	e->parent = p->parent;
	e->object = p->object;
	e->new_parent = p->new_parent;
	e->new_object = p->new_object;
	__builtin_memcpy(e->name, p->name, sizeof(e->name));
	__builtin_memcpy(e->new_name, p->new_name, sizeof(e->new_name));
}

static __always_inline struct statediff_vfs_event *reserve_empty_event(void)
{
	return bpf_ringbuf_reserve(&rb, STATEDIFF_VFS_EVENT_HEADER_LEN, 0);
}

// Emit a payload-free state transition for one userspace cookie.
static __always_inline int emit_control(unsigned int op,
					unsigned long long cookie,
					long long ret,
					unsigned long long size)
{
	struct statediff_vfs_event *e;

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return -1;
	}
	__builtin_memset(e, 0, STATEDIFF_VFS_EVENT_HEADER_LEN);
	e->op = op;
	e->ret = ret;
	e->cookie = cookie;
	e->size = size;
	bpf_ringbuf_submit(e, 0);
	return 0;
}

/*
 * Report that [offset, offset + size) of a file changed, without the bytes. The
 * recorder reads them from the file. The event is built in the ring buffer
 * because this can run in softirq, where the scratch entry may belong to
 * the interrupted task.
 */
static __always_inline void emit_readback(struct file *file,
					  unsigned long long offset,
					  unsigned long long size)
{
	struct statediff_vfs_inode_key parent = {};
	struct statediff_vfs_event *e;
	struct dentry *dentry;
	struct inode *inode;

	dentry = BPF_CORE_READ(file, f_path.dentry);
	inode = BPF_CORE_READ(file, f_inode);
	if (!dentry || !inode || !dentry_parent_key(dentry, &parent) ||
	    !dir_is_tracked(&parent) || inode_unlinked(inode))
		return;
	if ((BPF_CORE_READ(inode, i_mode) & S_IFMT) != S_IFREG)
		return;

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	__builtin_memset(e, 0, STATEDIFF_VFS_EVENT_HEADER_LEN);
	e->op = SD_VFS_OP_READBACK;
	e->flags = gone_flag(dentry);
	e->offset = offset;
	e->size = size;
	e->parent = parent;
	inode_to_key(inode, &e->object);
	if (!read_dentry_name(dentry, e->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		bpf_ringbuf_discard(e, 0);
		return;
	}
	bpf_ringbuf_submit(e, 0);
}

/*
 * Claim a staging buffer. Returns 0 if all that this thread may use are taken,
 * which needs several threads to be interrupted while they stage a write. `*busy`
 * goes to release_event_scratch() afterwards.
 */
static __always_inline struct statediff_vfs_event_storage *
claim_event_scratch(unsigned long long **busy)
{
	unsigned int slot = bpf_get_smp_processor_id();
	int i;

	for (i = 0; i <= STATEDIFF_VFS_SPARE_SCRATCH; i++) {
		unsigned long long *flag;

		flag = bpf_map_lookup_elem(&event_scratch_busy, &slot);
		if (flag && __sync_val_compare_and_swap(flag, 0, 1) == 0) {
			*busy = flag;
			return bpf_map_lookup_elem(&event_scratch, &slot);
		}
		slot = cpu_count + i;
	}
	return 0;
}

static __always_inline void release_event_scratch(unsigned long long *busy)
{
	__sync_lock_test_and_set(busy, 0);
}

// Have a part of a write read from the file, because it could not be staged.
static __noinline int emit_write_readback(struct file *file,
					  unsigned long long offset,
					  unsigned long long size)
{
	emit_readback(file, offset, size);
	return 0;
}

// Shared return-hook path. Publish the staged record only when the operation
// actually succeeded, so a failed syscall leaves nothing in the batch.
static __always_inline int emit_pending_event(void *map, long long ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;

	p = bpf_map_lookup_elem(map, &key);
	if (!p)
		return 0;

	if (ret < 0) {
		bpf_map_delete_elem(map, &key);
		return 0;
	}

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		bpf_map_delete_elem(map, &key);
		return 0;
	}

	fill_common(e, p, ret);
	bpf_map_delete_elem(map, &key);
	bpf_ringbuf_submit(e, 0);
	return 0;
}

// Shared entry-hook path for operations named by (parent directory, child
// name). Scope is decided by the parent, which is what the tracked-dir map
// holds.
static __always_inline int save_child_op(void *map, unsigned int op,
					 struct inode *dir,
					 struct dentry *dentry,
					 unsigned int mode)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	if (filtered_out())
		return 0;

	p = get_scratch(op);
	if (!p)
		return 0;
	if (!inode_to_key(dir, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}

	p->mode = mode;
	dentry_to_key(dentry, &p->object);
	p->target_ptr = (unsigned long long)BPF_CORE_READ(dentry, d_inode);
	p->is_dir = op == SD_VFS_OP_MKDIR || op == SD_VFS_OP_RMDIR ||
		dentry_is_dir(dentry);

	if (bpf_map_update_elem(map, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

// The owner travels in the offset and size of a record that has neither.
static __always_inline void set_owner(struct statediff_vfs_pending *p,
				      struct inode *inode)
{
	p->offset = BPF_CORE_READ(inode, i_uid.val);
	p->size = BPF_CORE_READ(inode, i_gid.val);
}

static __always_inline void emit_create(struct dentry *dentry,
					struct inode *inode)
{
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;

	p = get_scratch(SD_VFS_OP_CREATE);
	if (!p)
		return;

	if (!dentry_parent_key(dentry, &p->parent))
		return;
	if (!dir_is_tracked(&p->parent))
		return;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return;
	}

	inode_to_key(inode, &p->object);
	p->mode = BPF_CORE_READ(inode, i_mode);
	p->is_dir = inode_is_dir(inode);
	set_owner(p, inode);

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	fill_common(e, p, 0);
	bpf_ringbuf_submit(e, 0);
}

/*
 * File creation via open(O_CREAT) does NOT go through vfs_create() on ext4 (and
 * most local filesystems), because lookup_open() calls dir->i_op->create()
 * directly,
 * bypassing the vfs_create() wrapper. Hooking vfs_create only catches
 * mknod-style creation.
 *
 * The filesystem's create() ends in d_instantiate_new() (ext4, F2FS) or
 * d_instantiate() (XFS), with the parent directory still locked, so CREATE is
 * sent from there and cannot trade places with an unlink or rename of the same
 * name. It is sent at entry: once the function runs, other threads can find the
 * file, and their changes to it must come later. mkdir, symlink, and link end in
 * the same functions, and O_TMPFILE does too. The maps of pending calls tell
 * which one this is.
 */
static __always_inline int open_entry(struct open_flags *op)
{
	unsigned long long key = current_key();
	unsigned char handled = 0;

	if (filtered_out() || !op ||
	    !(BPF_CORE_READ(op, open_flag) & O_CREAT))
		return 0;

	/*
	 * Not counted when it fails: this is not limited to the tracked tree, and
	 * without an entry fexit/do_filp_open still sends the CREATE.
	 */
	bpf_map_update_elem(&pending_open, &key, &handled, BPF_ANY);
	return 0;
}

/*
 * Linux 7.0 renamed do_filp_open() to do_file_open() with the same arguments.
 * Both are hooked, and the loader keeps the one the running kernel has.
 */
SEC("fentry/do_filp_open")
int BPF_PROG(handle_do_filp_open_entry, int dfd, void *pathname,
	     struct open_flags *op)
{
	return open_entry(op);
}

SEC("fentry/do_file_open")
int BPF_PROG(handle_do_file_open_entry, int dfd, void *pathname,
	     struct open_flags *op)
{
	return open_entry(op);
}

/*
 * link(2). When the existing name is outside the tree, or when there is none
 * because the file came from O_TMPFILE, the content was never captured and the
 * recorder has to read all of it.
 *
 * The filesystem's link() ends in d_instantiate() with the inode still locked, so
 * LINK is sent from there and stays ahead of an unlink of the existing name.
 */
static __always_inline void emit_link(struct dentry *old_dentry,
				      struct dentry *new_dentry)
{
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;
	struct inode *inode;

	p = get_scratch(SD_VFS_OP_LINK);
	if (!p)
		return;
	if (!dentry_parent_key(new_dentry, &p->new_parent) ||
	    !dir_is_tracked(&p->new_parent))
		return;
	inode = BPF_CORE_READ(old_dentry, d_inode);
	if (!inode_to_key(inode, &p->object) ||
	    !read_dentry_name(new_dentry, p->new_name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return;
	}
	if (name_is_gone(old_dentry) ||
	    !dentry_parent_key(old_dentry, &p->parent) ||
	    !dir_is_tracked(&p->parent)) {
		p->op = SD_VFS_OP_IMPORT;
		p->parent = p->new_parent;
		__builtin_memcpy(p->name, p->new_name, sizeof(p->name));
		p->mode = BPF_CORE_READ(inode, i_mode);
		set_owner(p, inode);
	} else if (!read_dentry_name(old_dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return;
	}

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	fill_common(e, p, 0);
	bpf_ringbuf_submit(e, 0);
}

// A new directory is tracked before anything can be created in it.
static __always_inline void mkdir_done(struct statediff_vfs_pending *p,
				       struct inode *inode)
{
	unsigned char tracked = 1;

	/*
	 * The mode argument is the requested mode, not the created one:
	 * current_umask() is applied by do_mkdirat() only when !IS_POSIXACL, so
	 * on ext4 it is applied later, inside posix_acl_create(). The created
	 * inode's i_mode is therefore the only authority, as is already relied
	 * on for CREATE.
	 */
	p->mode = BPF_CORE_READ(inode, i_mode);
	set_owner(p, inode);
	if (!inode_to_key(inode, &p->object) ||
	    bpf_map_update_elem(&tracked_dirs, &p->object, &tracked,
				BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	emit_pending_event(&pending_mkdir, 0);
}

static __always_inline void emit_symlink(struct dentry *dentry,
					 struct inode *inode,
					 const char *target)
{
	struct statediff_vfs_event *e;
	struct statediff_vfs_pending *p;
	long len;

	p = get_scratch(SD_VFS_OP_SYMLINK);
	if (!p)
		return;
	if (!dentry_parent_key(dentry, &p->parent) ||
	    !dir_is_tracked(&p->parent))
		return;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return;
	}
	if (inode_to_key(inode, &p->object))
		set_owner(p, inode);

	e = bpf_ringbuf_reserve(&rb, STATEDIFF_VFS_EVENT_HEADER_LEN + SYMLINK_MAX,
				0);
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	fill_common(e, p, 0);
	len = bpf_probe_read_kernel_str((char *)e + STATEDIFF_VFS_EVENT_HEADER_LEN,
					SYMLINK_MAX, target);
	// The length includes the terminating NUL, which is not part of it.
	if (len <= 1) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		bpf_ringbuf_discard(e, 0);
		return;
	}
	e->data_len = (unsigned int)len - 1;
	bpf_ringbuf_submit(e, 0);
}

static __always_inline int instantiated(struct dentry *dentry,
					struct inode *inode)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *mkdir;
	unsigned long long *value;
	unsigned char *handled;
	struct dentry *old;

	if (!dentry || !inode || !inode_lock_ordered(inode))
		return 0;

	mkdir = bpf_map_lookup_elem(&pending_mkdir, &key);
	if (mkdir) {
		if (inode_is_dir(inode))
			mkdir_done(mkdir, inode);
		return 0;
	}
	value = bpf_map_lookup_elem(&pending_symlink, &key);
	if (value) {
		const char *target = (const char *)*value;

		bpf_map_delete_elem(&pending_symlink, &key);
		emit_symlink(dentry, inode, target);
		return 0;
	}
	value = bpf_map_lookup_elem(&pending_link, &key);
	if (value) {
		old = (struct dentry *)*value;
		bpf_map_delete_elem(&pending_link, &key);
		emit_link(old, dentry);
		return 0;
	}

	handled = bpf_map_lookup_elem(&pending_open, &key);
	if (!handled || *handled ||
	    (BPF_CORE_READ(inode, i_mode) & S_IFMT) != S_IFREG)
		return 0;

	*handled = 1;
	emit_create(dentry, inode);
	return 0;
}

SEC("fentry/vfs_link")
int BPF_PROG(handle_vfs_link, struct dentry *old_dentry)
{
	unsigned long long dentry = (unsigned long long)old_dentry;
	unsigned long long key = current_key();

	if (!filtered_out() &&
	    bpf_map_update_elem(&pending_link, &key, &dentry, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

SEC("fexit/vfs_link")
int BPF_PROG(handle_vfs_link_ret, struct dentry *old_dentry,
	     struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *new_dentry, struct inode **delegated_inode, int ret)
{
	unsigned long long key = current_key();

	if (!bpf_map_lookup_elem(&pending_link, &key))
		return 0;
	bpf_map_delete_elem(&pending_link, &key);
	if (ret >= 0)
		emit_link(old_dentry, new_dentry);
	return 0;
}

SEC("fentry/d_instantiate_new")
int BPF_PROG(handle_d_instantiate_new, struct dentry *dentry,
	     struct inode *inode)
{
	return instantiated(dentry, inode);
}

SEC("fentry/d_instantiate")
int BPF_PROG(handle_d_instantiate, struct dentry *dentry, struct inode *inode)
{
	return instantiated(dentry, inode);
}

// Sends the CREATE that no lock-held hook handled, after the lock is released.
static __always_inline int open_exit(struct file *file)
{
	unsigned long long key = current_key();
	unsigned char *entry;
	unsigned char handled;
	struct dentry *dentry;
	unsigned int fmode;
	unsigned long fp = (unsigned long)file;

	entry = bpf_map_lookup_elem(&pending_open, &key);
	handled = entry ? *entry : 0;
	if (entry)
		bpf_map_delete_elem(&pending_open, &key);
	if (handled)
		return 0;

	// do_filp_open() returns an ERR_PTR (last page) on failure.
	if (fp == 0 || fp >= (unsigned long)-4095L)
		return 0;

	fmode = BPF_CORE_READ(file, f_mode);
	if (!(fmode & FMODE_CREATED))
		return 0;

	if (filtered_out())
		return 0;

	dentry = BPF_CORE_READ(file, f_path.dentry);
	if (!dentry)
		return 0;
	emit_create(dentry, BPF_CORE_READ(dentry, d_inode));
	return 0;
}

SEC("fexit/do_filp_open")
int BPF_PROG(handle_do_filp_open, int dfd, void *pathname, void *op,
	     struct file *file)
{
	return open_exit(file);
}

SEC("fexit/do_file_open")
int BPF_PROG(handle_do_file_open, int dfd, void *pathname, void *op,
	     struct file *file)
{
	return open_exit(file);
}

/*
 * mknod(2) of a regular file. The arguments of vfs_create() changed in Linux 7.0,
 * so the dentry is fetched by the position that the loader found in BTF.
 */
SEC("fexit/vfs_create")
int handle_vfs_create_ret(unsigned long long *ctx)
{
	struct dentry *dentry;
	__u64 arg = 0;
	__u64 ret = 0;

	if (bpf_get_func_ret(ctx, &ret) < 0 || (int)ret < 0 || filtered_out())
		return 0;
	if (bpf_get_func_arg(ctx, vfs_create_dentry_arg, &arg) < 0) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}
	dentry = (struct dentry *)arg;
	if (dentry)
		emit_create(dentry, BPF_CORE_READ(dentry, d_inode));
	return 0;
}

SEC("fentry/vfs_symlink")
int BPF_PROG(handle_vfs_symlink, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, const char *target)
{
	unsigned long long value = (unsigned long long)target;
	unsigned long long key = current_key();

	if (!filtered_out() &&
	    bpf_map_update_elem(&pending_symlink, &key, &value, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

// The return value moved in Linux 7.0, which added an argument.
SEC("fexit/vfs_symlink")
int BPF_PROG(handle_vfs_symlink_ret, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, const char *target)
{
	unsigned long long key = current_key();
	__u64 ret = 0;

	if (!bpf_map_lookup_elem(&pending_symlink, &key))
		return 0;
	bpf_map_delete_elem(&pending_symlink, &key);
	if (bpf_get_func_ret(ctx, &ret) == 0 && (int)ret >= 0)
		emit_symlink(dentry, BPF_CORE_READ(dentry, d_inode), target);
	return 0;
}

SEC("fentry/vfs_mkdir")
int BPF_PROG(handle_vfs_mkdir, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, umode_t mode)
{
	return save_child_op(&pending_mkdir, SD_VFS_OP_MKDIR, dir, dentry, mode);
}

static __always_inline int mkdir_ret_common(struct dentry *created, int ok)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct inode *inode;

	p = bpf_map_lookup_elem(&pending_mkdir, &key);
	if (!p)
		return 0;
	inode = ok ? BPF_CORE_READ(created, d_inode) : 0;
	if (inode)
		mkdir_done(p, inode);
	else
		bpf_map_delete_elem(&pending_mkdir, &key);
	return 0;
}

/*
 * vfs_mkdir() returned int until it was changed to return the created dentry.
 * An fexit program's argument list is matched against the target's BTF, so one
 * program can only load on one kernel generation. Both shapes are provided and
 * the loader enables whichever matches, in select_kernel_programs().
 */
SEC("fexit/vfs_mkdir")
int BPF_PROG(handle_vfs_mkdir_ret, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, umode_t mode, int ret)
{
	return mkdir_ret_common(dentry, ret >= 0);
}

/*
 * Later kernels also added a fifth argument, so the return value is taken
 * from bpf_get_func_ret() rather than from its position.
 */
SEC("fexit/vfs_mkdir")
int BPF_PROG(handle_vfs_mkdir_ret_dentry, struct mnt_idmap *idmap,
	     struct inode *dir, struct dentry *dentry)
{
	__u64 rv = 0;
	struct dentry *ret;
	unsigned long dp;

	if (bpf_get_func_ret(ctx, &rv) < 0) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		rv = 0;
	}
	ret = (struct dentry *)rv;
	dp = (unsigned long)rv;
	// Failure is an ERR_PTR in the last page, as with do_filp_open().
	int ok = dp != 0 && dp < (unsigned long)-4095L;

	/*
	 * The returned dentry is the one the directory was created on, which
	 * can differ from the one passed in, so the mode is taken from it.
	 */
	return mkdir_ret_common(ok ? ret : dentry, ok);
}

/*
 * ---------------------------------------------------------------------------
 * write(2) and writev(2) capture
 * ---------------------------------------------------------------------------
 *
 * The entry hooks only record where the user buffer is. The bytes are copied
 * once the return value says how many were written, in one of two places.
 *
 *   - fexit/generic_perform_write (ext4, F2FS) and
 *     fexit/iomap_file_buffered_write (XFS) run with the inode lock still held.
 *     Two threads writing the same range therefore reach the ring buffer in the
 *     order they changed the page cache. The bytes are sent even if the syscall
 *     later fails in the O_DSYNC sync, because the page cache has changed.
 *   - The return hooks run after the lock is released. They send only what the
 *     lock-held hooks have not: O_DIRECT, DAX, and filesystems outside
 *     statediff_vfs_fs_is_ordered().
 *
 * pending.emitted is the boundary between the two, so no byte is sent twice.
 */

/*
 * Send source bytes [p->emitted, end) of a plain write, with source byte 0 at
 * file offset `base`. The whole range counts as handled even on failure, since a
 * failure is tallied as loss and already fails the batch.
 */
static __always_inline void emit_write_bytes(struct statediff_vfs_pending *p,
					     unsigned long long base,
					     unsigned long long end)
{
	struct statediff_vfs_event_storage *storage;
	struct statediff_vfs_event *e;
	unsigned long long *busy;
	int lost;
	unsigned long long emitted = p->emitted;
	unsigned long long next_emitted;
	unsigned int data_len;
	int i;

	p->emitted = end;
	p->base = base;

	for (i = 0; i < STATEDIFF_VFS_MAX_WRITE_CHUNKS; i++) {
		if (emitted >= end)
			break;

		if (end - emitted > STATEDIFF_VFS_MAX_WRITE_DATA_LEN)
			data_len = STATEDIFF_VFS_MAX_WRITE_DATA_LEN;
		else
			data_len = (unsigned int)(end - emitted);

		if (!data_len ||
		    data_len > STATEDIFF_VFS_MAX_WRITE_DATA_LEN) {
			count_error(SD_VFS_ERROR_WRITE_BYTES_DROPPED,
				    end - emitted);
			count_error(SD_VFS_ERROR_INTERNAL, 1);
			return;
		}

		storage = claim_event_scratch(&busy);
		if (!storage) {
			emit_write_readback((struct file *)p->target_ptr,
					    base + emitted, end - emitted);
			return;
		}
		e = (struct statediff_vfs_event *)storage;

		if (read_user_chunk(storage, data_len, p->buf + emitted) < 0) {
			release_event_scratch(busy);
			count_error(SD_VFS_ERROR_WRITE_BYTES_DROPPED, data_len);
			count_error(SD_VFS_ERROR_PAYLOAD_READ, 1);
			return;
		}

		fill_common(e, p, data_len);
		e->offset = base + emitted;
		e->size = data_len;
		e->data_len = data_len;
		next_emitted = emitted + data_len;
		if (next_emitted < end &&
		    i == STATEDIFF_VFS_MAX_WRITE_CHUNKS - 1)
			e->flags |= SD_VFS_EVENT_F_TRUNCATED;

		lost = bpf_ringbuf_output(&rb, storage,
					  STATEDIFF_VFS_EVENT_HEADER_LEN + data_len,
					  0) < 0;
		release_event_scratch(busy);
		if (lost) {
			count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
			count_error(SD_VFS_ERROR_WRITE_BYTES_DROPPED,
				    end - emitted);
			return;
		}
		emitted = next_emitted;
	}

	if (emitted < end) {
		count_error(SD_VFS_ERROR_WRITE_BYTES_DROPPED, end - emitted);
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	}
}

/*
 * Vectored counterpart. bpf_loop() drives the callback once per user iovec
 * segment. Each segment is an independent write whose file offset is `base` plus
 * the source bytes before it (segments lie down contiguously), so emitting it as
 * its own WRITE event at storage->data[0] reproduces the bytes without
 * coalescing -- userspace merges contiguous segments back together when it
 * builds the batch (append_batch_record() in statediff_vfs.c), where plain C
 * ints do not need to survive the BPF verifier.
 *
 * Verifier note. The running position decides both a branch and a copy length,
 * so it lives in the pending map entry, not in this struct. A value loaded from
 * a map is unknown to the verifier on every iteration, so the loop body converges
 * at once instead of being simulated segment by segment.
 */
struct writev_emit_ctx {
	unsigned long long key;
	unsigned long long base;
	unsigned long long end;
};

static long writev_walk_seg(unsigned int i, void *data)
{
	struct writev_emit_ctx *c = data;
	struct statediff_vfs_pending *p;
	const struct iovec *vec;
	struct iovec seg;

	p = bpf_map_lookup_elem(&pending_writev, &c->key);
	if (!p)
		return 1;
	vec = (const struct iovec *)p->iov_ptr;
	if (bpf_probe_read_user(&seg, sizeof(seg), &vec[i]) < 0) {
		count_error(SD_VFS_ERROR_PAYLOAD_READ, 1);
		return 1;
	}
	p->walked += seg.iov_len;
	return 0;
}

static long writev_emit_seg(unsigned int i, void *data)
{
	struct writev_emit_ctx *c = data;
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event_storage *storage;
	struct statediff_vfs_event *e;
	unsigned long long *busy;
	int lost;
	const struct iovec *vec;
	struct iovec seg;
	unsigned long long seg_start;
	unsigned long long from;
	unsigned long long to;
	unsigned long long len;
	unsigned int chunk;
	int truncated;

	p = bpf_map_lookup_elem(&pending_writev, &c->key);
	if (!p)
		return 1;

	vec = (const struct iovec *)p->iov_ptr;
	if (bpf_probe_read_user(&seg, sizeof(seg), &vec[i]) < 0) {
		count_error(SD_VFS_ERROR_PAYLOAD_READ, 1);
		return 1;
	}

	seg_start = p->walked;
	if (seg_start >= c->end)
		return 1;
	to = seg_start + seg.iov_len;
	p->walked = to;
	if (to > c->end)
		to = c->end;
	from = p->emitted;
	if (from < seg_start)
		from = seg_start;
	// Empty segments are valid, and earlier ones may already have been sent.
	if (from >= to)
		return 0;
	len = to - from;

	truncated = len > STATEDIFF_VFS_MAX_WRITE_DATA_LEN;
	chunk = truncated ? STATEDIFF_VFS_MAX_WRITE_DATA_LEN :
		(unsigned int)len;
	// This explicit check keeps the verifier's bound tight.
	if (!chunk || chunk > STATEDIFF_VFS_MAX_WRITE_DATA_LEN)
		return 1;

	storage = claim_event_scratch(&busy);
	if (!storage) {
		emit_write_readback((struct file *)p->target_ptr, c->base + from,
				    len);
		p->emitted = to;
		return 0;
	}
	e = (struct statediff_vfs_event *)storage;

	if (read_user_chunk(storage, chunk,
			    (const char *)seg.iov_base + (from - seg_start)) < 0) {
		release_event_scratch(busy);
		count_error(SD_VFS_ERROR_PAYLOAD_READ, 1);
		return 1;
	}

	fill_common(e, p, chunk);
	e->offset = c->base + from;
	e->size = chunk;
	e->data_len = chunk;
	if (truncated)
		e->flags |= SD_VFS_EVENT_F_TRUNCATED;

	lost = bpf_ringbuf_output(&rb, storage,
				  STATEDIFF_VFS_EVENT_HEADER_LEN + chunk,
				  0) < 0;
	release_event_scratch(busy);
	if (lost) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return 1;
	}
	p->emitted = from + chunk;

	return truncated ? 1 : 0;
}

static __always_inline void emit_writev_bytes(struct statediff_vfs_pending *p,
					      unsigned long long key,
					      unsigned long long base,
					      unsigned long long end)
{
	struct writev_emit_ctx emit = {};
	unsigned int segs = p->iov_segs;

	if (segs > STATEDIFF_VFS_MAX_IOV_SEGS)
		segs = STATEDIFF_VFS_MAX_IOV_SEGS;
	emit.key = key;
	emit.base = base;
	emit.end = end;

	p->base = base;
	p->walked = 0;
	bpf_loop(segs, writev_emit_seg, &emit, 0);

	/*
	 * A faithful capture reaches `end`. Falling short means data we could not
	 * capture cleanly -- an oversized segment truncated above, a vlen past the
	 * loop cap, or a mid-loop read/reserve failure -- so tally it as loss and
	 * let userspace refuse the partial batch.
	 */
	if (p->emitted < end) {
		count_error(SD_VFS_ERROR_WRITE_BYTES_DROPPED, end - p->emitted);
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	}
	p->emitted = end;
}

/*
 * libaio writes are captured by the io_submit_one() hooks, unless those did not
 * recognize the request, as with 32-bit programs.
 */
static __always_inline int is_captured_aio(struct kiocb *iocb)
{
	unsigned long long cookie;

	if ((const void *)BPF_CORE_READ(iocb, ki_complete) != &aio_complete_rw)
		return 0;
	cookie = BPF_CORE_READ((struct aio_kiocb *)iocb, ki_res.obj);
	return bpf_map_lookup_elem(&dio_inflight, &cookie) != 0;
}

/*
 * A buffered write that did not come from write(2) or writev(2): io_uring,
 * splice, sendfile, and copy_file_range. Its source may be kernel memory or
 * already released, but the page cache has the bytes.
 */
static __always_inline int write_unannounced(struct kiocb *iocb, long long ret)
{
	unsigned long long end = BPF_CORE_READ(iocb, ki_pos);

	// No PID filter: direct writes complete in whatever thread is running.
	if (is_captured_aio(iocb))
		return 0;
	if (end < (unsigned long long)ret) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}
	emit_readback(BPF_CORE_READ(iocb, ki_filp), end - ret, ret);
	return 0;
}

/*
 * Runs at the exit of the function that copied `ret` bytes into the page cache,
 * with the inode lock held. ki_pos has already been advanced past those bytes.
 *
 * The iov_iter says how many source bytes the syscall has consumed in total,
 * which is more than `ret` when O_DIRECT wrote the first part and fell back to
 * the page cache for the rest. Everything not sent yet is sent here.
 */
static __always_inline int write_locked(struct kiocb *iocb,
					struct iov_iter *iter, long long ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct file *file;
	unsigned long long consumed;
	unsigned long long end_offset;
	unsigned int iter_type;
	int vectored = 0;

	if (ret <= 0)
		return 0;
	p = bpf_map_lookup_elem(&pending_write, &key);
	if (!p) {
		p = bpf_map_lookup_elem(&pending_writev, &key);
		vectored = 1;
	}
	file = BPF_CORE_READ(iocb, ki_filp);
	if (!p || (unsigned long long)file != p->target_ptr)
		return write_unannounced(iocb, ret);
	if (!p->lock_ordered)
		return 0;

	consumed = BPF_CORE_READ(iter, iov_offset);
	iter_type = BPF_CORE_READ(iter, iter_type);
	if (iter_type != bpf_core_enum_value(enum iter_type, ITER_UBUF)) {
		struct writev_emit_ctx walk = {};
		unsigned long long left;
		unsigned int segs;

		/*
		 * A single buffer is ITER_UBUF, for writev as well. Anything else
		 * than a segment array here is a kernel this code does not know,
		 * and guessing would record wrong bytes.
		 */
		left = BPF_CORE_READ(iter, nr_segs);
		if (!vectored ||
		    iter_type != bpf_core_enum_value(enum iter_type, ITER_IOVEC) ||
		    left > p->iov_segs ||
		    p->iov_segs > STATEDIFF_VFS_MAX_IOV_SEGS) {
			count_error(SD_VFS_ERROR_INTERNAL, 1);
			return 0;
		}

		// iov_offset is relative to the current segment, so add the rest.
		segs = p->iov_segs - (unsigned int)left;
		walk.key = key;
		p->walked = 0;
		bpf_loop(segs, writev_walk_seg, &walk, 0);
		consumed += p->walked;
	}

	end_offset = BPF_CORE_READ(iocb, ki_pos);
	if (consumed < (unsigned long long)ret || end_offset < consumed) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}

	if (!write_target_live(file, p)) {
		p->base = end_offset - consumed;
		p->emitted = consumed;
		return 0;
	}
	if (vectored)
		emit_writev_bytes(p, key, end_offset - consumed, consumed);
	else
		emit_write_bytes(p, end_offset - consumed, consumed);
	return 0;
}

SEC("fexit/generic_perform_write")
int BPF_PROG(handle_generic_perform_write_ret, struct kiocb *iocb,
	     struct iov_iter *iter)
{
	__u64 ret = 0;

	if (bpf_get_func_ret(ctx, &ret) < 0)
		return 0;
	return write_locked(iocb, iter, (long long)ret);
}

/*
 * iomap_file_buffered_write() takes three arguments on Linux 6.9 and five on
 * 6.17. Only the first two are named here, and the return value comes from
 * bpf_get_func_ret() instead of its position behind the last argument.
 */
SEC("fexit/iomap_file_buffered_write")
int BPF_PROG(handle_iomap_buffered_write_ret, struct kiocb *iocb,
	     struct iov_iter *iter)
{
	__u64 ret = 0;

	if (bpf_get_func_ret(ctx, &ret) < 0)
		return 0;
	return write_locked(iocb, iter, (long long)ret);
}

/*
 * The same for direct writes, which bypass the page cache. This runs in the
 * writing thread, a kernel worker, or softirq. ki_pos is advanced inside the
 * function, and the function frees `dio`, so the kiocb is saved at entry.
 */
SEC("fentry/iomap_dio_complete")
int BPF_PROG(handle_iomap_dio_complete, struct iomap_dio *dio)
{
	unsigned long long key = (unsigned long long)dio;
	unsigned long long iocb = (unsigned long long)BPF_CORE_READ(dio, iocb);

	if (!(BPF_CORE_READ((struct kiocb *)iocb, ki_flags) & IOCB_WRITE) &&
	    !(BPF_CORE_READ(dio, flags) & IOMAP_DIO_WRITE))
		return 0;
	if (bpf_map_update_elem(&dio_iocbs, &key, &iocb, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

SEC("fexit/iomap_dio_complete")
int BPF_PROG(handle_iomap_dio_complete_ret, struct iomap_dio *dio, long ret)
{
	unsigned long long key = (unsigned long long)dio;
	unsigned long long thread = current_key();
	struct statediff_vfs_pending *p;
	unsigned long long *saved;
	struct kiocb *iocb;
	struct file *file;

	saved = bpf_map_lookup_elem(&dio_iocbs, &key);
	if (!saved)
		return 0;
	iocb = (struct kiocb *)*saved;
	bpf_map_delete_elem(&dio_iocbs, &key);
	if (ret <= 0)
		return 0;

	// A synchronous write completes in its own thread.
	if (!BPF_CORE_READ(iocb, ki_complete)) {
		file = BPF_CORE_READ(iocb, ki_filp);
		p = bpf_map_lookup_elem(&pending_write, &thread);
		if (!p)
			p = bpf_map_lookup_elem(&pending_writev, &thread);
		if (p && p->target_ptr == (unsigned long long)file)
			return 0;
	}
	return write_unannounced(iocb, ret);
}

/*
 * Reflinks share blocks between files, so no data passes through the write path.
 * copy_file_range() may also end up here, on filesystems that support it.
 */
SEC("fexit/vfs_clone_file_range")
int BPF_PROG(handle_clone_file_range_ret, struct file *file_in, loff_t pos_in,
	     struct file *file_out, loff_t pos_out, loff_t len,
	     unsigned int remap_flags, loff_t ret)
{
	if (ret > 0 && !filtered_out())
		emit_readback(file_out, pos_out, ret);
	return 0;
}

SEC("fexit/vfs_copy_file_range")
int BPF_PROG(handle_copy_file_range_ret, struct file *file_in, loff_t pos_in,
	     struct file *file_out, loff_t pos_out, size_t len,
	     unsigned int flags, ssize_t ret)
{
	// Without reflinks the copy is a splice, which was captured on its way.
	if (ret > 0 && !filtered_out() &&
	    BPF_CORE_READ(file_in, f_op, remap_file_range))
		emit_readback(file_out, pos_out, ret);
	return 0;
}

/*
 * Reservation. A write whose event does not fit in the ring buffer would be lost
 * after the file has already changed. So each write claims its bytes first, and
 * is refused with ENOSPC if they are not there.
 *
 * Looking at the free space alone is not enough, because two threads can see the
 * same free bytes. in_flight makes the claim atomic: it holds the bytes of every
 * write that has not returned. A write counts twice between sending its events
 * and returning, which can refuse a write too early but never admits one too many.
 */

/*
 * What one event can take besides its payload: the event header, the 8-byte
 * ring-buffer header, and up to 7 bytes of padding.
 */
#define EVENT_OVERHEAD ((STATEDIFF_VFS_EVENT_HEADER_LEN + 8 + 7 + 7) & ~7ULL)

// A need that no ring buffer can meet.
#define NEED_IMPOSSIBLE (~0ULL)

static long writev_need_seg(unsigned int i, void *data)
{
	unsigned long long *key = data;
	struct statediff_vfs_pending *p;
	const struct iovec *vec;
	struct iovec seg;

	p = bpf_map_lookup_elem(&pending_writev, key);
	if (!p)
		return 1;
	vec = (const struct iovec *)p->iov_ptr;
	if (bpf_probe_read_user(&seg, sizeof(seg), &vec[i]) < 0) {
		// Nothing is lost yet. The loss counters judge this one later.
		p->walked = 0;
		return 1;
	}
	if (seg.iov_len > STATEDIFF_VFS_MAX_WRITE_DATA_LEN) {
		p->walked = NEED_IMPOSSIBLE;
		return 1;
	}
	p->walked += seg.iov_len + EVENT_OVERHEAD;
	return 0;
}

/*
 * Upper bound on the ring-buffer bytes this write can use: one event per 4 MiB
 * for write, one per segment for writev, and one more because the lock-held hook
 * and the return hook may split an event between them. A write that is too large
 * to capture can never be met. Zero means there is nothing to reserve.
 */
static __always_inline unsigned long long write_need(
	struct statediff_vfs_pending *p, unsigned long long *key, int vectored)
{
	unsigned int segs;
	unsigned long long chunks;

	if (!vectored) {
		if (!p->size)
			return 0;
		if (p->size > (unsigned long long)STATEDIFF_VFS_MAX_WRITE_CHUNKS *
				      STATEDIFF_VFS_MAX_WRITE_DATA_LEN)
			return NEED_IMPOSSIBLE;
		chunks = (p->size + STATEDIFF_VFS_MAX_WRITE_DATA_LEN - 1) /
			 STATEDIFF_VFS_MAX_WRITE_DATA_LEN;
		return p->size + (chunks + 1) * EVENT_OVERHEAD;
	}

	segs = p->iov_segs;
	if (segs > STATEDIFF_VFS_MAX_IOV_SEGS)
		return NEED_IMPOSSIBLE;
	p->walked = 0;
	bpf_loop(segs, writev_need_seg, key, 0);
	if (!p->walked || p->walked == NEED_IMPOSSIBLE)
		return p->walked;
	return p->walked + EVENT_OVERHEAD;
}

static __always_inline void release_reservation(struct statediff_vfs_pending *p)
{
	if (p->reserved)
		__sync_fetch_and_sub(&in_flight, p->reserved);
	p->reserved = 0;
}

/*
 * A return hook can be missed, for example when more writev calls run at once
 * than the kretprobe has instances for. Give that call's reservation back when
 * the thread writes again, or it would shrink the ring buffer for good.
 */
static __always_inline void release_missed(void *map, unsigned long long *key)
{
	struct statediff_vfs_pending *p = bpf_map_lookup_elem(map, key);

	if (!p)
		return;
	// Nothing was sent for that call, and its result is unknown.
	if (!p->emitted)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	release_reservation(p);
}

/*
 * vfs_write() and vfs_writev() both call this after the entry hook and before
 * they touch the file, so a refusal leaves the file as it was.
 */
SEC("fmod_ret/security_file_permission")
int BPF_PROG(handle_file_permission, struct file *file, int mask, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	unsigned long long limit = ring_size - STATEDIFF_VFS_RING_MARGIN;
	unsigned long long total;
	unsigned long long need;
	int vectored = 0;

	if (ret || !(mask & MAY_WRITE))
		return ret;
	p = bpf_map_lookup_elem(&pending_write, &key);
	if (!p) {
		p = bpf_map_lookup_elem(&pending_writev, &key);
		vectored = 1;
	}
	if (!p || p->reserved || p->target_ptr != (unsigned long long)file)
		return 0;
	// A file without a name is not captured, so it needs no space either.
	if (write_target_unlinked(file))
		return 0;

	need = write_need(p, &key, vectored);
	if (!need)
		return 0;
	if (need >= limit)
		return -ENOSPC;

	total = __sync_fetch_and_add(&in_flight, need) + need;
	if (total + bpf_ringbuf_query(&rb, BPF_RB_AVAIL_DATA) >= limit) {
		__sync_fetch_and_sub(&in_flight, need);
		return -ENOSPC;
	}
	p->reserved = need;
	return 0;
}

// Shared entry path. Remembers which file this thread is writing to.
static __always_inline struct statediff_vfs_pending *save_write(struct file *file,
								loff_t *pos)
{
	struct statediff_vfs_pending *p;
	struct dentry *dentry;
	loff_t offset = 0;

	p = get_scratch(SD_VFS_OP_WRITE);
	if (!p)
		return 0;

	dentry = BPF_CORE_READ(file, f_path.dentry);
	if (!dentry_parent_key(dentry, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;
	if (!dentry_to_key(dentry, &p->object))
		return 0;
	// The name is deliberately not read here; see refresh_target().

	if (pos)
		bpf_probe_read_kernel(&offset, sizeof(offset), pos);
	p->offset = offset;
	p->target_ptr = (unsigned long long)file;
	p->lock_ordered = inode_lock_ordered(BPF_CORE_READ(file, f_inode));
	return p;
}

/*
 * File offset of source byte 0 of a finished write. p->offset is *pos read at
 * entry, but for an O_APPEND write that is the pre-write f_pos (typically 0),
 * not where the bytes land -- the kernel only advances *pos to end-of-write
 * during the write. Back out the true start as end - written. For a normal
 * write that is just the entry offset, so this is always safe.
 */
static __always_inline unsigned long long write_base(
	const struct statediff_vfs_pending *p, const void *pos,
	unsigned long long written)
{
	loff_t end_offset = 0;

	if (pos &&
	    bpf_probe_read_kernel(&end_offset, sizeof(end_offset), pos) == 0 &&
	    (unsigned long long)end_offset >= written)
		return (unsigned long long)end_offset - written;
	return p->offset;
}

/*
 * The offset recorded under the lock must agree with the one the syscall
 * reports. It would not on a kernel whose generic_perform_write() leaves ki_pos
 * for its caller to advance (before Linux 6.5), so fail the batch there rather
 * than ship writes at wrong offsets.
 */
static __always_inline void check_locked_base(
	const struct statediff_vfs_pending *p, unsigned long long base,
	unsigned long long written)
{
	if (p->emitted && p->emitted <= written && p->base != base)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
}

SEC("fentry/vfs_write")
int BPF_PROG(handle_vfs_write, struct file *file, const char *buf,
	     size_t count, loff_t *pos)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	if (filtered_out() || !file)
		return 0;

	p = save_write(file, pos);
	if (!p)
		return 0;
	p->size = count;
	p->buf = buf;
	release_missed(&pending_write, &key);
	if (bpf_map_update_elem(&pending_write, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

SEC("fexit/vfs_write")
int BPF_PROG(handle_vfs_write_ret, struct file *file, const char *buf,
	     size_t count, loff_t *pos, ssize_t ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	unsigned long long base;

	p = bpf_map_lookup_elem(&pending_write, &key);
	if (!p)
		return 0;
	if (ret > 0) {
		base = write_base(p, pos, ret);
		check_locked_base(p, base, ret);
		if (p->emitted < (unsigned long long)ret &&
		    write_target_live(file, p))
			emit_write_bytes(p, base, ret);
	}
	release_reservation(p);
	bpf_map_delete_elem(&pending_write, &key);
	return 0;
}

/*
 * writev(2) and pwritev(2) never pass through vfs_write. They reach the file's
 * ->write_iter via do_writev() -> vfs_writev() -> do_iter_write(), all of which
 * are static (inlined) on this kernel and so invisible to fentry. vfs_writev()
 * is the one symbol that still resolves in kallsyms, and it carries the raw
 * user iovec, so attach there -- otherwise vectored writes (e.g.
 * PostgreSQL flushing multiple WAL pages with pwritev) are silently missed and
 * replay leaves those files empty. The entry probe only stashes the iovec
 * pointer, the file-position pointer, and the segment count, because the exit
 * probe sees nothing but the return value.
 */
static __always_inline int writev_entry(struct file *file,
					const struct iovec *vec,
					unsigned long vlen, loff_t *pos)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	if (filtered_out() || !file || !vec)
		return 0;

	p = save_write(file, pos);
	if (!p)
		return 0;
	p->pos_ptr = (unsigned long long)pos;
	p->iov_ptr = (unsigned long long)vec;
	p->iov_segs = vlen;

	release_missed(&pending_writev, &key);
	if (bpf_map_update_elem(&pending_writev, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

static __always_inline int writev_exit(long long ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	unsigned long long base;

	p = bpf_map_lookup_elem(&pending_writev, &key);
	if (!p)
		return 0;
	if (ret > 0) {
		base = write_base(p, (const void *)p->pos_ptr, ret);
		check_locked_base(p, base, ret);
		if (p->emitted < (unsigned long long)ret &&
		    write_target_live((struct file *)p->target_ptr, p))
			emit_writev_bytes(p, key, base, ret);
	}
	release_reservation(p);
	bpf_map_delete_elem(&pending_writev, &key);
	return 0;
}

/*
 * Used when BTF describes vfs_writev(). Unlike a kretprobe, fexit is never
 * skipped when many calls block at once.
 */
SEC("fentry/vfs_writev")
int BPF_PROG(handle_vfs_writev_fentry, struct file *file,
	     const struct iovec *vec, unsigned long vlen, loff_t *pos)
{
	return writev_entry(file, vec, vlen, pos);
}

SEC("fexit/vfs_writev")
int BPF_PROG(handle_vfs_writev_fexit, struct file *file,
	     const struct iovec *vec, unsigned long vlen, loff_t *pos)
{
	__u64 ret = 0;

	if (bpf_get_func_ret(ctx, &ret) < 0)
		return 0;
	return writev_exit((long long)ret);
}

SEC("kprobe/vfs_writev")
int BPF_KPROBE(handle_vfs_writev, struct file *file, const struct iovec *vec,
	       unsigned long vlen, loff_t *pos)
{
	return writev_entry(file, vec, vlen, pos);
}

SEC("kretprobe/vfs_writev")
int BPF_KRETPROBE(handle_vfs_writev_ret, ssize_t ret)
{
	return writev_exit(ret);
}

/*
 * vfs_truncate() only covers the truncate(2) syscall. ftruncate(2) and
 * open(O_TRUNC) on an existing file reach do_truncate() without going through
 * vfs_truncate (and vfs_truncate itself calls do_truncate), so do_truncate is
 * the single chokepoint that captures all three. For an O_CREAT'd file the
 * kernel skips the truncate, so this never double-fires with the CREATE event.
 */
SEC("fentry/do_truncate")
int BPF_PROG(handle_do_truncate, struct mnt_idmap *idmap, struct dentry *dentry,
	     loff_t length, unsigned int time_attrs, struct file *filp)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	if (filtered_out() || !dentry)
		return 0;

	p = get_scratch(SD_VFS_OP_TRUNCATE);
	if (!p)
		return 0;
	if (!dentry_parent_key(dentry, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;
	if (!dentry_to_key(dentry, &p->object))
		return 0;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}

	p->size = length;
	p->target_ptr = (unsigned long long)dentry;
	p->lock_ordered = inode_lock_ordered(BPF_CORE_READ(dentry, d_inode));
	if (bpf_map_update_elem(&pending_truncate, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

/*
 * do_truncate() holds the inode lock only around notify_change(), so TRUNCATE is
 * sent when that returns. Removing the pending entry is what keeps
 * fexit/do_truncate from sending the event again.
 */
static __always_inline void truncate_locked(struct dentry *dentry, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	p = bpf_map_lookup_elem(&pending_truncate, &key);
	if (!p || !p->lock_ordered ||
	    p->target_ptr != (unsigned long long)dentry)
		return;

	if (ret < 0 || inode_unlinked(BPF_CORE_READ(dentry, d_inode)) ||
	    !refresh_target(dentry, p)) {
		bpf_map_delete_elem(&pending_truncate, &key);
		return;
	}
	emit_pending_event(&pending_truncate, ret);
}

// Emit a CHOWN or a CHMOD with the values that the inode has now.
static __always_inline void emit_attr(unsigned int op, struct dentry *dentry,
				      struct inode *inode)
{
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;

	p = get_scratch(op);
	if (!p)
		return;
	if (!inode_to_key(inode, &p->object))
		return;
	if (dentry_parent_key(dentry, &p->parent) &&
	    dir_is_tracked(&p->parent)) {
		if (!read_dentry_name(dentry, p->name)) {
			count_error(SD_VFS_ERROR_PATH_READ, 1);
			return;
		}
		p->flags = gone_flag(dentry);
	} else if (!inode_is_dir(inode) || !dir_is_tracked(&p->object)) {
		return;
	}
	// Otherwise it is the root of the tree. The name stays empty.

	p->mode = BPF_CORE_READ(inode, i_mode);
	set_owner(p, inode);
	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	fill_common(e, p, 0);
	bpf_ringbuf_submit(e, 0);
}

/*
 * chmod, chown, and utimes come through here as well as truncate. A chown or a
 * write can also clear the setuid bit, which the kernel turns into ATTR_MODE.
 */
SEC("fexit/notify_change")
int BPF_PROG(handle_notify_change_ret, struct mnt_idmap *idmap,
	     struct dentry *dentry, struct iattr *attr,
	     struct inode **delegated_inode, int ret)
{
	unsigned int valid;
	struct inode *inode;
	umode_t type;

	truncate_locked(dentry, ret);

	if (ret < 0 || filtered_out())
		return 0;
	valid = BPF_CORE_READ(attr, ia_valid);
	if (!(valid & (ATTR_MODE | ATTR_UID | ATTR_GID)))
		return 0;
	inode = BPF_CORE_READ(dentry, d_inode);
	if (!inode || inode_unlinked(inode))
		return 0;
	// Sockets and other special files are not captured in the first place.
	type = BPF_CORE_READ(inode, i_mode) & S_IFMT;
	if (type != S_IFREG && type != S_IFDIR && type != S_IFLNK)
		return 0;
	if (valid & (ATTR_UID | ATTR_GID))
		emit_attr(SD_VFS_OP_CHOWN, dentry, inode);
	if ((valid & ATTR_MODE) && type != S_IFLNK)
		emit_attr(SD_VFS_OP_CHMOD, dentry, inode);
	return 0;
}

SEC("fexit/do_truncate")
int BPF_PROG(handle_do_truncate_ret, struct mnt_idmap *idmap,
	     struct dentry *dentry, loff_t length, unsigned int time_attrs,
	     struct file *filp, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	p = bpf_map_lookup_elem(&pending_truncate, &key);
	if (!dentry || !p)
		return 0;
	// Replay would recreate a file that has no name left.
	if (inode_unlinked(BPF_CORE_READ(dentry, d_inode))) {
		bpf_map_delete_elem(&pending_truncate, &key);
		return 0;
	}
	p->flags |= gone_flag(dentry);
	return emit_pending_event(&pending_truncate, ret);
}

/*
 * fallocate(fd, 0, offset, len) can extend i_size without writing any bytes or
 * passing through do_truncate(), so its final size is serialized as TRUNCATE.
 * ZERO_RANGE and PUNCH_HOLE|KEEP_SIZE both make their logical byte range read
 * as zero, so serialize those as ZERO_RANGE without reproducing physical extent
 * allocation.
 *
 * Pure KEEP_SIZE preallocation has no visible effect and is ignored. Other
 * modes can remove, insert, or shift data, so record those as fatal unsupported
 * operations rather than silently emitting an incorrect batch.
 */
SEC("fentry/vfs_fallocate")
int BPF_PROG(handle_vfs_fallocate, struct file *file, int mode, loff_t offset,
	     loff_t len)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct dentry *dentry;

	if (filtered_out() || !file || mode == FALLOC_FL_KEEP_SIZE)
		return 0;

	p = get_scratch(SD_VFS_OP_TRUNCATE);
	if (!p)
		return 0;
	dentry = BPF_CORE_READ(file, f_path.dentry);
	if (!dentry_parent_key(dentry, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;
	if (!dentry_to_key(dentry, &p->object))
		return 0;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}

	p->mode = (unsigned int)mode;
	p->offset = offset;
	p->size = len;
	p->target_ptr = (unsigned long long)file;
	p->lock_ordered = inode_lock_ordered(BPF_CORE_READ(file, f_inode));
	if (bpf_map_update_elem(&pending_fallocate, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

static __always_inline int fallocate_zeroes_range(unsigned int mode)
{
	return mode == FALLOC_FL_ZERO_RANGE ||
	       mode == (FALLOC_FL_ZERO_RANGE | FALLOC_FL_KEEP_SIZE) ||
	       mode == (FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE);
}

/*
 * No shared function ends a fallocate with the inode lock held, but ext4, F2FS,
 * and XFS all call file_modified() after taking the lock and before touching the
 * file. The event is therefore sent here as tentative, which fixes its place
 * among the other mutations, and fexit/vfs_fallocate commits or aborts it.
 */
SEC("fexit/file_modified")
int BPF_PROG(handle_file_modified_ret, struct file *file, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;
	unsigned long long i_size;
	unsigned long long end;
	struct inode *inode;

	p = bpf_map_lookup_elem(&pending_fallocate, &key);
	if (!p || !p->lock_ordered || p->tentative || ret ||
	    p->target_ptr != (unsigned long long)file)
		return 0;
	if (p->mode && !fallocate_zeroes_range(p->mode))
		return 0;
	inode = BPF_CORE_READ(file, f_inode);
	if (!inode)
		return 0;
	if (inode_unlinked(inode) ||
	    !refresh_target(BPF_CORE_READ(file, f_path.dentry), p)) {
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	fill_common(e, p, 0);
	e->mode = 0;
	e->cookie = key;
	e->flags |= SD_VFS_EVENT_F_TENTATIVE;
	if (p->mode) {
		e->op = SD_VFS_OP_ZERO_RANGE;
		if (p->mode & FALLOC_FL_KEEP_SIZE)
			e->flags |= SD_VFS_ZERO_RANGE_F_KEEP_SIZE;
	} else {
		// The size this call will leave behind, if it succeeds.
		i_size = BPF_CORE_READ(inode, i_size);
		end = p->offset + p->size;
		e->offset = 0;
		e->size = end > i_size ? end : i_size;
	}
	bpf_ringbuf_submit(e, 0);
	p->tentative = 1;
	return 0;
}

SEC("fexit/vfs_fallocate")
int BPF_PROG(handle_vfs_fallocate_ret, struct file *file, int mode,
	     loff_t offset, loff_t len, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct inode *inode;

	p = bpf_map_lookup_elem(&pending_fallocate, &key);
	if (!p)
		return 0;
	if (p->tentative) {
		emit_control(ret < 0 ? SD_VFS_OP_FALLOC_ABORT :
			     SD_VFS_OP_FALLOC_COMMIT, key, ret, 0);
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	if (ret < 0 || write_target_unlinked(file)) {
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	if (p->mode != 0 && !fallocate_zeroes_range(p->mode)) {
		count_error(SD_VFS_ERROR_FALLOCATE_UNSUPPORTED, 1);
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	if (p->lock_ordered) {
		/*
		 * Success without file_modified() means nothing changed. ext4 on
		 * Linux 6.9 does that for a hole that starts past the end of the
		 * file. Sending it now, without the lock, could zero bytes that
		 * another thread has appended since. No other mode has such a
		 * shortcut.
		 */
		if (!(p->mode & FALLOC_FL_PUNCH_HOLE))
			count_error(SD_VFS_ERROR_INTERNAL, 1);
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	p->flags = gone_flag(BPF_CORE_READ(file, f_path.dentry));
	if (p->mode != 0) {
		p->op = SD_VFS_OP_ZERO_RANGE;
		if (p->mode & FALLOC_FL_KEEP_SIZE)
			p->flags |= SD_VFS_ZERO_RANGE_F_KEEP_SIZE;
		p->mode = 0;
		return emit_pending_event(&pending_fallocate, ret);
	}

	inode = BPF_CORE_READ(file, f_inode);
	if (!inode) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		bpf_map_delete_elem(&pending_fallocate, &key);
		return 0;
	}
	p->offset = 0;
	p->size = BPF_CORE_READ(inode, i_size);
	return emit_pending_event(&pending_fallocate, ret);
}

// Directory-entry removals. Both stage through save_child_op.
SEC("fentry/vfs_unlink")
int BPF_PROG(handle_vfs_unlink, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, struct inode **delegated_inode)
{
	return save_child_op(&pending_unlink, SD_VFS_OP_UNLINK, dir, dentry, 0);
}

SEC("fexit/vfs_unlink")
int BPF_PROG(handle_vfs_unlink_ret, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry, struct inode **delegated_inode, int ret)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;

	// The caller of vfs_unlink() keeps the inode alive until it returns.
	p = bpf_map_lookup_elem(&pending_unlink, &key);
	if (p && ret >= 0 &&
	    inode_unlinked((struct inode *)p->target_ptr))
		p->flags |= SD_VFS_EVENT_F_LAST_LINK;
	return emit_pending_event(&pending_unlink, ret);
}

SEC("fentry/vfs_rmdir")
int BPF_PROG(handle_vfs_rmdir, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry)
{
	return save_child_op(&pending_rmdir, SD_VFS_OP_RMDIR, dir, dentry, 0);
}

/*
 * vfs_rmdir() gained a delegated_inode argument in Linux 7.0, so the return
 * value is taken from bpf_get_func_ret() rather than from its position.
 */
SEC("fexit/vfs_rmdir")
int BPF_PROG(handle_vfs_rmdir_ret, struct mnt_idmap *idmap, struct inode *dir,
	     struct dentry *dentry)
{
	struct statediff_vfs_pending *p;
	unsigned long long key = current_key();
	__u64 rv = 0;
	int ret = -1;

	if (bpf_get_func_ret(ctx, &rv) == 0)
		ret = (int)rv;
	else
		count_error(SD_VFS_ERROR_INTERNAL, 1);

	p = bpf_map_lookup_elem(&pending_rmdir, &key);
	/*
	 * The parent is already known to be tracked, so the directory itself
	 * should have been tracked by its own mkdir. A miss therefore means
	 * that mkdir was never observed and the subtree's contents were never
	 * captured, which is capture loss and is counted as such.
	 *
	 * The map is written only from here, fexit/vfs_mkdir, fexit/vfs_rename
	 * and the startup seed, so no benign miss remains: a directory moved
	 * into the tree from outside is failed closed separately, by the
	 * userspace RENAME handler.
	 */
	if (p && ret >= 0 &&
	    bpf_map_delete_elem(&tracked_dirs, &p->object) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return emit_pending_event(&pending_rmdir, ret);
}

// A rename is captured when either side is in scope. Moving a file out of the
// tree is a deletion and moving one in is a creation, so checking only the
// source would miss half of them.
SEC("fentry/vfs_rename")
int BPF_PROG(handle_vfs_rename, struct renamedata *rd)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct dentry *old_dentry;
	struct dentry *new_dentry;
	struct inode *inode;
	int old_tracked;
	int new_tracked;

	if (filtered_out() || !rd)
		return 0;

	p = get_scratch(SD_VFS_OP_RENAME);
	if (!p)
		return 0;

	old_dentry = BPF_CORE_READ(rd, old_dentry);
	new_dentry = BPF_CORE_READ(rd, new_dentry);

	/*
	 * The parent directories are derived from the dentries rather than read
	 * out of renamedata. Its old_dir/new_dir inode fields were replaced by
	 * old_parent/new_parent dentries in later kernels, so naming either one
	 * directly only compiles against a single kernel generation. d_parent is
	 * present in both and yields the same inode.
	 */
	if (!dentry_parent_key(old_dentry, &p->parent))
		return 0;
	if (!dentry_parent_key(new_dentry, &p->new_parent))
		return 0;

	old_tracked = dir_is_tracked(&p->parent);
	if (!old_tracked) {
		new_tracked = dir_is_tracked(&p->new_parent);
		if (!new_tracked)
			return 0;
	}

	if (!dentry_to_key(old_dentry, &p->object))
		return 0;
	// The file that this rename replaces, if any.
	inode = BPF_CORE_READ(new_dentry, d_inode);
	inode_to_key(inode, &p->new_object);
	p->target_ptr = (unsigned long long)inode;
	p->source_ptr = (unsigned long long)old_dentry;
	p->is_dir = dentry_is_dir(old_dentry);
	p->flags = BPF_CORE_READ(rd, flags);
	if (!old_tracked)
		p->flags |= SD_VFS_EVENT_F_FOREIGN;
	inode = BPF_CORE_READ(old_dentry, d_inode);
	p->mode = BPF_CORE_READ(inode, i_mode);
	set_owner(p, inode);
	if (!read_dentry_name(old_dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}
	if (!read_dentry_name(new_dentry, p->new_name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}

	if (bpf_map_update_elem(&pending_rename, &key, p, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

static __always_inline int rename_done(int ret)
{
	struct statediff_vfs_pending *p;
	unsigned long long key = current_key();
	unsigned char tracked = 1;
	int old_tracked;
	int new_tracked;

	p = bpf_map_lookup_elem(&pending_rename, &key);
	if (!p)
		return 0;
	if (ret >= 0 && p->is_dir) {
		new_tracked = dir_is_tracked(&p->new_parent);
		if (new_tracked) {
			if (bpf_map_update_elem(&tracked_dirs, &p->object, &tracked,
						BPF_ANY) < 0)
				count_error(SD_VFS_ERROR_INTERNAL, 1);
		} else {
			old_tracked = dir_is_tracked(&p->parent);
			// A miss means the directory was never tracked; see
			// fexit/vfs_rmdir.
			if (old_tracked &&
			    bpf_map_delete_elem(&tracked_dirs, &p->object) < 0)
				count_error(SD_VFS_ERROR_INTERNAL, 1);
		}
	}
	if (p->target_ptr && inode_unlinked((struct inode *)p->target_ptr))
		p->flags |= SD_VFS_EVENT_F_LAST_LINK;
	return emit_pending_event(&pending_rename, ret);
}

/*
 * vfs_rename() moves the dentry with the inode still locked. RENAME is sent from
 * there, because a write that starts right after the unlock is already recorded
 * under the new name and must not get ahead of it.
 */
SEC("fexit/d_move")
int BPF_PROG(handle_d_move_ret, struct dentry *dentry)
{
	unsigned long long key = current_key();
	struct statediff_vfs_pending *p;
	struct inode *inode;

	p = bpf_map_lookup_elem(&pending_rename, &key);
	if (!p)
		return 0;
	inode = BPF_CORE_READ(dentry, d_inode);
	if (p->source_ptr != (unsigned long long)dentry ||
	    !inode_lock_ordered(inode))
		return 0;
	return rename_done(0);
}

SEC("fexit/vfs_rename")
int BPF_PROG(handle_vfs_rename_ret, struct renamedata *rd, int ret)
{
	return rename_done(ret);
}

/*
 * A writable shared mmap is the doorway for content that never passes through a
 * write syscall. The app stores straight into the mapped page-cache pages, and
 * no VFS hook ever fires. Record the file's inode in mmap_files (the writeback
 * hook keys off it) and teach userspace the inode->path via an MMAP event so it
 * can pread() those bytes at capture time. security_mmap_file() is the LSM
 * chokepoint every mmap(2) passes through, carrying the file plus prot/flags.
 */
static __always_inline int track_mapping(struct file *file)
{
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;
	struct dentry *dentry;
	struct inode *inode;
	unsigned char tracked = 1;
	umode_t mode;

	if (filtered_out())
		return 0;

	p = get_scratch(SD_VFS_OP_MMAP);
	if (!p)
		return 0;

	dentry = BPF_CORE_READ(file, f_path.dentry);
	if (!dentry_parent_key(dentry, &p->parent))
		return 0;
	if (!dir_is_tracked(&p->parent))
		return 0;

	inode = BPF_CORE_READ(dentry, d_inode);
	if (!inode)
		return 0;
	mode = BPF_CORE_READ(inode, i_mode);
	if ((mode & S_IFMT) != S_IFREG)
		return 0;
	if (!inode_to_key(inode, &p->object))
		return 0;
	if (!read_dentry_name(dentry, p->name)) {
		count_error(SD_VFS_ERROR_PATH_READ, 1);
		return 0;
	}

	p->flags = gone_flag(dentry);

	if (bpf_map_update_elem(&mmap_files, &p->object, &tracked, BPF_ANY) < 0) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return 0;
	}
	fill_common(e, p, 0);
	bpf_ringbuf_submit(e, 0);
	return 0;
}

SEC("fentry/security_mmap_file")
int BPF_PROG(handle_security_mmap_file, struct file *file, unsigned long prot,
	     unsigned long flags)
{
	unsigned long mtype = flags & MAP_TYPE;

	if (!file || !(prot & PROT_WRITE))
		return 0;
	if (mtype != MAP_SHARED && mtype != MAP_SHARED_VALIDATE)
		return 0;
	return track_mapping(file);
}

// A read-only shared mapping can be made writable later.
SEC("fentry/security_file_mprotect")
int BPF_PROG(handle_security_file_mprotect, struct vm_area_struct *vma,
	     unsigned long reqprot, unsigned long prot)
{
	struct file *file;

	if (!(prot & PROT_WRITE) ||
	    !(BPF_CORE_READ(vma, vm_flags) & VM_SHARED))
		return 0;
	file = BPF_CORE_READ(vma, vm_file);
	return file ? track_mapping(file) : 0;
}

/*
 * Where a large folio records its extent moved between kernel versions, so it
 * is probed through CO-RE flavors instead of being named directly. Declaring
 * both shapes locally keeps the program compilable on either kernel, and
 * bpf_core_field_exists() resolves against the running one at load time.
 */
struct folio___nrpages {
	unsigned int _folio_nr_pages;
} __attribute__((preserve_access_index));

struct folio___flags1 {
	unsigned long _flags_1;
} __attribute__((preserve_access_index));

/*
 * folio->flags is an unsigned long up to Linux 6.17. Linux 6.18 wrapped it in
 * memdesc_flags_t, a struct with the same word in its member f. Naming the
 * field directly would not compile against one of the two, and a binary built
 * on one would not load on the other.
 */
struct memdesc_flags___word {
	unsigned long f;
};

struct folio___memdesc {
	struct memdesc_flags___word flags;
} __attribute__((preserve_access_index));

struct folio___word {
	unsigned long flags;
} __attribute__((preserve_access_index));

static __always_inline unsigned long folio_flags(struct folio *folio)
{
	struct folio___memdesc *wrapped = (void *)folio;
	struct folio___word *plain = (void *)folio;

	if (bpf_core_field_exists(wrapped->flags))
		return BPF_CORE_READ(wrapped, flags.f);
	return BPF_CORE_READ(plain, flags);
}

/*
 * folio_size() in BPF. PG_head marks a multi-page large folio, whose extent is
 * held either as a page count or as an order in the low byte of _flags_1. An
 * order-0 folio is a single PAGE_SIZE page.
 */
static __always_inline unsigned long long folio_size_bytes(struct folio *folio)
{
	struct folio___nrpages *by_count = (void *)folio;
	struct folio___flags1 *by_order = (void *)folio;
	unsigned long flags = folio_flags(folio);

	if (!(flags & (1UL << PG_head)))
		return 1ULL << PAGE_SHIFT;

	if (bpf_core_field_exists(by_count->_folio_nr_pages))
		return (unsigned long long)BPF_CORE_READ(by_count,
							_folio_nr_pages)
			<< PAGE_SHIFT;

	if (bpf_core_field_exists(by_order->_flags_1))
		return 1ULL << (PAGE_SHIFT +
				(BPF_CORE_READ(by_order, _flags_1) & 0xff));

	/*
	 * The extent of this folio cannot be determined on this kernel.
	 * Reporting a single page would silently truncate the snapshot to the
	 * first PAGE_SIZE bytes of a larger dirty range, so the batch is failed
	 * instead. Returning zero also suppresses the read in snapshot_range().
	 */
	count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

/*
 * The convergence point for content written by mmap stores (and io_uring/splice
 * buffered writes). Every dirty page-cache folio transitions through here on its
 * way to the block layer. We emit only a {inode, offset, length} notice -- never
 * the bytes -- and let userspace pread() the page cache, which already holds the
 * mmap-written content. Scope is mmap_files membership (by inode), NOT pid,
 * because userspace forces the flush via sync_file_range(). This runs in the
 * capturer's own context and a pid filter would drop exactly these events.
 */
SEC("fentry/__folio_start_writeback")
int BPF_PROG(handle_folio_start_writeback, struct folio *folio, bool keep_write)
{
	struct statediff_vfs_pending *p;
	struct statediff_vfs_event *e;
	struct address_space *mapping;
	struct inode *host;
	struct statediff_vfs_inode_key key = {};

	if (!folio)
		return 0;
	mapping = BPF_CORE_READ(folio, mapping);
	if (!mapping || ((unsigned long)mapping & PAGE_MAPPING_FLAGS))
		return 0;

	host = BPF_CORE_READ(mapping, host);
	if (!inode_to_key(host, &key))
		return 0;
	if (!bpf_map_lookup_elem(&mmap_files, &key) || inode_unlinked(host))
		return 0;

	p = get_scratch(SD_VFS_OP_WRITEBACK);
	if (!p)
		return 0;
	p->object = key;
	p->offset = (unsigned long long)BPF_CORE_READ(folio, index) << PAGE_SHIFT;
	p->size = folio_size_bytes(folio);

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return 0;
	}
	fill_common(e, p, 0);
	bpf_ringbuf_submit(e, 0);
	return 0;
}

/*
 * ---------------------------------------------------------------------------
 * libaio write capture via io_submit_one (submit) and aio_complete_rw (done)
 * ---------------------------------------------------------------------------
 *
 * InnoDB (and any libaio writer) submits data-file page writes via
 * io_submit(IOCB_CMD_PWRITE), which runs io_submit_one -> __io_submit_one ->
 * aio_write -> call_write_iter -> <fs>_file_write_iter. That path never touches
 * vfs_write/vfs_writev, so without a hook here the in-place page overwrites are
 * invisible and replay keeps stale bytes (matching file size but wrong content
 * -- the subtle failure mode).
 *
 * The obvious hook, aio_write (the libaio write entry point), does not work. It
 * is static with a single caller and the compiler inlines it into
 * __io_submit_one.constprop.0, so its out-of-line symbol -- where an fexit
 * trampoline attaches -- is never executed. We hook io_submit_one instead. It is
 * filesystem-agnostic (above the VFS/fs split), libaio-only (io_uring uses a
 * different path), and a live out-of-line symbol. It costs us two things
 * aio_write gave for free, both resolved at completion.
 *   - No struct file* (only a raw fd). The path is resolved from kiocb->ki_filp
 *     in aio_complete_rw, where it is still valid.
 *   - No kiocb yet (req is allocated later). The request is found by the *user
 *     iocb pointer*, which __io_submit_one stores into aio_kiocb.ki_res.obj
 *     before issuing the op, so aio_complete_rw recovers it from the kiocb.
 *
 * Entry only registers the request. Exit runs after the kernel has imported the
 * IOCB/iovec and faulted or pinned the write payload, so that is where the
 * non-faulting BPF reads and DIO_SUBMIT events happen.
 *
 * The request can complete before exit, always for a buffered write and now and
 * then for a direct one. From then on the service may reuse the iocb and the
 * buffer, so whatever exit reads there cannot be trusted. The completion then
 * asks for a read-back of the range instead, and exit takes the staged bytes back
 * with DIO_DROP. The state in dio_inflight decides which of the two comes first.
 */

// Not an error. The other arguments of dio_error() are enum statediff_vfs_error.
#define DIO_NO_SCRATCH 0xffffU

/*
 * Count that a payload could not be staged. That is no loss if the request has
 * completed in the meantime. It is a separate function to keep its branches out
 * of the loop over the segments.
 */
static __noinline int dio_error(unsigned long long id, unsigned int error)
{
	unsigned long long key = current_key();
	unsigned long long *iocb = bpf_map_lookup_elem(&staging_aio, &key);
	unsigned long long *value;

	value = iocb ? bpf_map_lookup_elem(&dio_inflight, iocb) : 0;
	if (!value || *value != (id << DIO_STATE_BITS | DIO_SUBMITTING))
		return 0;
	if (error == DIO_NO_SCRATCH)
		__sync_val_compare_and_swap(
			value, id << DIO_STATE_BITS | DIO_SUBMITTING,
			id << DIO_STATE_BITS | DIO_NOT_STAGED);
	else if (error == SD_VFS_ERROR_DIO_IOCB_READ)
		count_error(SD_VFS_ERROR_DIO_IOCB_READ, 1);
	else if (error == SD_VFS_ERROR_DIO_IOVEC_READ)
		count_error(SD_VFS_ERROR_DIO_IOVEC_READ, 1);
	else if (error == SD_VFS_ERROR_DIO_PAYLOAD_READ)
		count_error(SD_VFS_ERROR_DIO_PAYLOAD_READ, 1);
	else
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

/*
 * Stage one DIO segment by copying [base, base+len) from the submitter's buffer
 * into a buffer of event_scratch and ship it as a DIO_SUBMIT event tagged with
 * the request id and absolute file offset. Returns bytes emitted, or 0 on any
 * failure, which is counted here. Mirrors the vfs_write staging path, including the > STATEDIFF_VFS_MAX_WRITE_DATA_LEN clamp.
 */
static __always_inline unsigned int dio_emit_one(struct statediff_vfs_pending *p,
						 unsigned long long cookie,
						 unsigned long long offset,
						 const void *base,
						 unsigned long long len)
{
	struct statediff_vfs_event_storage *storage;
	struct statediff_vfs_event *e;
	unsigned long long *busy;
	int lost;
	unsigned int chunk;
	int truncated;

	if (len == 0)
		return 0;
	truncated = len > STATEDIFF_VFS_MAX_WRITE_DATA_LEN;
	chunk = truncated ? STATEDIFF_VFS_MAX_WRITE_DATA_LEN : (unsigned int)len;
	if (!chunk || chunk > STATEDIFF_VFS_MAX_WRITE_DATA_LEN)
		return 0;

	storage = claim_event_scratch(&busy);
	if (!storage) {
		dio_error(cookie, DIO_NO_SCRATCH);
		return 0;
	}
	e = (struct statediff_vfs_event *)storage;

	if (read_user_chunk(storage, chunk, base) < 0) {
		release_event_scratch(busy);
		dio_error(cookie, SD_VFS_ERROR_DIO_PAYLOAD_READ);
		return 0;
	}

	fill_common(e, p, chunk);
	e->cookie = cookie;
	e->offset = offset;
	e->size = chunk;
	e->data_len = chunk;
	if (truncated)
		e->flags |= SD_VFS_EVENT_F_TRUNCATED;

	lost = bpf_ringbuf_output(&rb, storage,
				  STATEDIFF_VFS_EVENT_HEADER_LEN + chunk,
				  0) < 0;
	release_event_scratch(busy);
	if (lost) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return 0;
	}
	return chunk;
}

/*
 * bpf_loop() body for a vectored libaio write (IOCB_CMD_PWRITEV). It emits one
 * DIO_SUBMIT per user iovec segment, each at its own contiguous file offset.
 * Like writev_emit_seg, c->emitted only ever feeds a stored file offset (never
 * a copy length or a branch), so it stays verifier-"safety-irrelevant" and the
 * loop body verifies once instead of being simulated 4 MiB at a time.
 */
struct dio_seg_ctx {
	struct statediff_vfs_pending *p;
	const struct iovec *iov;
	unsigned long long cookie;
	unsigned long long pos;
	unsigned long long emitted;
	unsigned int failed;
};

static long dio_emit_seg(unsigned int i, void *data)
{
	struct dio_seg_ctx *c = data;
	struct iovec seg;
	unsigned long long seg_len;
	unsigned int got;

	if (bpf_probe_read_user(&seg, sizeof(seg), &c->iov[i]) < 0) {
		dio_error(c->cookie, SD_VFS_ERROR_DIO_IOVEC_READ);
		c->failed = 1;
		return 1;
	}
	seg_len = (unsigned long long)seg.iov_len;
	if (seg_len == 0)
		return 0;
	got = dio_emit_one(c->p, c->cookie, c->pos + c->emitted,
			   (const void *)seg.iov_base, seg_len);
	if (!got || (unsigned long long)got != seg_len) {
		c->failed = 1;
		return 1;
	}
	c->emitted += got;
	return 0;
}

/*
 * Emit a DIO_COMPLETE for a registered write, resolving the target path from the
 * kiocb's file at completion time. ki_filp is still valid here (fput runs after
 * ki_complete), so we turn it into a (parent inode key, dentry name) pair -- the
 * same currency every other op speaks -- and userspace resolves it to a tree-
 * relative path. An untracked parent leaves the name empty, telling userspace to
 * drop the staged bytes. The event is built directly in the ring buffer, NOT via
 * the `scratch` entry of the thread, because this hook can run in softirq (async
 * O_DIRECT) and must not race a task-context program mid-scratch. Only kernel
 * reads and a hash lookup happen here, all softirq-safe.
 */
static __always_inline void dio_emit_complete(struct kiocb *kiocb,
					      unsigned long long cookie,
					      long long res)
{
	struct statediff_vfs_inode_key parent = {};
	struct statediff_vfs_inode_key object = {};
	struct statediff_vfs_event *e;
	struct file *file;
	struct dentry *dentry;
	char name[STATEDIFF_VFS_NAME_LEN] = {};
	int have_name = 0;

	file = BPF_CORE_READ(kiocb, ki_filp);
	dentry = file ? BPF_CORE_READ(file, f_path.dentry) : 0;
	/*
	 * A deleted file leaves the name empty too. The event must still be sent,
	 * or the staged write would wait forever and clash with the next one that
	 * uses the same iocb.
	 */
	if (dentry && !write_target_unlinked(file) &&
	    dentry_parent_key(dentry, &parent) && dir_is_tracked(&parent)) {
		inode_to_key(BPF_CORE_READ(file, f_inode), &object);
		have_name = read_dentry_name(dentry, name);
		if (!have_name)
			count_error(SD_VFS_ERROR_PATH_READ, 1);
	}

	e = reserve_empty_event();
	if (!e) {
		count_error(SD_VFS_ERROR_RINGBUF_DROP, 1);
		return;
	}
	__builtin_memset(e, 0, STATEDIFF_VFS_EVENT_HEADER_LEN);
	e->op = SD_VFS_OP_DIO_COMPLETE;
	e->ret = res;
	e->cookie = cookie;
	if (have_name) {
		e->parent = parent;
		e->object = object;
		e->flags = gone_flag(dentry);
		__builtin_memcpy(e->name, name, sizeof(name));
	}
	bpf_ringbuf_submit(e, 0);
}

/*
 * Entry side. Register the request before the kernel touches its user memory. We
 * intentionally do not inspect the IOCB here, because bpf_probe_read_user()
 * cannot fault and this is the point at which its page may still be absent.
 * aio_complete_rw filters candidates with IOCB_WRITE from the kernel kiocb, while
 * fexit filters them from the now-faulted user IOCB. compat (32-bit) IOCBs have a
 * different layout and are skipped.
 */
SEC("fentry/io_submit_one")
int BPF_PROG(handle_io_submit_one, struct kioctx *ioctx, struct iocb *user_iocb,
	     bool compat)
{
	unsigned long long iocb = (unsigned long long)user_iocb;
	unsigned long long key = current_key();
	unsigned long long value;
	unsigned long long id;

	if (filtered_out() || !user_iocb || compat)
		return 0;

	id = __sync_fetch_and_add(&dio_last_id, 1) + 1;
	value = id << DIO_STATE_BITS | DIO_SUBMITTING;
	if (bpf_map_update_elem(&dio_inflight, &iocb, &value, BPF_ANY) < 0 ||
	    bpf_map_update_elem(&pending_aio, &key, &id, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	return 0;
}

/*
 * Stage the payload of a write. Returns 1 if there is one, 0 if this is another
 * kind of request, and -1 if the payload could not be read, which dio_error() has
 * then counted if it matters. `*emitted` must not decide a branch, or the verifier
 * would follow its value through every round of the loop in dio_emit_seg().
 */
static __always_inline int dio_stage(struct iocb *user_iocb,
				     unsigned long long id,
				     unsigned long long *emitted)
{
	struct statediff_vfs_pending *p;
	struct dio_seg_ctx c = {};
	struct iocb ib;

	if (bpf_probe_read_user(&ib, sizeof(ib), user_iocb) < 0) {
		dio_error(id, SD_VFS_ERROR_DIO_IOCB_READ);
		return -1;
	}
	if (ib.aio_lio_opcode != IOCB_CMD_PWRITE &&
	    ib.aio_lio_opcode != IOCB_CMD_PWRITEV)
		return 0;

	p = get_scratch(SD_VFS_OP_DIO_SUBMIT);
	if (!p)
		return -1;
	p->offset = ib.aio_offset;

	if (ib.aio_lio_opcode == IOCB_CMD_PWRITE) {
		unsigned int got = 0;

		if (ib.aio_nbytes)
			got = dio_emit_one(p, id, ib.aio_offset,
					   (const void *)ib.aio_buf,
					   ib.aio_nbytes);
		*emitted = got;
		return (unsigned long long)got == ib.aio_nbytes ? 1 : -1;
	}

	if (ib.aio_nbytes > STATEDIFF_VFS_MAX_IOV_SEGS) {
		dio_error(id, SD_VFS_ERROR_INTERNAL);
		return -1;
	}
	c.p = p;
	c.iov = (const struct iovec *)ib.aio_buf;
	c.cookie = id;
	c.pos = ib.aio_offset;
	if (bpf_loop((unsigned int)ib.aio_nbytes, dio_emit_seg, &c, 0) < 0) {
		dio_error(id, SD_VFS_ERROR_INTERNAL);
		return -1;
	}
	*emitted = c.emitted;
	return c.failed ? -1 : 1;
}

/*
 * Exit side. A successful native-AIO write has already passed the kernel's
 * copy/import and, for ext4 iomap direct I/O, GUP. Read and emit its payload now.
 * DIO_SUBMIT_DONE is emitted only after every segment was captured. Any IOCB,
 * iovec, or payload failure emits DIO_ABORT and makes userspace reject the batch.
 */
SEC("fexit/io_submit_one")
int BPF_PROG(handle_io_submit_one_exit, struct kioctx *ioctx,
	     struct iocb *user_iocb, bool compat, int ret)
{
	unsigned long long iocb = (unsigned long long)user_iocb;
	unsigned long long key = current_key();
	unsigned long long submitting;
	unsigned long long *value;
	unsigned long long emitted = 0;
	unsigned long long id;
	int staged;

	value = bpf_map_lookup_elem(&pending_aio, &key);
	if (!value)
		return 0;
	id = *value;
	bpf_map_delete_elem(&pending_aio, &key);
	if (ret < 0) {
		// There is no completion after a failed submission.
		bpf_map_delete_elem(&dio_inflight, &iocb);
		return 0;
	}

	submitting = id << DIO_STATE_BITS | DIO_SUBMITTING;
	value = bpf_map_lookup_elem(&dio_inflight, &iocb);
	if (!value || *value != submitting)
		return 0;

	if (bpf_map_update_elem(&staging_aio, &key, &iocb, BPF_ANY) < 0)
		count_error(SD_VFS_ERROR_INTERNAL, 1);
	staged = dio_stage(user_iocb, id, &emitted);
	bpf_map_delete_elem(&staging_aio, &key);
	if (staged > 0 &&
	    emit_control(SD_VFS_OP_DIO_SUBMIT_DONE, id, 0, emitted) < 0)
		return 0;

	// Reads change state as well, and their completion removes them.
	value = bpf_map_lookup_elem(&dio_inflight, &iocb);
	if (!value ||
	    __sync_val_compare_and_swap(value, submitting,
					id << DIO_STATE_BITS | DIO_STAGED) !=
		    submitting) {
		emit_control(SD_VFS_OP_DIO_DROP, id, 0, 0);
		return 0;
	}
	if (staged < 0)
		emit_control(SD_VFS_OP_DIO_ABORT, id, -1, 0);
	return 0;
}

/*
 * Completion side. aio_prep_rw() installs aio_complete_rw as ki_complete for
 * native-AIO reads and writes. fentry registered both because it could not
 * safely inspect user memory, so use the kernel-owned IOCB_WRITE flag to discard
 * reads. The service cannot see the completion before this function has run.
 */
SEC("fentry/aio_complete_rw")
int BPF_PROG(handle_aio_complete_rw, struct kiocb *kiocb, long res)
{
	unsigned long long *value;
	unsigned long long iocb;
	unsigned long long old;
	unsigned long long end;

	if (!kiocb)
		return 0;
	iocb = BPF_CORE_READ((struct aio_kiocb *)kiocb, ki_res.obj);
	value = bpf_map_lookup_elem(&dio_inflight, &iocb);
	if (!value)
		return 0;
	old = *value;
	if ((old & DIO_COMPLETED_EARLY) == DIO_SUBMITTING)
		old = __sync_val_compare_and_swap(value, old,
						  old | DIO_COMPLETED_EARLY);
	bpf_map_delete_elem(&dio_inflight, &iocb);
	if (!(BPF_CORE_READ(kiocb, ki_flags) & IOCB_WRITE))
		return 0;

	if ((old & DIO_COMPLETED_EARLY) == DIO_STAGED) {
		dio_emit_complete(kiocb, old >> DIO_STATE_BITS, res);
		return 0;
	}
	if (res <= 0)
		return 0;
	end = BPF_CORE_READ(kiocb, ki_pos);
	if (end < (unsigned long long)res) {
		count_error(SD_VFS_ERROR_INTERNAL, 1);
		return 0;
	}
	emit_readback(BPF_CORE_READ(kiocb, ki_filp), end - res, res);
	return 0;
}
