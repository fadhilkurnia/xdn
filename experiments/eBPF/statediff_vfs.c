// SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause)
#define _GNU_SOURCE
#include <dirent.h>
#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <time.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/vfs.h>
#include <unistd.h>
#include <bpf/bpf.h>
#include <bpf/btf.h>
#include <bpf/libbpf.h>
#include <zstd.h>
#include "known_bytes.h"
#include "statediff_vfs.h"
#include "statediff_vfs.skel.h"

#ifndef RENAME_NOREPLACE
#define RENAME_NOREPLACE (1U << 0)
#endif

#define KERNEL_MINORBITS 20
#define ARRAY_SIZE(a) (sizeof(a) / sizeof((a)[0]))

// How long a capture waits for an fallocate that is still running.
#define FALLOC_WAIT_MS 10000

static volatile sig_atomic_t exiting;

/*
 * Capture of writable-shared mmap content (SQLite's WAL-index/shm being the
 * motivating case). When on, each capture calls sync_file_range() on every
 * mmap'd file and reads the resulting writeback ranges out of the page
 * cache. That is the only way those bytes are seen -- mmap stores never reach
 * a VFS write hook -- but it also puts a flush barrier plus a userspace read
 * on the capture path. Off by default because it costs real latency. Turn it
 * on with --mmap-snapshot whenever capture completeness matters.
 */
static int mmap_snapshot = 0;

/*
 * Send write, truncate, create, and fallocate events while the kernel still
 * holds the inode lock, so that replay order equals mutation order. On unless
 * --no-lock-order is given. The payload copy then happens under the lock, which
 * makes other writers of the same file wait longer.
 */
static int lock_order = 1;

// Drop changes to files that are deleted later in the same batch.
static int prune = 1;

// Send batches as zstd frames when that makes them smaller.
static int compress_batches = 0;
#define ZSTD_LEVEL 1

// Memory for the content that lets a WRITE hold only the bytes that differ.
static unsigned long coalesce_cache = 64UL << 20;

// Ring buffer bytes. A small ring makes it easy to test what happens when full.
static unsigned long ring_size = STATEDIFF_VFS_RING_SIZE;

// Inode-to-path hash tables resolve kernel events within the tracked tree.
struct path_entry {
	struct statediff_vfs_inode_key key;
	char *path;
	struct path_entry *next;
};

struct path_table {
	struct path_entry **buckets;
	size_t bucket_count;
	size_t count;
};

/*
 * A part of a file that was changed in a way the BPF side has no bytes for. The
 * bytes are read from the file when the batch is closed.
 */
struct dirty_range {
	struct statediff_vfs_inode_key key;
	unsigned long long offset;
	unsigned long long size;
};

struct dirty_ranges {
	struct dirty_range *entries;
	size_t count;
	size_t cap;
};

// Marks a dirty range that extends to the end of the file.
#define TO_END_OF_FILE ULLONG_MAX

// Batch records hold mutations until they are written or sent.
struct batch_record {
	unsigned long long seq;
	unsigned int op;
	unsigned int flags;
	struct statediff_vfs_inode_key key;
	unsigned long long offset;
	unsigned long long size;
	unsigned int mode;
	char *path;
	char *new_path;
	void *data;
	unsigned int data_len;
	// Set while the fallocate behind this record is still running.
	int tentative;
	unsigned long long cookie;
	// An UNLINK that removed the only name of the file.
	int last_link;
};

struct event_batch {
	struct batch_record *records;
	size_t count;
	size_t cap;
	size_t tentative_count;
	unsigned long long next_seq;
	// The first records are those of an earlier capture that was not sent.
	size_t optimized;
};

// The capture socket serves incremental batches to one client.
struct capture_socket {
	int listen_fd;
	int client_fd;
	int epoll_fd;
	const char *path;
};

/*
 * Native-AIO capture is an order-independent flow. fexit ships DIO_SUBMIT
 * segments followed by DIO_SUBMIT_DONE, while DIO_COMPLETE may arrive before or
 * after them. A submission becomes a durable WRITE only when both terminal
 * events exist. Ready cookies are committed in completion order so overlapping
 * writes retain last-completer-wins behavior.
 */
struct dio_segment {
	unsigned long long offset;
	void *data;
	unsigned int data_len;
	unsigned int flags;
};

struct dio_tentative {
	unsigned long long cookie;
	struct dio_segment *segs;
	size_t seg_count;
	size_t seg_cap;
	unsigned long long staged_bytes;
	unsigned long long submit_size;
	unsigned long long completion_order;
	long long completion_res;
	struct statediff_vfs_inode_key key;
	char *path;
	int submit_done;
	int completion_seen;
	int aborted;
};

struct dio_table {
	struct dio_tentative *entries;
	size_t count;
	size_t cap;
	unsigned long long next_completion_order;
	unsigned long long next_commit_order;
};

// Runtime state owns path indexes, buffered mutations, and BPF map handles.
struct runtime_state {
	struct path_table dirs;
	struct path_table files;
	// Every known name of each file that has had more than one.
	struct path_table links;
	// What the backups have after the batches so far. NULL if switched off.
	struct known_bytes *known;
	struct dirty_ranges dirty;
	struct event_batch batch;
	struct dio_table dios;
	int tracked_dirs_fd;
	int batch_error;
	char root[PATH_MAX];
	const char *output_path;
};

static int libbpf_print_fn(enum libbpf_print_level level,
			   const char *format, va_list args)
{
	if (level == LIBBPF_DEBUG)
		return 0;
	return vfprintf(stderr, format, args);
}

static void sig_handler(int sig)
{
	(void)sig;
	exiting = 1;
}

static int key_equal(const struct statediff_vfs_inode_key *a,
		     const struct statediff_vfs_inode_key *b)
{
	return a->dev == b->dev && a->ino == b->ino;
}

static int key_is_zero(const struct statediff_vfs_inode_key *key)
{
	return key->dev == 0 && key->ino == 0;
}

static void stat_to_key(const struct stat *st,
			struct statediff_vfs_inode_key *key)
{
	unsigned long long maj = major(st->st_dev);
	unsigned long long min = minor(st->st_dev);

	key->dev = (maj << KERNEL_MINORBITS) | min;
	key->ino = (unsigned long long)st->st_ino;
}

static size_t path_bucket(const struct path_table *t,
			  const struct statediff_vfs_inode_key *key)
{
	return ((key->ino ^ (key->dev << 40)) * 0x9E3779B97F4A7C15ULL >> 20) &
	       (t->bucket_count - 1);
}

static void free_path_table(struct path_table *t)
{
	size_t i;

	for (i = 0; i < t->bucket_count; i++) {
		struct path_entry *e = t->buckets[i];

		while (e) {
			struct path_entry *next = e->next;

			free(e->path);
			free(e);
			e = next;
		}
	}
	free(t->buckets);
	memset(t, 0, sizeof(*t));
}

static void free_event_batch(struct event_batch *b)
{
	size_t i;

	for (i = 0; i < b->count; i++) {
		free(b->records[i].path);
		free(b->records[i].new_path);
		free(b->records[i].data);
	}
	free(b->records);
	memset(b, 0, sizeof(*b));
}

static void reset_event_batch(struct event_batch *b)
{
	free_event_batch(b);
	b->next_seq = 1;
}

static int grow_path_table(struct path_table *t)
{
	struct path_table grown = {};
	size_t i;

	grown.bucket_count = t->bucket_count ? t->bucket_count * 2 : 256;
	grown.count = t->count;
	grown.buckets = calloc(grown.bucket_count, sizeof(*grown.buckets));
	if (!grown.buckets)
		return -1;
	for (i = 0; i < t->bucket_count; i++) {
		struct path_entry *e = t->buckets[i];

		while (e) {
			struct path_entry *next = e->next;
			size_t bucket = path_bucket(&grown, &e->key);

			e->next = grown.buckets[bucket];
			grown.buckets[bucket] = e;
			e = next;
		}
	}
	free(t->buckets);
	*t = grown;
	return 0;
}

static int grow_event_batch(struct event_batch *b)
{
	size_t new_cap = b->cap ? b->cap * 2 : 128;
	struct batch_record *records;

	records = realloc(b->records, new_cap * sizeof(*records));
	if (!records)
		return -1;
	b->records = records;
	b->cap = new_cap;
	return 0;
}

/*
 * The kernel side emits one WRITE record per underlying event by design (see
 * writev_emit_seg()'s comment in statediff_vfs.bpf.c for why that is a
 * BPF-verifier constraint, not a choice) -- a PostgreSQL WAL flush issuing a
 * single pwritev() across several pages produces one record per page. Rather
 * than pay that record count through the rest of the pipeline (Paxos proposal
 * framing, replay), fold it back together here. If the record about to be
 * appended is a WRITE that starts exactly where the most recently appended
 * record for the same path ends, extend that record's payload instead of
 * appending a new one. Segments within one writev(2) are contiguous in the file
 * by construction (only their *source* buffers are scattered), and
 * handle_vfs_write_ret()'s own chunking of an oversized plain write() is equally
 * contiguous, so this recovers both cases -- and, incidentally, any two
 * genuinely separate writes that happen to abut.
 */
// Adjacent writes are merged up to this size, which replay can still take.
#define MAX_MERGED_WRITE STATEDIFF_VFS_MAX_WRITE_DATA_LEN

static int merge_into_prev_write(struct event_batch *b, const char *path,
				 unsigned int flags, unsigned long long offset,
				 unsigned long long size, const void *data,
				 unsigned int data_len)
{
	struct batch_record *prev;
	void *grown;

	if (!b->count)
		return -1;

	prev = &b->records[b->count - 1];
	if (prev->op != SD_VFS_OP_WRITE)
		return -1;
	// An optimized record is final.
	if (b->count == b->optimized)
		return -1;
	/*
	 * A truncated record marks a segment the staging buffer could not hold
	 * in full (see SD_VFS_EVENT_F_TRUNCATED). Its true end in the file is
	 * not `offset + size`, so nothing can be proven contiguous with it.
	 */
	if (prev->flags & SD_VFS_EVENT_F_TRUNCATED)
		return -1;
	if (prev->offset + prev->size != offset)
		return -1;
	if (prev->data_len + (unsigned long long)data_len > MAX_MERGED_WRITE)
		return -1;
	if (strcmp(prev->path, path) != 0)
		return -1;

	if (!data_len) {
		prev->size += size;
		prev->flags |= flags;
		return 0;
	}

	grown = realloc(prev->data, prev->data_len + data_len);
	if (!grown)
		return -1;
	memcpy((char *)grown + prev->data_len, data, data_len);
	prev->data = grown;
	prev->data_len += data_len;
	prev->size += size;
	prev->flags |= flags;
	return 0;
}

static int append_batch_record(struct runtime_state *rt, unsigned int op,
			       const struct statediff_vfs_inode_key *key,
			       const char *path, const char *new_path,
			       unsigned int flags, unsigned long long offset,
			       unsigned long long size, unsigned int mode,
			       const void *data, unsigned int data_len)
{
	struct batch_record *record;

	if (!path || !path[0])
		return -1;
	if (op == SD_VFS_OP_WRITE &&
	    merge_into_prev_write(&rt->batch, path, flags, offset, size,
				  data, data_len) == 0)
		return 0;
	if (rt->batch.count == rt->batch.cap && grow_event_batch(&rt->batch) < 0)
		return -1;

	record = &rt->batch.records[rt->batch.count];
	memset(record, 0, sizeof(*record));
	record->seq = rt->batch.next_seq++;
	record->op = op;
	record->key = *key;
	record->flags = flags;
	record->offset = offset;
	record->size = size;
	record->mode = mode;
	record->path = strdup(path);
	if (!record->path)
		return -1;
	if (new_path && new_path[0]) {
		record->new_path = strdup(new_path);
		if (!record->new_path)
			goto err;
	}
	if (data_len) {
		record->data = malloc(data_len);
		if (!record->data)
			goto err;
		memcpy(record->data, data, data_len);
		record->data_len = data_len;
	}

	rt->batch.count++;
	return 0;

err:
	free(record->path);
	free(record->new_path);
	free(record->data);
	memset(record, 0, sizeof(*record));
	return -1;
}

/*
 * An fallocate reports its place in the mutation order while it holds the inode
 * lock, but its outcome only after releasing it. The record is appended at once
 * so it keeps that place, and is tentative until the outcome arrives.
 */
static void mark_last_tentative(struct event_batch *b, unsigned long long cookie)
{
	struct batch_record *record = &b->records[b->count - 1];

	record->tentative = 1;
	record->cookie = cookie;
	b->tentative_count++;
}

/*
 * An unknown cookie is not an error. Its event was skipped because the parent
 * directory could not be resolved.
 */
static void settle_tentative(struct event_batch *b, unsigned long long cookie,
			     int commit)
{
	size_t i = b->tentative_count ? b->count : 0;

	while (i-- > 0) {
		struct batch_record *record = &b->records[i];

		if (!record->tentative || record->cookie != cookie)
			continue;
		b->tentative_count--;
		if (commit) {
			record->tentative = 0;
			return;
		}
		free(record->path);
		free(record->new_path);
		free(record->data);
		memmove(record, record + 1,
			(b->count - i - 1) * sizeof(*record));
		b->count--;
		return;
	}
}

static struct dio_tentative *dio_find(struct dio_table *t,
				      unsigned long long cookie)
{
	size_t i;

	for (i = 0; i < t->count; i++) {
		if (t->entries[i].cookie == cookie)
			return &t->entries[i];
	}
	return NULL;
}

static struct dio_tentative *dio_get_or_create(struct dio_table *t,
					       unsigned long long cookie)
{
	struct dio_tentative *e = dio_find(t, cookie);

	if (e)
		return e;
	if (t->count == t->cap) {
		size_t new_cap = t->cap ? t->cap * 2 : 64;
		struct dio_tentative *entries =
			realloc(t->entries, new_cap * sizeof(*entries));

		if (!entries)
			return NULL;
		t->entries = entries;
		t->cap = new_cap;
	}
	e = &t->entries[t->count++];
	memset(e, 0, sizeof(*e));
	e->cookie = cookie;
	return e;
}

static void dio_free_tentative(struct dio_tentative *e)
{
	size_t i;

	for (i = 0; i < e->seg_count; i++)
		free(e->segs[i].data);
	free(e->segs);
	free(e->path);
	memset(e, 0, sizeof(*e));
}

static void dio_remove(struct dio_table *t, struct dio_tentative *e)
{
	size_t idx = (size_t)(e - t->entries);

	dio_free_tentative(e);
	if (idx + 1 < t->count)
		t->entries[idx] = t->entries[t->count - 1];
	t->count--;
}

static void dio_free_all(struct dio_table *t)
{
	size_t i;

	for (i = 0; i < t->count; i++)
		dio_free_tentative(&t->entries[i]);
	free(t->entries);
	memset(t, 0, sizeof(*t));
}

/*
 * Stash one DIO_SUBMIT segment (its file offset and a private copy of the
 * payload) under its cookie. The copy is required because the ring buffer slot
 * is reused the moment handle_event returns, but the segment must survive until the
 * matching DIO_COMPLETE, which may arrive before or after the segment stream.
 * The path is not known yet, so it is stored when completion arrives.
 */
static int dio_stage_segment(struct dio_table *t, unsigned long long cookie,
			     unsigned long long offset, const void *data,
			     unsigned int data_len, unsigned int flags)
{
	struct dio_tentative *e = dio_get_or_create(t, cookie);
	struct dio_segment *seg;

	if (!e || e->submit_done || e->aborted)
		return -1;
	if (e->seg_count == e->seg_cap) {
		size_t new_cap = e->seg_cap ? e->seg_cap * 2 : 4;
		struct dio_segment *segs =
			realloc(e->segs, new_cap * sizeof(*segs));

		if (!segs)
			return -1;
		e->segs = segs;
		e->seg_cap = new_cap;
	}

	seg = &e->segs[e->seg_count];
	memset(seg, 0, sizeof(*seg));
	seg->offset = offset;
	seg->data_len = data_len;
	seg->flags = flags;
	if (data_len) {
		seg->data = malloc(data_len);
		if (!seg->data)
			return -1;
		memcpy(seg->data, data, data_len);
	}
	e->seg_count++;
	e->staged_bytes += data_len;
	return 0;
}

/*
 * DIO_SUBMIT, DIO_SUBMIT_DONE, and DIO_COMPLETE can arrive in either staging-
 * first or completion-first order. Keep a per-cookie state until both terminal
 * events arrive, then commit ready writes in their original completion order.
 */
static struct dio_tentative *dio_find_completion_order(struct dio_table *t,
						       unsigned long long order)
{
	size_t i;

	for (i = 0; i < t->count; i++) {
		if (t->entries[i].completion_seen &&
		    t->entries[i].completion_order == order)
			return &t->entries[i];
	}
	return NULL;
}

static struct path_entry *find_path(struct path_table *t,
				    const struct statediff_vfs_inode_key *key)
{
	struct path_entry *e;

	if (!t->bucket_count)
		return NULL;
	for (e = t->buckets[path_bucket(t, key)]; e; e = e->next) {
		if (key_equal(&e->key, key))
			return e;
	}
	return NULL;
}

// Append one fully paired write. The caller enforces completion order.
static void dio_commit(struct runtime_state *rt, struct dio_tentative *e)
{
	struct path_entry *entry;
	unsigned long long remaining;
	size_t i;

	if (e->aborted)
		return;
	if (e->staged_bytes != e->submit_size) {
		fprintf(stderr,
			"DIO cookie 0x%llx staged %llu bytes but DONE reported %llu\n",
			e->cookie, e->staged_bytes, e->submit_size);
		rt->batch_error = 1;
		return;
	}
	if (!e->path || e->completion_res <= 0)
		return;
	// The file may have been renamed or deleted since the completion.
	entry = find_path(&rt->files, &e->key);
	if (!entry)
		return;
	if (!entry->path[0]) {
		fprintf(stderr, "No name is known for the target of a DIO write to %s\n",
			e->path);
		rt->batch_error = 1;
		return;
	}

	remaining = (unsigned long long)e->completion_res;
	for (i = 0; i < e->seg_count && remaining; i++) {
		struct dio_segment *s = &e->segs[i];
		unsigned int n = s->data_len;

		if ((unsigned long long)n > remaining)
			n = (unsigned int)remaining;
		if (!n)
			continue;
		if (append_batch_record(rt, SD_VFS_OP_WRITE, &e->key,
					entry->path, NULL, s->flags, s->offset, n,
					0, s->data, n) < 0) {
			fprintf(stderr,
				"Failed to append DIO WRITE record for %s\n",
				e->path);
			rt->batch_error = 1;
		}
		if (s->flags & SD_VFS_EVENT_F_TRUNCATED) {
			fprintf(stderr,
				"DIO WRITE for %s exceeded capture limits at offset %llu\n",
				e->path, s->offset);
			rt->batch_error = 1;
		}
		remaining -= n;
	}
	if (remaining) {
		fprintf(stderr,
			"DIO cookie 0x%llx completed %lld bytes with only %llu staged\n",
			e->cookie, e->completion_res, e->staged_bytes);
		rt->batch_error = 1;
	}
}

/*
 * Commit only the oldest completed cookie that is also fully staged. This
 * prevents a synchronous completion waiting for fexit/DONE from being overtaken
 * by a later asynchronous completion whose payload was already available.
 */
static void dio_flush_completed(struct runtime_state *rt)
{
	struct dio_tentative *e;

	for (;;) {
		e = dio_find_completion_order(&rt->dios,
					      rt->dios.next_commit_order);
		if (!e || !e->submit_done)
			return;
		dio_commit(rt, e);
		rt->dios.next_commit_order++;
		dio_remove(&rt->dios, e);
	}
}

static void dio_submit_done(struct runtime_state *rt,
			    unsigned long long cookie,
			    unsigned long long submit_size)
{
	struct dio_tentative *e = dio_get_or_create(&rt->dios, cookie);

	if (!e) {
		rt->batch_error = 1;
		return;
	}
	if (e->submit_done || e->aborted) {
		fprintf(stderr, "Duplicate/late DIO DONE for cookie 0x%llx\n",
			cookie);
		rt->batch_error = 1;
		return;
	}
	e->submit_done = 1;
	e->submit_size = submit_size;
	dio_flush_completed(rt);
}

static void dio_note_completion(struct runtime_state *rt,
				unsigned long long cookie,
				long long res,
				const struct statediff_vfs_inode_key *key,
				const char *path)
{
	struct dio_tentative *e = dio_get_or_create(&rt->dios, cookie);

	if (!e) {
		rt->batch_error = 1;
		return;
	}
	if (e->completion_seen) {
		fprintf(stderr, "Duplicate DIO completion for cookie 0x%llx\n",
			cookie);
		rt->batch_error = 1;
		return;
	}
	e->completion_seen = 1;
	e->completion_res = res;
	e->key = *key;
	e->completion_order = rt->dios.next_completion_order++;
	if (path) {
		e->path = strdup(path);
		if (!e->path)
			rt->batch_error = 1;
	}
	dio_flush_completed(rt);
}

static void dio_abort(struct runtime_state *rt, unsigned long long cookie)
{
	struct dio_tentative *e = dio_get_or_create(&rt->dios, cookie);

	fprintf(stderr, "DIO capture aborted for cookie 0x%llx\n", cookie);
	rt->batch_error = 1;
	if (!e)
		return;
	e->aborted = 1;
	e->submit_done = 1;
	dio_flush_completed(rt);
}

static int send_all(int fd, const void *buf, size_t len)
{
	const char *bytes = buf;
	size_t sent = 0;

	while (sent < len) {
		ssize_t n = send(fd, bytes + sent, len - sent, MSG_NOSIGNAL);

		if (n < 0) {
			if (errno == EINTR)
				continue;
			return -1;
		}
		if (n == 0) {
			errno = EPIPE;
			return -1;
		}
		sent += (size_t)n;
	}
	return 0;
}

static unsigned long long batch_payload_size(const struct event_batch *b)
{
	unsigned long long size = 0;
	size_t i;

	for (i = 0; i < b->count; i++) {
		const struct batch_record *record = &b->records[i];

		size += sizeof(struct statediff_vfs_record_header);
		size += strlen(record->path);
		if (record->new_path)
			size += strlen(record->new_path);
		size += record->data_len;
	}
	return size;
}

static char *put_bytes(char *out, const void *data, size_t len)
{
	if (len)
		memcpy(out, data, len);
	return out + len;
}

// Replace the encoded batch with a zstd frame, unless that would be larger.
static int compress_encoded(char **buf, size_t *len)
{
	size_t bound = ZSTD_compressBound(*len);
	char *out = malloc(bound);
	size_t n;

	if (!out)
		return -1;
	n = ZSTD_compress(out, bound, *buf, *len, ZSTD_LEVEL);
	if (ZSTD_isError(n)) {
		fprintf(stderr, "Failed to compress a batch: %s\n",
			ZSTD_getErrorName(n));
		free(out);
		errno = EIO;
		return -1;
	}
	if (n >= *len) {
		free(out);
		return 0;
	}
	free(*buf);
	*buf = out;
	*len = n;
	return 0;
}

static int encode_batch(const struct event_batch *b, char **buf, size_t *len)
{
	struct statediff_vfs_file_header header = {
		.magic = STATEDIFF_VFS_MAGIC,
		.version = STATEDIFF_VFS_VERSION,
		.record_count = b->count,
		.payload_size = batch_payload_size(b),
	};
	char *out;
	size_t i;

	*len = sizeof(header) + header.payload_size;
	*buf = malloc(*len);
	if (!*buf)
		return -1;
	out = put_bytes(*buf, &header, sizeof(header));
	for (i = 0; i < b->count; i++) {
		const struct batch_record *record = &b->records[i];
		struct statediff_vfs_record_header entry = {
			.seq = record->seq,
			.op = record->op,
			.flags = record->flags,
			.offset = record->offset,
			.size = record->size,
			.mode = record->mode,
			.path_len = (unsigned int)strlen(record->path),
			.new_path_len = record->new_path ?
				(unsigned int)strlen(record->new_path) : 0,
			.data_len = record->data_len,
		};

		out = put_bytes(out, &entry, sizeof(entry));
		out = put_bytes(out, record->path, entry.path_len);
		out = put_bytes(out, record->new_path, entry.new_path_len);
		out = put_bytes(out, record->data, record->data_len);
	}
	if (compress_batches && compress_encoded(buf, len) < 0) {
		free(*buf);
		return -1;
	}
	return 0;
}

static int send_batch(int fd, const struct event_batch *b)
{
	uint64_t wire_size;
	size_t len;
	char *buf;
	int err;

	// Avoid proposing a header-only batch when no filesystem mutation occurred.
	if (!b->count) {
		wire_size = htole64(0);
		return send_all(fd, &wire_size, sizeof(wire_size));
	}
	if (encode_batch(b, &buf, &len) < 0)
		return -1;
	wire_size = htole64(len);
	err = send_all(fd, &wire_size, sizeof(wire_size)) < 0 ||
	      send_all(fd, buf, len) < 0 ? -1 : 0;
	free(buf);
	return err;
}

static int write_batch_file(const struct event_batch *b, const char *path)
{
	size_t len;
	char *buf;
	FILE *fp;
	int err;

	if (encode_batch(b, &buf, &len) < 0)
		return -1;
	fp = fopen(path, "wb");
	if (!fp) {
		free(buf);
		return -1;
	}
	err = fwrite(buf, 1, len, fp) == len ? 0 : -1;
	free(buf);
	if (fclose(fp) != 0)
		err = -1;
	if (err == 0)
		printf("Wrote %zu VFS records to %s\n", b->count, path);
	return err;
}

static int insert_path(struct path_table *t,
		       const struct statediff_vfs_inode_key *key,
		       const char *path)
{
	struct path_entry *entry;
	size_t bucket;
	char *copy;

	copy = strdup(path);
	if (!copy)
		return -1;
	if (t->count >= t->bucket_count && grow_path_table(t) < 0)
		goto err;
	entry = malloc(sizeof(*entry));
	if (!entry)
		goto err;
	bucket = path_bucket(t, key);
	entry->key = *key;
	entry->path = copy;
	entry->next = t->buckets[bucket];
	t->buckets[bucket] = entry;
	t->count++;
	return 0;

err:
	free(copy);
	return -1;
}

static int upsert_path(struct path_table *t,
		       const struct statediff_vfs_inode_key *key,
		       const char *path)
{
	struct path_entry *entry;
	char *copy;

	if (key_is_zero(key))
		return -1;
	entry = find_path(t, key);
	if (!entry)
		return insert_path(t, key, path);
	if (strcmp(entry->path, path) == 0)
		return 0;
	copy = strdup(path);
	if (!copy)
		return -1;
	free(entry->path);
	entry->path = copy;
	return 0;
}

// Find one name of a file in a table that can hold several for each file.
static struct path_entry *find_name(struct path_table *t,
				    const struct statediff_vfs_inode_key *key,
				    const char *path)
{
	struct path_entry *e = find_path(t, key);

	while (e && !(key_equal(&e->key, key) && strcmp(e->path, path) == 0))
		e = e->next;
	return e;
}

// Remove one name of a file, or all of them if `path` is NULL.
static void remove_names(struct path_table *t,
			 const struct statediff_vfs_inode_key *key,
			 const char *path)
{
	struct path_entry **link;

	if (!t->bucket_count)
		return;
	for (link = &t->buckets[path_bucket(t, key)]; *link;) {
		struct path_entry *e = *link;

		if (!key_equal(&e->key, key) ||
		    (path && strcmp(e->path, path) != 0)) {
			link = &e->next;
			continue;
		}
		*link = e->next;
		free(e->path);
		free(e);
		t->count--;
	}
}

static int path_is_child_or_same(const char *path, const char *prefix)
{
	size_t len = strlen(prefix);

	if (strcmp(path, prefix) == 0)
		return 1;
	if (strcmp(prefix, ".") == 0)
		return 1;
	return strncmp(path, prefix, len) == 0 && path[len] == '/';
}

static int replace_prefix(char **path, const char *old_prefix,
			  const char *new_prefix)
{
	const char *suffix;
	char tmp[PATH_MAX];
	int n;

	if (strcmp(*path, old_prefix) == 0) {
		n = snprintf(tmp, sizeof(tmp), "%s", new_prefix);
	} else {
		suffix = *path + strlen(old_prefix);
		if (*suffix == '/')
			suffix++;
		if (strcmp(new_prefix, ".") == 0)
			n = snprintf(tmp, sizeof(tmp), "%s", suffix);
		else
			n = snprintf(tmp, sizeof(tmp), "%s/%s", new_prefix, suffix);
	}
	if (n < 0 || (size_t)n >= sizeof(tmp))
		return -1;

	free(*path);
	*path = strdup(tmp);
	return *path ? 0 : -1;
}

/*
 * Dropping a directory invalidates the cached path of everything beneath it,
 * so the whole subtree is forgotten rather than just the directory itself.
 *
 * Only the userspace path table is pruned here. The BPF tracked_dirs map must
 * never be modified from this path: it is maintained synchronously by the
 * hooks, whereas this runs whenever the ring buffer is drained. An inode freed
 * by an rmdir may have been reissued to a different, live directory by then,
 * so deleting by (dev, ino) here would untrack that directory instead --
 * mutations inside it are then filtered out in-kernel and the batch is
 * reported complete while missing them.
 *
 * Leaving the map to the BPF side can only over-track, which costs extra
 * events; under-tracking corrupts the batch silently.
 */
static void remove_subtree(struct path_table *t, const char *prefix)
{
	size_t i;

	for (i = 0; i < t->bucket_count; i++) {
		struct path_entry **link = &t->buckets[i];

		while (*link) {
			struct path_entry *e = *link;

			if (!path_is_child_or_same(e->path, prefix)) {
				link = &e->next;
				continue;
			}
			*link = e->next;
			free(e->path);
			free(e);
			t->count--;
		}
	}
}

// A directory rename moves every descendant path at once, so rewrite the
// cached prefix in place and later events under the subtree still resolve.
static int move_subtree(struct path_table *t, const char *old_path,
			const char *new_path)
{
	struct path_entry *e;
	size_t i;

	for (i = 0; i < t->bucket_count; i++) {
		for (e = t->buckets[i]; e; e = e->next) {
			if (path_is_child_or_same(e->path, old_path) &&
			    replace_prefix(&e->path, old_path, new_path) < 0)
				return -1;
		}
	}
	return 0;
}

static int join_rel(const char *parent, const char *name, char *out,
		    size_t out_size)
{
	int n;

	if (strcmp(parent, ".") == 0)
		n = snprintf(out, out_size, "%s", name);
	else
		n = snprintf(out, out_size, "%s/%s", parent, name);
	return n >= 0 && (size_t)n < out_size ? 0 : -1;
}

static int join_abs(const char *root, const char *rel, char *out,
		    size_t out_size)
{
	int n;

	if (strcmp(rel, ".") == 0)
		n = snprintf(out, out_size, "%s", root);
	else
		n = snprintf(out, out_size, "%s/%s", root, rel);
	return n >= 0 && (size_t)n < out_size ? 0 : -1;
}

// Turn a kernel (parent inode, name) pair into a path relative to the tracked
// root. An unknown parent yields a placeholder rather than a failure, so one
// unresolved event cannot abort the capture.
static int resolve_event_path(struct runtime_state *rt,
			      const struct statediff_vfs_inode_key *parent,
			      const char *name, char *out, size_t out_size)
{
	struct path_entry *entry;
	int n;

	entry = find_path(&rt->dirs, parent);
	if (!entry) {
		/*
		 * Records under an unresolvable parent are skipped by every
		 * caller. That is reported but not treated as capture loss: a
		 * directory renamed out of the tree keeps its descendants in
		 * tracked_dirs (only the directory itself is untracked), so
		 * activity genuinely outside the tree can arrive here and must
		 * not fail the batch. The warning is what makes the skip
		 * visible, since it is otherwise silent.
		 */
		fprintf(stderr,
			"Skipping event under unresolved parent %llu:%llu name=%s\n",
			parent->dev, parent->ino, name);
		n = snprintf(out, out_size, "<unknown:%llu:%llu>/%s",
			     parent->dev, parent->ino, name);
		return n >= 0 && (size_t)n < out_size ? 1 : -1;
	}
	return join_rel(entry->path, name, out, out_size);
}

/*
 * Only the filesystems in statediff_vfs_fs_is_ordered() report mutations from
 * inside the inode lock. Capture works on any other, but two threads that change
 * the same bytes of one file may be recorded in the wrong order.
 */
static void warn_if_unordered_fs(const char *path)
{
	struct statfs fs;

	// main() prints one warning for the whole tree instead.
	if (!lock_order)
		return;
	if (statfs(path, &fs) < 0) {
		fprintf(stderr, "Failed to identify the filesystem of %s: %s\n",
			path, strerror(errno));
		return;
	}
	if (statediff_vfs_fs_is_ordered((unsigned int)fs.f_type))
		return;
	fprintf(stderr,
		"WARNING: %s is not on ext4, F2FS, or XFS (filesystem magic "
		"0x%x). Concurrent mutations of the same file are captured, but "
		"their order is NOT guaranteed.\n",
		path, (unsigned int)fs.f_type);
}

// Walk the tree once at startup so the inode-to-path table is populated before
// any hook fires. Without this, early events would resolve to placeholders.
static int seed_dir(struct runtime_state *rt, const char *abs_path,
		    const char *rel_path)
{
	struct statediff_vfs_inode_key key;
	struct statediff_vfs_inode_key child_key;
	unsigned char tracked = 1;
	struct dirent *de;
	struct stat st;
	DIR *dir;
	int rc = 0;

	if (lstat(abs_path, &st) < 0)
		return -1;
	if (!S_ISDIR(st.st_mode))
		return 0;

	stat_to_key(&st, &key);
	if (bpf_map_update_elem(rt->tracked_dirs_fd, &key, &tracked, BPF_ANY) < 0)
		return -1;
	if (upsert_path(&rt->dirs, &key, rel_path) < 0)
		return -1;

	dir = opendir(abs_path);
	if (!dir)
		return -1;

	while ((de = readdir(dir))) {
		char child_abs[PATH_MAX];
		char child_rel[PATH_MAX];

		if (strcmp(de->d_name, ".") == 0 ||
		    strcmp(de->d_name, "..") == 0)
			continue;
		if (join_abs(abs_path, de->d_name, child_abs,
			     sizeof(child_abs)) < 0 ||
		    join_rel(rel_path, de->d_name, child_rel,
			     sizeof(child_rel)) < 0) {
			rc = -1;
			break;
		}
		if (lstat(child_abs, &st) < 0) {
			rc = -1;
			break;
		}
		stat_to_key(&st, &child_key);
		if (!S_ISDIR(st.st_mode)) {
			if (st.st_nlink > 1 &&
			    insert_path(&rt->links, &child_key, child_rel) < 0) {
				rc = -1;
				break;
			}
			continue;
		}
		if (child_key.dev != key.dev)
			warn_if_unordered_fs(child_abs);
		if (seed_dir(rt, child_abs, child_rel) < 0) {
			rc = -1;
			break;
		}
	}

	if (closedir(dir) < 0)
		rc = -1;
	return rc;
}

static int add_dirty_range(struct dirty_ranges *t,
			   const struct statediff_vfs_inode_key *key,
			   unsigned long long offset, unsigned long long size)
{
	struct dirty_range *prev;

	if (size > TO_END_OF_FILE - offset)
		size = TO_END_OF_FILE - offset;
	// Sequential copies and page writeback report one piece after another.
	prev = t->count ? &t->entries[t->count - 1] : NULL;
	if (prev && key_equal(&prev->key, key) && offset >= prev->offset &&
	    offset <= prev->offset + prev->size) {
		if (offset + size > prev->offset + prev->size)
			prev->size = offset + size - prev->offset;
		return 0;
	}
	if (t->count == t->cap) {
		size_t new_cap = t->cap ? t->cap * 2 : 64;
		struct dirty_range *entries =
			realloc(t->entries, new_cap * sizeof(*entries));

		if (!entries)
			return -1;
		t->entries = entries;
		t->cap = new_cap;
	}
	t->entries[t->count++] = (struct dirty_range){
		.key = *key, .offset = offset, .size = size };
	return 0;
}

static int compare_dirty_ranges(const void *a, const void *b)
{
	const struct dirty_range *x = a, *y = b;

	if (x->key.dev != y->key.dev)
		return x->key.dev < y->key.dev ? -1 : 1;
	if (x->key.ino != y->key.ino)
		return x->key.ino < y->key.ino ? -1 : 1;
	return x->offset < y->offset ? -1 : x->offset > y->offset;
}

// Sort the ranges and merge those that overlap, so no byte is read twice.
static void merge_dirty_ranges(struct dirty_ranges *t)
{
	size_t kept = 0;
	size_t i;

	if (t->count < 2)
		return;
	qsort(t->entries, t->count, sizeof(*t->entries), compare_dirty_ranges);
	for (i = 1; i < t->count; i++) {
		struct dirty_range *last = &t->entries[kept];
		struct dirty_range *cur = &t->entries[i];

		if (key_equal(&last->key, &cur->key) &&
		    cur->offset <= last->offset + last->size) {
			if (cur->offset + cur->size > last->offset + last->size)
				last->size = cur->offset + cur->size -
					     last->offset;
			continue;
		}
		t->entries[++kept] = *cur;
	}
	t->count = kept + 1;
}

/*
 * Append the current bytes of a dirty range as WRITE records. Returns 1 if the
 * file is no longer at the path we know, which means that events are waiting
 * that say where it went.
 *
 * The records go to the end of the batch. That is right because the bytes are
 * read after everything before them has happened. They can also hold a later
 * write whose event is still in the ring buffer. The next batch then repeats it.
 */
static int read_back(struct runtime_state *rt, const struct dirty_range *range)
{
	struct path_entry *entry = find_path(&rt->files, &range->key);
	struct statediff_vfs_inode_key key;
	unsigned long long done = 0;
	char abs_path[PATH_MAX];
	struct stat st;
	char *buf;
	int err = -1;
	int fd;

	// Deleted or moved out of the tree since.
	if (!entry)
		return 0;
	if (!entry->path[0]) {
		errno = ESTALE;
		return -1;
	}
	if (join_abs(rt->root, entry->path, abs_path, sizeof(abs_path)) < 0)
		return -1;
	fd = open(abs_path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
	if (fd < 0)
		return errno == ENOENT || errno == ENOTDIR || errno == ELOOP ?
			1 : -1;
	if (fstat(fd, &st) < 0) {
		close(fd);
		return -1;
	}
	stat_to_key(&st, &key);
	if (!key_equal(&key, &range->key)) {
		close(fd);
		return 1;
	}

	buf = malloc(STATEDIFF_VFS_MAX_WRITE_DATA_LEN);
	if (!buf) {
		close(fd);
		return -1;
	}
	while (done < range->size) {
		unsigned long long left = range->size - done;
		size_t want = left < STATEDIFF_VFS_MAX_WRITE_DATA_LEN ?
			(size_t)left : STATEDIFF_VFS_MAX_WRITE_DATA_LEN;
		ssize_t n = pread(fd, buf, want, (off_t)(range->offset + done));

		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0)
			goto out;
		// The file may have been truncated since.
		if (n == 0)
			break;
		if (append_batch_record(rt, SD_VFS_OP_WRITE, &range->key,
					entry->path, NULL, 0,
					range->offset + done,
					(unsigned long long)n, 0, buf,
					(unsigned int)n) < 0)
			goto out;
		done += (unsigned long long)n;
	}
	err = 0;
out:
	free(buf);
	close(fd);
	return err;
}

/*
 * At capture time, force every file with a writable shared mapping through
 * writeback. sync_file_range(..., WAIT_AFTER) blocks until the dirty (incl.
 * mmap-written) pages are flushed, which makes the BPF writeback hook emit a
 * {inode, offset, length} event per dirtied folio, and userspace drains those
 * next and pread()s the bytes. The flush also cleans the pages so a subsequent
 * capture only sees ranges dirtied since now. Runs in this process's context,
 * which is why the writeback hook must not filter by pid.
 */
static int snapshot_mmap_files(struct runtime_state *rt, int mmap_files_fd)
{
	struct statediff_vfs_inode_key cur, next;
	int first = 1;

	while (bpf_map_get_next_key(mmap_files_fd, first ? NULL : &cur,
				    &next) == 0) {
		char abs_path[PATH_MAX];
		struct path_entry *entry;
		int fd;

		first = 0;
		cur = next;

		// Deleted or moved out of the tree.
		entry = find_path(&rt->files, &cur);
		if (!entry)
			continue;
		if (!entry->path[0]) {
			errno = ESTALE;
			return -1;
		}
		if (join_abs(rt->root, entry->path, abs_path,
			     sizeof(abs_path)) < 0)
			return -1;
		fd = open(abs_path, O_RDONLY | O_CLOEXEC);
		if (fd < 0) {
			if (errno == ENOENT || errno == ENOTDIR)
				continue;
			return -1;
		}
		if (sync_file_range(fd, 0, 0,
				    SYNC_FILE_RANGE_WAIT_BEFORE |
				    SYNC_FILE_RANGE_WRITE |
				    SYNC_FILE_RANGE_WAIT_AFTER) < 0) {
			close(fd);
			return -1;
		}
		close(fd);
	}
	return 0;
}

// Append the record of an event, and fail the batch if that is not possible.
static int record(struct runtime_state *rt, const struct statediff_vfs_event *e,
		  const char *path, const char *new_path, unsigned int flags)
{
	if (append_batch_record(rt, e->op, &e->object, path, new_path, flags,
				e->offset, e->size, e->mode, e->data,
				e->data_len) == 0)
		return 0;
	fprintf(stderr, "Failed to record operation %u on %s\n", e->op, path);
	rt->batch_error = 1;
	return -1;
}

static void learn_file(struct runtime_state *rt,
		       const struct statediff_vfs_inode_key *key,
		       const char *path)
{
	if (!key_is_zero(key) && upsert_path(&rt->files, key, path) < 0)
		rt->batch_error = 1;
}

static void learn_name(struct runtime_state *rt,
		       const struct statediff_vfs_inode_key *key,
		       const char *path)
{
	if (!find_name(&rt->links, key, path) &&
	    insert_path(&rt->links, key, path) < 0)
		rt->batch_error = 1;
}

/*
 * A name was removed. Go on with another one if the file has any that is known.
 * Otherwise the entry stays with an empty path, and needing the path fails the
 * batch, unless the file is gone altogether.
 */
static void forget_name(struct runtime_state *rt,
			const struct statediff_vfs_inode_key *key,
			const char *path, int last_link)
{
	struct path_entry *entry = find_path(&rt->files, key);
	struct path_entry *other;

	remove_names(&rt->links, key, last_link ? NULL : path);
	if (!entry)
		return;
	if (last_link) {
		remove_names(&rt->files, key, NULL);
		return;
	}
	if (strcmp(entry->path, path) != 0)
		return;
	other = find_path(&rt->links, key);
	if (upsert_path(&rt->files, key, other ? other->path : "") < 0)
		rt->batch_error = 1;
}

/*
 * The name in an event about an inode can be out of date. A file that has several
 * can be reached by one that was just removed, and a directory is renamed without
 * a lock that would keep a chmod() of it in order. What is known here follows the
 * order of the events, so it decides. Returns -1 if the inode has no known name.
 */
static int correct_event_path(struct runtime_state *rt,
			      const struct statediff_vfs_event *e, char *path,
			      size_t path_size)
{
	struct path_entry *entry;

	if (S_ISDIR(e->mode) &&
	    (e->op == SD_VFS_OP_CHMOD || e->op == SD_VFS_OP_CHOWN)) {
		entry = find_path(&rt->dirs, &e->object);
	} else {
		entry = find_path(&rt->links, &e->object);
		if (!(e->flags & SD_VFS_EVENT_F_NAME_GONE) &&
		    (!entry || find_name(&rt->links, &e->object, path)))
			return 0;
		if (!entry)
			entry = find_path(&rt->files, &e->object);
	}
	if (!entry || !entry->path[0])
		return -1;
	return snprintf(path, path_size, "%s", entry->path) < (int)path_size ?
		0 : -1;
}

/*
 * A file entered the tree with content that was never captured. Start from an
 * empty file, since the name may have belonged to another one, and read the
 * content when the batch is closed.
 */
static void import_file(struct runtime_state *rt,
			const struct statediff_vfs_event *e, const char *path)
{
	struct path_entry *entry = find_path(&rt->links, &e->object);

	// It may have entered under a second name.
	if (!entry)
		entry = find_path(&rt->files, &e->object);
	if (entry && entry->path[0] && strcmp(entry->path, path) != 0) {
		char known[PATH_MAX];

		snprintf(known, sizeof(known), "%s", entry->path);
		if (append_batch_record(rt, SD_VFS_OP_UNLINK, &e->object, path,
					NULL, 0, 0, 0, 0, NULL, 0) < 0 ||
		    append_batch_record(rt, SD_VFS_OP_LINK, &e->object, known,
					path, 0, 0, 0, 0, NULL, 0) < 0)
			rt->batch_error = 1;
		learn_name(rt, &e->object, known);
		learn_name(rt, &e->object, path);
		return;
	}
	if (append_batch_record(rt, SD_VFS_OP_UNLINK, &e->object, path, NULL, 0,
				0, 0, 0, NULL, 0) < 0 ||
	    append_batch_record(rt, SD_VFS_OP_CREATE, &e->object, path, NULL, 0,
				e->offset, e->size, e->mode, NULL, 0) < 0 ||
	    add_dirty_range(&rt->dirty, &e->object, 0, TO_END_OF_FILE) < 0) {
		fprintf(stderr, "Failed to import %s\n", path);
		rt->batch_error = 1;
	}
	learn_file(rt, &e->object, path);
}

static void handle_rename(struct runtime_state *rt,
			  const struct statediff_vfs_event *e)
{
	unsigned int flags = e->flags & ~(SD_VFS_EVENT_F_FOREIGN |
					  SD_VFS_EVENT_F_LAST_LINK);
	char old_path[PATH_MAX];
	char new_path[PATH_MAX];
	int from_tree = !(e->flags & SD_VFS_EVENT_F_FOREIGN) &&
			resolve_event_path(rt, &e->parent, e->name, old_path,
					   sizeof(old_path)) == 0;
	int to_tree = find_path(&rt->dirs, &e->new_parent) &&
		      resolve_event_path(rt, &e->new_parent, e->new_name,
					 new_path, sizeof(new_path)) == 0;

	// Exchanging two names, or leaving a whiteout behind.
	if ((from_tree || to_tree) && (flags & ~RENAME_NOREPLACE)) {
		fprintf(stderr, "Cannot capture a rename with flags 0x%x\n",
			flags);
		rt->batch_error = 1;
		return;
	}
	// Renaming one link of a file over another one does nothing.
	if (key_equal(&e->object, &e->new_object))
		return;
	if (to_tree)
		forget_name(rt, &e->new_object, new_path,
			    e->flags & SD_VFS_EVENT_F_LAST_LINK);

	if (from_tree && to_tree) {
		if (append_batch_record(rt, SD_VFS_OP_RENAME, &e->object,
					old_path, new_path, flags, 0, 0, 0,
					NULL, 0) < 0 ||
		    (e->is_dir &&
		     (move_subtree(&rt->dirs, old_path, new_path) < 0 ||
		      move_subtree(&rt->files, old_path, new_path) < 0))) {
			fprintf(stderr, "Failed to record a rename to %s\n",
				new_path);
			rt->batch_error = 1;
		}
		if (e->is_dir) {
			if (move_subtree(&rt->links, old_path, new_path) < 0)
				rt->batch_error = 1;
			return;
		}
		if (find_name(&rt->links, &e->object, old_path)) {
			remove_names(&rt->links, &e->object, old_path);
			learn_name(rt, &e->object, new_path);
		}
		learn_file(rt, &e->object, new_path);
	} else if (from_tree && e->is_dir) {
		// Replay could only remove the directory if it were empty.
		fprintf(stderr,
			"Cannot capture directory %s being moved out of the tree\n",
			old_path);
		rt->batch_error = 1;
	} else if (from_tree) {
		if (append_batch_record(rt, SD_VFS_OP_UNLINK, &e->object,
					old_path, NULL, 0, 0, 0, 0, NULL,
					0) < 0)
			rt->batch_error = 1;
		forget_name(rt, &e->object, old_path,
			    !find_path(&rt->links, &e->object));
	} else if (to_tree && (e->mode & S_IFMT) == S_IFREG) {
		import_file(rt, e, new_path);
	} else if (to_tree) {
		fprintf(stderr,
			"Cannot capture %s, which was moved into the tree\n",
			new_path);
		rt->batch_error = 1;
	}
}

// A folio of a mapped file is being flushed, so its bytes may have changed.
static void handle_writeback(struct runtime_state *rt,
			     const struct statediff_vfs_event *e)
{
	struct path_entry *entry = find_path(&rt->files, &e->object);

	if (entry && entry->path[0]) {
		if (add_dirty_range(&rt->dirty, &e->object, e->offset,
				    e->size) < 0)
			rt->batch_error = 1;
		return;
	}
	fprintf(stderr, "Mapped file %llu:%llu changed, but its path is unknown\n",
		e->object.dev, e->object.ino);
	rt->batch_error = 1;
}

// Ring-buffer callback. Validate the event's declared lengths against what the
// kernel actually delivered, resolve its paths, then fold it into the batch.
static int handle_event(void *ctx, void *data, size_t data_sz)
{
	struct runtime_state *rt = ctx;
	const struct statediff_vfs_event *e = data;
	const struct statediff_vfs_inode_key *key = &e->object;
	char path[PATH_MAX] = "";
	unsigned int flags;
	size_t expected_sz;
	int in_tree;

	if (data_sz < STATEDIFF_VFS_EVENT_HEADER_LEN)
		return 0;
	if (e->data_len > STATEDIFF_VFS_MAX_WRITE_DATA_LEN) {
		fprintf(stderr,
			"Invalid VFS event payload length: data_sz=%zu data_len=%u\n",
			data_sz, e->data_len);
		rt->batch_error = 1;
		return 0;
	}
	expected_sz = STATEDIFF_VFS_EVENT_HEADER_LEN + e->data_len;
	if (data_sz < expected_sz) {
		fprintf(stderr,
			"Short VFS event from BPF: data_sz=%zu expected=%zu data_len=%u\n",
			data_sz, expected_sz, e->data_len);
		rt->batch_error = 1;
		return 0;
	}

	// Events that name no file.
	switch (e->op) {
	case SD_VFS_OP_FALLOC_COMMIT:
		settle_tentative(&rt->batch, e->cookie, 1);
		return 0;
	case SD_VFS_OP_FALLOC_ABORT:
		settle_tentative(&rt->batch, e->cookie, 0);
		return 0;
	case SD_VFS_OP_RENAME:
		handle_rename(rt, e);
		return 0;
	case SD_VFS_OP_WRITEBACK:
		handle_writeback(rt, e);
		return 0;
	case SD_VFS_OP_DIO_SUBMIT:
		if (!e->data_len || e->data_len != e->size) {
			fprintf(stderr,
				"Invalid DIO submit payload: size=%llu data_len=%u cookie=0x%llx\n",
				e->size, e->data_len, e->cookie);
			rt->batch_error = 1;
		} else if (dio_stage_segment(&rt->dios, e->cookie, e->offset,
					     e->data, e->data_len,
					     e->flags) < 0) {
			fprintf(stderr,
				"Failed to stage DIO segment for cookie 0x%llx\n",
				e->cookie);
			rt->batch_error = 1;
		}
		return 0;
	case SD_VFS_OP_DIO_SUBMIT_DONE:
		dio_submit_done(rt, e->cookie, e->size);
		return 0;
	case SD_VFS_OP_DIO_ABORT:
		dio_abort(rt, e->cookie);
		return 0;
	case SD_VFS_OP_DIO_DROP: {
		struct dio_tentative *dio = dio_find(&rt->dios, e->cookie);

		if (dio)
			dio_remove(&rt->dios, dio);
		return 0;
	}
	case SD_VFS_OP_DIO_COMPLETE:
		in_tree = e->name[0] &&
			  resolve_event_path(rt, &e->parent, e->name, path,
					     sizeof(path)) == 0;
		if (in_tree && correct_event_path(rt, e, path, sizeof(path)) < 0)
			goto no_name;
		if (in_tree)
			learn_file(rt, key, path);
		dio_note_completion(rt, e->cookie, e->ret, key,
				    in_tree ? path : NULL);
		return 0;
	case SD_VFS_OP_CHMOD:
	case SD_VFS_OP_CHOWN:
		// The root of the tree has no name in it.
		if (!e->name[0]) {
			record(rt, e, ".", NULL, 0);
			return 0;
		}
		break;
	}

	if (resolve_event_path(rt, &e->parent, e->name, path, sizeof(path)) != 0)
		return 0;

	switch (e->op) {
	case SD_VFS_OP_MMAP:
		// An O_TMPFILE file has no name until it is linked.
		if (correct_event_path(rt, e, path, sizeof(path)) < 0)
			return 0;
		break;
	case SD_VFS_OP_CHMOD:
	case SD_VFS_OP_CHOWN:
	case SD_VFS_OP_WRITE:
	case SD_VFS_OP_TRUNCATE:
	case SD_VFS_OP_ZERO_RANGE:
	case SD_VFS_OP_READBACK:
	case SD_VFS_OP_LINK:
		if (correct_event_path(rt, e, path, sizeof(path)) < 0)
			goto no_name;
		break;
	}

	switch (e->op) {
	case SD_VFS_OP_CREATE:
		record(rt, e, path, NULL, 0);
		learn_file(rt, key, path);
		break;
	case SD_VFS_OP_SYMLINK:
	case SD_VFS_OP_CHMOD:
	case SD_VFS_OP_CHOWN:
		record(rt, e, path, NULL, 0);
		break;
	case SD_VFS_OP_WRITE:
		if (!e->data_len || e->data_len != e->size) {
			fprintf(stderr,
				"Invalid WRITE payload from BPF for %s: size=%llu data_len=%u\n",
				path, e->size, e->data_len);
			rt->batch_error = 1;
			break;
		}
		record(rt, e, path, NULL, e->flags & SD_VFS_EVENT_F_TRUNCATED);
		if (e->flags & SD_VFS_EVENT_F_TRUNCATED) {
			fprintf(stderr,
				"WRITE for %s exceeded BPF capture limits at offset %llu\n",
				path, e->offset);
			rt->batch_error = 1;
		}
		learn_file(rt, key, path);
		break;
	case SD_VFS_OP_TRUNCATE:
	case SD_VFS_OP_ZERO_RANGE:
		flags = e->flags & ~(SD_VFS_EVENT_F_TENTATIVE |
				      SD_VFS_EVENT_F_NAME_GONE);
		if (e->op == SD_VFS_OP_ZERO_RANGE &&
		    (!e->size || (flags & ~SD_VFS_ZERO_RANGE_F_KEEP_SIZE))) {
			fprintf(stderr,
				"Invalid ZERO_RANGE event for %s: offset=%llu size=%llu flags=0x%x\n",
				path, e->offset, e->size, e->flags);
			rt->batch_error = 1;
			break;
		}
		if (record(rt, e, path, NULL, flags) == 0 &&
		    (e->flags & SD_VFS_EVENT_F_TENTATIVE))
			mark_last_tentative(&rt->batch, e->cookie);
		learn_file(rt, key, path);
		break;
	case SD_VFS_OP_UNLINK:
		if (record(rt, e, path, NULL, 0) == 0)
			rt->batch.records[rt->batch.count - 1].last_link =
				!!(e->flags & SD_VFS_EVENT_F_LAST_LINK);
		forget_name(rt, key, path, e->flags & SD_VFS_EVENT_F_LAST_LINK);
		break;
	case SD_VFS_OP_LINK: {
		char new_path[PATH_MAX];

		if (resolve_event_path(rt, &e->new_parent, e->new_name,
				       new_path, sizeof(new_path)) == 0) {
			record(rt, e, path, new_path, 0);
			learn_name(rt, key, path);
			learn_name(rt, key, new_path);
			learn_file(rt, key, new_path);
		}
		break;
	}
	case SD_VFS_OP_MKDIR:
		record(rt, e, path, NULL, 0);
		if (upsert_path(&rt->dirs, key, path) < 0)
			rt->batch_error = 1;
		break;
	case SD_VFS_OP_RMDIR:
		record(rt, e, path, NULL, 0);
		remove_subtree(&rt->dirs, path);
		break;
	case SD_VFS_OP_MMAP:
		// mmap() itself changes nothing. Learn the path for the writeback.
		learn_file(rt, key, path);
		break;
	case SD_VFS_OP_READBACK:
		learn_file(rt, key, path);
		if (add_dirty_range(&rt->dirty, key, e->offset, e->size) < 0)
			rt->batch_error = 1;
		break;
	case SD_VFS_OP_IMPORT:
		import_file(rt, e, path);
		break;
	default:
		break;
	}

	return 0;

no_name:
	fprintf(stderr,
		"File %llu:%llu changed after losing the name %s, and no other name is known\n",
		key->dev, key->ino, e->name);
	rt->batch_error = 1;
	return 0;
}

static void usage(const char *prog)
{
	fprintf(stderr,
		"Usage:\n"
		"  sudo %s [flags] <target_dir> [output_file]\n"
		"  sudo %s [flags] --socket <socket_path> <target_dir>\n"
		"\n"
		"  target_dir  Directory tree to seed and capture.\n"
		"  output_file Default: " STATEDIFF_VFS_DEFAULT_OUTPUT "\n"
		"  socket_path Unix socket for incremental get-and-clear capture.\n"
		"\n"
		"Flags:\n"
		"  --no-parent-check  Keep running after the launching process exits.\n"
		"                     Socket mode otherwise stops once reparented.\n"
		"  --mmap-snapshot    Capture writable-shared mmap content (e.g. SQLite\n"
		"                     shm/WAL-index). Each capture flushes mmap'd files\n"
		"                     with sync_file_range() and pread()s the dirtied\n"
		"                     ranges. Off by default: mmap stores are NOT\n"
		"                     captured unless this flag is given.\n"
		"  --no-lock-order    Send write, truncate, create, and fallocate\n"
		"                     events after the inode lock is released. Writers\n"
		"                     that share a file wait less, but concurrent\n"
		"                     changes to the same bytes may be replayed in the\n"
		"                     wrong order.\n"
		"  --no-prune         Keep the changes to files that are deleted later in\n"
		"                     the same batch.\n"
		"  --coalesce-cache BYTES\n"
		"                     Memory for the content of recent writes, so that a\n"
		"                     write only sends the bytes that differ. Default\n"
		"                     64 MiB. 0 sends every write in full.\n"
		"  --compress         Send batches as zstd frames when that is smaller.\n"
		"  --ring-size BYTES  Ring buffer size, a power of two. Default 64 MiB.\n"
		"                     Meant for tests. A write that does not fit is\n"
		"                     refused with ENOSPC before it changes the file.\n",
		prog, prog);
}

// The kernel wants a power of two that is a multiple of the page size.
static int parse_ring_size(const char *arg)
{
	char *end;
	unsigned long size;

	errno = 0;
	size = strtoul(arg, &end, 0);
	if (errno || end == arg || *end || (size & (size - 1)) ||
	    size < 2UL * STATEDIFF_VFS_RING_MARGIN || size > 1UL << 30) {
		fprintf(stderr,
			"Invalid ring size %s: expected a power of two from "
			"2 MiB to 1 GiB, in bytes\n", arg);
		return -1;
	}
	ring_size = size;
	return 0;
}

static int read_stats(struct statediff_vfs_bpf *skel,
		      struct statediff_vfs_stats *stats)
{
	unsigned int key = 0;
	int fd;

	if (!skel)
		return -1;
	fd = bpf_map__fd(skel->maps.stats);
	if (fd < 0)
		return -1;
	memset(stats, 0, sizeof(*stats));
	return bpf_map_lookup_elem(fd, &key, stats);
}

static unsigned long long stats_loss_count(
	const struct statediff_vfs_stats *stats)
{
	return stats->ringbuf_drops + stats->write_bytes_dropped +
		stats->path_read_failures + stats->payload_read_failures +
		stats->dio_iocb_read_failures +
		stats->dio_iovec_read_failures +
		stats->dio_payload_read_failures +
		stats->fallocate_unsupported + stats->internal_failures;
}

// Position of the struct dentry * among the arguments of a kernel function.
static int find_dentry_arg(const struct btf *btf, const char *name)
{
	int id = btf__find_by_name_kind(btf, name, BTF_KIND_FUNC);
	const struct btf_type *proto;
	int i;

	if (id < 0)
		return -1;
	proto = btf__type_by_id(btf, btf__type_by_id(btf, id)->type);
	for (i = 0; i < btf_vlen(proto); i++) {
		const struct btf_type *t =
			btf__type_by_id(btf, btf_params(proto)[i].type);

		if (!t || !btf_is_ptr(t))
			continue;
		t = btf__type_by_id(btf, t->type);
		if (t && btf_is_struct(t) &&
		    strcmp(btf__name_by_offset(btf, t->name_off), "dentry") == 0)
			return i;
	}
	return -1;
}

/*
 * vfs_mkdir() returns int on older kernels and the created dentry on newer
 * ones. Two fexit programs cover both shapes, and only the one whose argument
 * list matches the running kernel can be loaded, so the other is disabled
 * here. The running kernel's BTF is the authority on which applies.
 *
 * The same goes for do_filp_open(), which Linux 7.0 renamed to do_file_open().
 *
 * iomap_file_buffered_write() is absent from kernels built without iomap, which
 * cannot mount XFS either, so its program is disabled there.
 */
static int select_kernel_programs(struct statediff_vfs_bpf *skel)
{
	const struct btf_type *proto;
	const struct btf_type *ret;
	const struct btf_type *func;
	struct btf *btf;
	int returns_ptr = -1;
	int has_writev;
	int dentry_arg;
	int id;

	btf = btf__load_vmlinux_btf();
	if (!btf) {
		fprintf(stderr, "Failed to load kernel BTF: %s\n",
			strerror(errno));
		return -1;
	}

	id = btf__find_by_name_kind(btf, "vfs_mkdir", BTF_KIND_FUNC);
	if (id > 0) {
		func = btf__type_by_id(btf, id);
		proto = func ? btf__type_by_id(btf, func->type) : NULL;
		if (proto) {
			ret = btf__type_by_id(btf, proto->type);
			while (ret && (btf_is_mod(ret) || btf_is_typedef(ret)))
				ret = btf__type_by_id(btf, ret->type);
			returns_ptr = ret && btf_is_ptr(ret);
		}
	}
	// Linux 7.0 renamed do_filp_open() to do_file_open().
	if (btf__find_by_name_kind(btf, "do_filp_open", BTF_KIND_FUNC) < 0) {
		bpf_program__set_autoload(skel->progs.handle_do_filp_open_entry,
					  false);
		bpf_program__set_autoload(skel->progs.handle_do_filp_open, false);
	}
	if (btf__find_by_name_kind(btf, "do_file_open", BTF_KIND_FUNC) < 0) {
		bpf_program__set_autoload(skel->progs.handle_do_file_open_entry,
					  false);
		bpf_program__set_autoload(skel->progs.handle_do_file_open, false);
	}
	if (btf__find_by_name_kind(btf, "iomap_file_buffered_write",
				   BTF_KIND_FUNC) < 0)
		bpf_program__set_autoload(
			skel->progs.handle_iomap_buffered_write_ret, false);
	if (btf__find_by_name_kind(btf, "iomap_dio_complete",
				   BTF_KIND_FUNC) < 0) {
		bpf_program__set_autoload(
			skel->progs.handle_iomap_dio_complete, false);
		bpf_program__set_autoload(
			skel->progs.handle_iomap_dio_complete_ret, false);
	}
	// fexit is reliable where a kretprobe is not, but needs BTF.
	has_writev = btf__find_by_name_kind(btf, "vfs_writev",
					    BTF_KIND_FUNC) >= 0;
	bpf_program__set_autoload(skel->progs.handle_vfs_writev_fentry,
				  has_writev);
	bpf_program__set_autoload(skel->progs.handle_vfs_writev_fexit,
				  has_writev);
	bpf_program__set_autoload(skel->progs.handle_vfs_writev, !has_writev);
	bpf_program__set_autoload(skel->progs.handle_vfs_writev_ret,
				  !has_writev);
	dentry_arg = find_dentry_arg(btf, "vfs_create");
	if (dentry_arg >= 0)
		skel->rodata->vfs_create_dentry_arg = (unsigned int)dentry_arg;
	else
		bpf_program__set_autoload(skel->progs.handle_vfs_create_ret,
					  false);
	btf__free(btf);

	if (returns_ptr < 0) {
		fprintf(stderr,
			"Failed to determine the return type of vfs_mkdir from kernel BTF\n");
		return -1;
	}

	bpf_program__set_autoload(skel->progs.handle_vfs_mkdir_ret,
				  !returns_ptr);
	bpf_program__set_autoload(skel->progs.handle_vfs_mkdir_ret_dentry,
				  returns_ptr);
	return 0;
}

// Fail closed. Any non-zero counter means the batch no longer describes the
// tree, so the caller must report an error instead of shipping a partial diff.
/*
 * How many times the kernel skipped one of the programs. It does so when another
 * thread was preempted inside that program on the same CPU, which happens on
 * kernels with full or lazy preemption (the only choices since Linux 7.0).
 * Each skipped run may be a change that no event reports.
 */
static int read_skipped_runs(struct statediff_vfs_bpf *skel,
			     unsigned long long *skipped)
{
	struct bpf_program *prog;

	*skipped = 0;
	bpf_object__for_each_program(prog, skel->obj) {
		struct bpf_prog_info info = {};
		__u32 len = sizeof(info);
		int fd = bpf_program__fd(prog);

		if (fd < 0)
			continue; // not loaded on this kernel
		if (bpf_prog_get_info_by_fd(fd, &info, &len) < 0)
			return -1;
		*skipped += info.recursion_misses;
	}
	return 0;
}

// Warn if the kernel can skip programs. debugfs may be missing, so it is a hint.
static void warn_about_preemption(void)
{
	char mode[128] = "";
	FILE *fp = fopen("/sys/kernel/debug/sched/preempt", "r");

	if (!fp)
		return;
	if (fgets(mode, sizeof(mode), fp) &&
	    (strstr(mode, "(full)") || strstr(mode, "(lazy)")))
		fprintf(stderr,
			"WARNING: this kernel runs with full or lazy preemption, so it can "
			"skip events when threads compete for a CPU. The capture then fails. "
			"Boot with preempt=voluntary if the kernel supports it.\n");
	fclose(fp);
}

static int check_capture_loss(struct statediff_vfs_bpf *skel)
{
	struct statediff_vfs_stats stats;
	unsigned long long skipped;
	unsigned long long lost;

	if (read_stats(skel, &stats) < 0 ||
	    read_skipped_runs(skel, &skipped) < 0) {
		fprintf(stderr, "Failed to read BPF capture status: %s\n",
			strerror(errno));
		return -1;
	}

	lost = stats_loss_count(&stats) + skipped;
	if (!lost)
		return 0;

	fprintf(stderr,
		"VFS capture is incomplete: ringbuf_drops=%llu write_bytes_dropped=%llu path_read_failures=%llu payload_read_failures=%llu dio_iocb_read_failures=%llu dio_iovec_read_failures=%llu dio_payload_read_failures=%llu fallocate_unsupported=%llu internal_failures=%llu skipped_runs=%llu\n",
		stats.ringbuf_drops, stats.write_bytes_dropped,
		stats.path_read_failures, stats.payload_read_failures,
		stats.dio_iocb_read_failures, stats.dio_iovec_read_failures,
		stats.dio_payload_read_failures, stats.fallocate_unsupported,
		stats.internal_failures, skipped);
	return -1;
}

/*
 * Level-triggered EPOLLIN registration. Readiness is re-reported until the fd
 * is actually drained, so a partially serviced socket cannot be missed.
 */
static int epoll_watch(int epoll_fd, int fd)
{
	struct epoll_event ev = {};

	if (epoll_fd < 0 || fd < 0)
		return 0;
	ev.events = EPOLLIN;
	ev.data.fd = fd;
	return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static void epoll_unwatch(int epoll_fd, int fd)
{
	if (epoll_fd >= 0 && fd >= 0)
		epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
}

static void close_capture_client(struct capture_socket *sock)
{
	if (sock->client_fd >= 0) {
		// Deregister before the descriptor number can be reused.
		epoll_unwatch(sock->epoll_fd, sock->client_fd);
		close(sock->client_fd);
	}
	sock->client_fd = -1;
}

static void close_capture_socket(struct capture_socket *sock)
{
	close_capture_client(sock);
	if (sock->listen_fd >= 0)
		close(sock->listen_fd);
	sock->listen_fd = -1;
	if (sock->path)
		unlink(sock->path);
}

static int initialize_capture_socket(struct capture_socket *sock,
				     const char *path)
{
	struct sockaddr_un addr = {};
	int flags;

	if (!path || !path[0] || strlen(path) >= sizeof(addr.sun_path)) {
		errno = ENAMETOOLONG;
		return -1;
	}

	sock->path = path;
	sock->listen_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
	if (sock->listen_fd < 0)
		return -1;

	addr.sun_family = AF_UNIX;
	memcpy(addr.sun_path, path, strlen(path) + 1);
	unlink(path);
	if (bind(sock->listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 ||
	    chmod(path, 0600) < 0 || listen(sock->listen_fd, 1) < 0)
		goto err;

	flags = fcntl(sock->listen_fd, F_GETFL, 0);
	if (flags < 0 ||
	    fcntl(sock->listen_fd, F_SETFL, flags | O_NONBLOCK) < 0)
		goto err;
	return 0;

err:
	close_capture_socket(sock);
	return -1;
}

static unsigned long long monotonic_ms(void)
{
	struct timespec now;

	clock_gettime(CLOCK_MONOTONIC, &now);
	return (unsigned long long)now.tv_sec * 1000 +
		(unsigned long long)now.tv_nsec / 1000000;
}

/*
 * A libaio write that has completed, but whose submission has not returned yet.
 * The service may already have been told that it is done.
 */
static int dio_completion_waits(const struct dio_table *t)
{
	size_t i;

	for (i = 0; i < t->count; i++) {
		if (t->entries[i].completion_seen && !t->entries[i].submit_done)
			return 1;
	}
	return 0;
}

/*
 * A batch may not be closed around a tentative record: sending it would ship an
 * fallocate that can still fail, and holding it back would withhold the mutations
 * recorded after it. The event that settles it is moments away, so wait for it.
 * Events that arrive meanwhile join this batch in order.
 */
static void wait_for_unsettled(struct statediff_vfs_bpf *skel,
			       struct ring_buffer *rb, struct runtime_state *rt)
{
	unsigned long long deadline = monotonic_ms() + FALLOC_WAIT_MS;

	while (rt->batch.tentative_count || dio_completion_waits(&rt->dios)) {
		struct statediff_vfs_stats stats;
		int consumed;

		// A dropped commit never arrives, so stop once anything was lost.
		if (rt->batch_error || read_stats(skel, &stats) < 0 ||
		    stats_loss_count(&stats)) {
			rt->batch_error = 1;
			return;
		}
		if (monotonic_ms() >= deadline) {
			fprintf(stderr,
				"Operations are still running after %d ms\n",
				FALLOC_WAIT_MS);
			rt->batch_error = 1;
			return;
		}
		consumed = ring_buffer__poll(rb, 10);
		if (consumed < 0 && consumed != -EINTR) {
			fprintf(stderr, "Failed to drain VFS events: %d\n",
				consumed);
			rt->batch_error = 1;
		}
	}
}

static void drain_events(struct ring_buffer *rb, struct runtime_state *rt)
{
	int consumed = ring_buffer__consume(rb);

	if (consumed < 0) {
		fprintf(stderr, "Failed to drain VFS events: %d\n", consumed);
		rt->batch_error = 1;
	}
}

// How often a file that keeps being renamed is looked up again.
#define READ_BACK_ATTEMPTS 100

// Turn every dirty range into WRITE records.
static void read_back_all(struct statediff_vfs_bpf *skel,
			  struct ring_buffer *rb, struct runtime_state *rt)
{
	int attempts = 0;
	size_t i = 0;

	merge_dirty_ranges(&rt->dirty);
	while (i < rt->dirty.count && !rt->batch_error) {
		struct dirty_range range = rt->dirty.entries[i];
		int rc = read_back(rt, &range);

		if (rc == 0) {
			i++;
			attempts = 0;
			continue;
		}
		if (rc < 0 || ++attempts > READ_BACK_ATTEMPTS) {
			fprintf(stderr, "Failed to read back file %llu:%llu: %s\n",
				range.key.dev, range.key.ino,
				rc < 0 ? strerror(errno) : "it keeps moving");
			rt->batch_error = 1;
			break;
		}
		// Renamed or deleted. The event is there or about to arrive.
		ring_buffer__poll(rb, 1);
		wait_for_unsettled(skel, rb, rt);
	}
	rt->dirty.count = 0;
}

static void free_record(struct batch_record *record)
{
	free(record->path);
	free(record->new_path);
	free(record->data);
	record->path = NULL;
}

// Close the gaps that free_record() left.
static void compact_batch(struct event_batch *b)
{
	size_t kept = 0;
	size_t i;

	for (i = 0; i < b->count; i++) {
		if (b->records[i].path)
			b->records[kept++] = b->records[i];
	}
	b->count = kept;
}

// A file and the index of the record that removes it.
#define NEVER_SEEN SIZE_MAX
#define NOT_REMOVED (SIZE_MAX - 1)
struct removed_file {
	struct statediff_vfs_inode_key key;
	size_t record;
};

static size_t removed_slot(const struct removed_file *t, size_t mask,
			   const struct statediff_vfs_inode_key *key)
{
	size_t i = (key->ino * 0x9e3779b97f4a7c15ULL ^ key->dev) & mask;

	while (t[i].record != NEVER_SEEN && !key_equal(&t[i].key, key))
		i = (i + 1) & mask;
	return i;
}

/*
 * Drop the changes to files that a later record in this batch removes. SQLite,
 * for example, creates and deletes a journal file in every transaction.
 *
 * The records are scanned from the newest to the oldest, so a file that is
 * recreated keeps everything after its last removal. An UNLINK only counts if it
 * removed the last name, because the content is visible through any other. RENAME
 * and LINK end the search for the files seen so far: the older records of a file
 * are what its other path gets its content from.
 *
 * The UNLINK stays if the file is older than the batch. If the batch creates it
 * too, neither record is needed.
 */
static int prune_batch(struct event_batch *b)
{
	struct removed_file *removed;
	// Removals from this record on no longer count.
	size_t barrier = NOT_REMOVED;
	size_t size = 16;
	size_t unlinks = 0;
	size_t i;

	for (i = 0; i < b->count; i++)
		unlinks += b->records[i].last_link;
	if (!unlinks)
		return 0;
	while (size < unlinks * 2)
		size *= 2;
	removed = malloc(size * sizeof(*removed));
	if (!removed)
		return -1;
	for (i = 0; i < size; i++)
		removed[i].record = NEVER_SEEN;

	for (i = b->count; i-- > 0;) {
		struct batch_record *record = &b->records[i];
		struct removed_file *file =
			&removed[removed_slot(removed, size - 1, &record->key)];

		switch (record->op) {
		case SD_VFS_OP_RENAME:
		case SD_VFS_OP_LINK:
			barrier = i;
			break;
		case SD_VFS_OP_UNLINK:
			if (!record->last_link)
				break;
			file->key = record->key;
			file->record = i;
			break;
		case SD_VFS_OP_CREATE:
		case SD_VFS_OP_SYMLINK:
			if (file->record < barrier) {
				free_record(&b->records[file->record]);
				free_record(record);
			}
			// The inode may have been another file before.
			if (file->record != NEVER_SEEN)
				file->record = NOT_REMOVED;
			break;
		case SD_VFS_OP_WRITE:
		case SD_VFS_OP_TRUNCATE:
		case SD_VFS_OP_ZERO_RANGE:
		case SD_VFS_OP_CHMOD:
		case SD_VFS_OP_CHOWN:
			if (file->record < barrier)
				free_record(record);
			break;
		}
	}
	free(removed);
	compact_batch(b);
	return 0;
}

struct split_write {
	struct event_batch *out;
	const struct batch_record *write;
};

// Add one part of a WRITE as a record of its own.
static int add_split_write(void *ctx, size_t start, size_t len)
{
	struct split_write *s = ctx;
	struct batch_record part = *s->write;

	if (s->out->count == s->out->cap && grow_event_batch(s->out) < 0)
		return -1;
	part.offset += start;
	part.size = len;
	part.data_len = (unsigned int)len;
	part.path = strdup(s->write->path);
	part.data = malloc(len);
	if (!part.path || !part.data) {
		free(part.path);
		free(part.data);
		return -1;
	}
	memcpy(part.data, (const char *)s->write->data + start, len);
	s->out->records[s->out->count++] = part;
	return 0;
}

/*
 * Reduce each WRITE to the bytes that differ from what the backups have by then.
 * Records before `optimized` went through this in an earlier capture that could
 * not be sent, and the cache already counts them.
 */
static int coalesce_batch(struct runtime_state *rt)
{
	struct event_batch *b = &rt->batch;
	struct event_batch out = { .next_seq = b->next_seq };
	size_t i;

	for (i = 0; i < b->count; i++) {
		struct batch_record *record = &b->records[i];

		if (i >= b->optimized) {
			struct split_write split = { &out, record };

			switch (record->op) {
			case SD_VFS_OP_WRITE:
				// Each part repeats the header and the path.
				if (known_bytes_write(
					    rt->known, &record->key,
					    record->offset, record->data,
					    record->data_len,
					    sizeof(struct statediff_vfs_record_header) +
					    strlen(record->path),
					    add_split_write, &split) < 0)
					goto err;
				continue;
			case SD_VFS_OP_CREATE:
				known_bytes_forget(rt->known, &record->key, 0,
						   ULLONG_MAX);
				break;
			case SD_VFS_OP_UNLINK:
				if (record->last_link)
					known_bytes_forget(rt->known,
							   &record->key, 0,
							   ULLONG_MAX);
				break;
			case SD_VFS_OP_TRUNCATE:
				known_bytes_forget(rt->known, &record->key,
						   record->size, ULLONG_MAX);
				break;
			case SD_VFS_OP_ZERO_RANGE:
				known_bytes_forget(rt->known, &record->key,
						   record->offset,
						   record->offset + record->size);
				break;
			}
		}
		if (out.count == out.cap && grow_event_batch(&out) < 0)
			goto err;
		out.records[out.count++] = *record;
		// The new batch owns the strings and the data now.
		record->path = NULL;
		record->new_path = NULL;
		record->data = NULL;
	}
	free_event_batch(b);
	*b = out;
	return 0;

err:
	free_event_batch(&out);
	return -1;
}

static int optimize_batch(struct runtime_state *rt)
{
	if (rt->batch.count == rt->batch.optimized)
		return 0;
	if (prune && !rt->batch.optimized && prune_batch(&rt->batch) < 0)
		return -1;
	if (rt->known && coalesce_batch(rt) < 0)
		return -1;
	rt->batch.optimized = rt->batch.count;
	return 0;
}

// Collect everything that happened up to now, and fail closed if any is lost.
static int close_batch(struct statediff_vfs_bpf *skel, struct ring_buffer *rb,
		       struct runtime_state *rt)
{
	drain_events(rb, rt);
	if (mmap_snapshot) {
		if (snapshot_mmap_files(rt, bpf_map__fd(skel->maps.mmap_files)) < 0) {
			fprintf(stderr, "Failed to flush mapped files: %s\n",
				strerror(errno));
			rt->batch_error = 1;
		}
		drain_events(rb, rt);
	}
	wait_for_unsettled(skel, rb, rt);
	read_back_all(skel, rb, rt);
	if (check_capture_loss(skel) < 0)
		rt->batch_error = 1;
	if (!rt->batch_error && optimize_batch(rt) < 0) {
		fprintf(stderr, "Failed to optimize a batch: %s\n",
			strerror(errno));
		rt->batch_error = 1;
	}
	return rt->batch_error ? -1 : 0;
}

/*
 * Send one complete batch and retain it if the client disconnects. If `discard`
 * is set, drop it instead and answer with a zero length.
 */
static int capture_and_send(struct capture_socket *sock, int discard,
			    struct statediff_vfs_bpf *skel,
			    struct ring_buffer *rb, struct runtime_state *rt)
{
	uint64_t wire_error = htole64(STATEDIFF_VFS_SOCKET_ERROR_SIZE);

	if (close_batch(skel, rb, rt) < 0) {
		// Tell the client that the batch is incomplete before closing.
		send_all(sock->client_fd, &wire_error, sizeof(wire_error));
		return -1;
	}

	if (discard) {
		reset_event_batch(&rt->batch);
		known_bytes_clear(rt->known);
	}
	if (send_batch(sock->client_fd, &rt->batch) < 0) {
		fprintf(stderr,
			"Failed to send VFS batch; retaining %zu record(s): %s\n",
			rt->batch.count, strerror(errno));
		return 1;
	}

	reset_event_batch(&rt->batch);
	return 0;
}

static int service_capture_socket(struct capture_socket *sock,
				  struct statediff_vfs_bpf *skel,
				  struct ring_buffer *rb,
				  struct runtime_state *rt)
{
	char commands[32];
	ssize_t received;
	size_t i;

	if (sock->client_fd < 0) {
		struct timeval send_timeout = { .tv_sec = 10, .tv_usec = 0 };

		sock->client_fd = accept4(sock->listen_fd, NULL, NULL, SOCK_CLOEXEC);
		if (sock->client_fd < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
				return 0;
			fprintf(stderr, "Failed to accept capture client: %s\n",
				strerror(errno));
			return -1;
		}
		setsockopt(sock->client_fd, SOL_SOCKET, SO_SNDTIMEO,
			   &send_timeout, sizeof(send_timeout));
		// Watch the client descriptor for capture commands.
		if (epoll_watch(sock->epoll_fd, sock->client_fd) < 0) {
			fprintf(stderr, "Failed to watch capture client: %s\n",
				strerror(errno));
			close_capture_client(sock);
			return -1;
		}
	}

	received = recv(sock->client_fd, commands, sizeof(commands), MSG_DONTWAIT);
	if (received < 0) {
		if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
			return 0;
		fprintf(stderr, "Capture client receive failed: %s\n",
			strerror(errno));
		close_capture_client(sock);
		return 0;
	}
	if (received == 0) {
		close_capture_client(sock);
		return 0;
	}

	for (i = 0; i < (size_t)received; i++) {
		int rc;

		if (commands[i] != STATEDIFF_VFS_SOCKET_GET &&
		    commands[i] != STATEDIFF_VFS_SOCKET_CLEAR) {
			fprintf(stderr, "Unknown capture command: 0x%02x\n",
				(unsigned char)commands[i]);
			close_capture_client(sock);
			return 0;
		}

		rc = capture_and_send(sock,
				      commands[i] == STATEDIFF_VFS_SOCKET_CLEAR,
				      skel, rb, rt);
		if (rc < 0)
			return -1;
		if (rc > 0) {
			close_capture_client(sock);
			return 0;
		}
	}
	return 0;
}

int main(int argc, char **argv)
{
	struct statediff_vfs_bpf *skel = NULL;
	struct ring_buffer *rb = NULL;
	struct runtime_state rt = {};
	struct capture_socket capture_socket = {
		.listen_fd = -1,
		.client_fd = -1,
		.epoll_fd = -1,
	};
	const char *target_dir;
	const char *socket_path = NULL;
	pid_t parent_pid = 0;
	char resolved[PATH_MAX];
	struct stat st;
	int no_parent_check = 0;
	int epoll_fd = -1;
	int rb_epoll_fd = -1;
	int i, j;
	int err = 0;

	/*
	 * Strip the optional leading flags so the positional parsing below keeps
	 * accepting exactly the argument forms it always has.
	 */
	for (i = 1; i < argc; i++) {
		int consumed_args = 1;

		if (strcmp(argv[i], "--no-parent-check") == 0) {
			no_parent_check = 1;
		} else if (strcmp(argv[i], "--mmap-snapshot") == 0) {
			mmap_snapshot = 1;
		} else if (strcmp(argv[i], "--no-lock-order") == 0) {
			lock_order = 0;
		} else if (strcmp(argv[i], "--no-prune") == 0) {
			prune = 0;
		} else if (strcmp(argv[i], "--compress") == 0) {
			compress_batches = 1;
		} else if (strcmp(argv[i], "--coalesce-cache") == 0 &&
			   i + 1 < argc) {
			char *end;

			errno = 0;
			coalesce_cache = strtoul(argv[i + 1], &end, 0);
			if (errno || end == argv[i + 1] || *end) {
				fprintf(stderr, "Invalid cache size %s\n",
					argv[i + 1]);
				return 1;
			}
			consumed_args = 2;
		} else if (strcmp(argv[i], "--ring-size") == 0 && i + 1 < argc) {
			if (parse_ring_size(argv[i + 1]) < 0)
				return 1;
			consumed_args = 2;
		} else {
			continue;
		}
		for (j = i; j + consumed_args < argc; j++)
			argv[j] = argv[j + consumed_args];
		argc -= consumed_args;
		i--;
	}

	if (argc == 4 && strcmp(argv[1], "--socket") == 0) {
		socket_path = argv[2];
		target_dir = argv[3];
	} else if (argc >= 2 && argc <= 3) {
		target_dir = argv[1];
		rt.output_path = argc == 3 ? argv[2] :
			STATEDIFF_VFS_DEFAULT_OUTPUT;
	} else {
		usage(argv[0]);
		return 1;
	}

	rt.batch.next_seq = 1;
	// Anything less than a page could not hold a single one.
	if (coalesce_cache >= 4096) {
		rt.known = known_bytes_new(coalesce_cache);
		if (!rt.known) {
			fprintf(stderr, "Failed to allocate the content cache\n");
			return 1;
		}
	}

	if (!realpath(target_dir, resolved)) {
		fprintf(stderr, "Failed to resolve %s: %s\n",
			target_dir, strerror(errno));
		return 1;
	}
	if (stat(resolved, &st) < 0) {
		fprintf(stderr, "Failed to stat %s: %s\n",
			resolved, strerror(errno));
		return 1;
	}
	if (!S_ISDIR(st.st_mode)) {
		fprintf(stderr, "Target is not a directory: %s\n", resolved);
		return 1;
	}
	if (snprintf(rt.root, sizeof(rt.root), "%s", resolved) < 0 ||
	    strlen(resolved) >= sizeof(rt.root)) {
		fprintf(stderr, "Target path is too long: %s\n", resolved);
		return 1;
	}

	libbpf_set_print(libbpf_print_fn);
	signal(SIGINT, sig_handler);
	signal(SIGTERM, sig_handler);
	signal(SIGPIPE, SIG_IGN);
	if (socket_path && !no_parent_check) {
		/*
		 * A supervisor may stop its child with SIGKILL, which bypasses
		 * any shutdown hook. Remember the launching pid and stop once
		 * this process is reparented, so the probes and the socket
		 * cannot be orphaned.
		 */
		parent_pid = getppid();
		if (parent_pid == 1) {
			fprintf(stderr, "Failed to monitor parent: parent already exited\n");
			return 1;
		}
	}

	skel = statediff_vfs_bpf__open();
	if (!skel) {
		fprintf(stderr, "Failed to open BPF skeleton\n");
		err = -1;
		goto cleanup;
	}

	skel->rodata->ignored_pid = (unsigned int)getpid();
	skel->rodata->lock_order = (unsigned int)lock_order;
	skel->rodata->ring_size = ring_size;
	err = bpf_map__set_max_entries(skel->maps.rb, (unsigned int)ring_size);
	if (err) {
		fprintf(stderr, "Failed to size the ring buffer: %d\n", err);
		goto cleanup;
	}

	{
		int ncpus = libbpf_num_possible_cpus();
		unsigned int slots;

		if (ncpus < 1)
			ncpus = 1;
		slots = (unsigned int)ncpus + STATEDIFF_VFS_SPARE_SCRATCH;
		skel->rodata->cpu_count = (unsigned int)ncpus;
		err = bpf_map__set_max_entries(skel->maps.event_scratch, slots);
		if (!err)
			err = bpf_map__set_max_entries(
				skel->maps.event_scratch_busy, slots);
		if (err) {
			fprintf(stderr,
				"Failed to size event_scratch map: %d\n", err);
			goto cleanup;
		}
	}

	// Skip mmap-specific hooks unless snapshotting is enabled.
	if (!mmap_snapshot) {
		bpf_program__set_autoload(skel->progs.handle_security_mmap_file,
					  false);
		bpf_program__set_autoload(
			skel->progs.handle_security_file_mprotect, false);
		bpf_program__set_autoload(
			skel->progs.handle_folio_start_writeback, false);
	}

	// Without lock ordering its hooks would only cost time.
	if (!lock_order) {
		struct bpf_program *hooks[] = {
			skel->progs.handle_do_filp_open_entry,
			skel->progs.handle_do_file_open_entry,
			skel->progs.handle_d_instantiate_new,
			skel->progs.handle_d_instantiate,
			skel->progs.handle_d_move_ret,
			skel->progs.handle_file_modified_ret,
		};

		for (i = 0; i < (int)(sizeof(hooks) / sizeof(hooks[0])); i++)
			bpf_program__set_autoload(hooks[i], false);
	}

	if (select_kernel_programs(skel) < 0) {
		err = -1;
		goto cleanup;
	}

	err = statediff_vfs_bpf__load(skel);
	if (err) {
		fprintf(stderr, "Failed to load BPF skeleton: %d\n", err);
		goto cleanup;
	}

	rt.tracked_dirs_fd = bpf_map__fd(skel->maps.tracked_dirs);
	if (rt.tracked_dirs_fd < 0) {
		err = -1;
		fprintf(stderr, "Failed to access tracked_dirs map\n");
		goto cleanup;
	}
	warn_if_unordered_fs(resolved);
	if (seed_dir(&rt, resolved, ".") < 0) {
		err = -1;
		fprintf(stderr, "Failed to seed tracked directories under %s: %s\n",
			resolved, strerror(errno));
		goto cleanup;
	}
	err = statediff_vfs_bpf__attach(skel);
	if (err) {
		fprintf(stderr, "Failed to attach BPF programs: %d\n", err);
		goto cleanup;
	}

	rb = ring_buffer__new(bpf_map__fd(skel->maps.rb), handle_event, &rt, NULL);
	if (!rb) {
		err = -1;
		fprintf(stderr, "Failed to create ring buffer\n");
		goto cleanup;
	}
	if (socket_path &&
	    initialize_capture_socket(&capture_socket, socket_path) < 0) {
		err = -1;
		fprintf(stderr, "Failed to listen on capture socket %s: %s\n",
			socket_path, strerror(errno));
		goto cleanup;
	}

	/*
	 * One wait set for every source that must be able to wake the loop.
	 * ring_buffer__epoll_fd() is libbpf's own epoll fd, and an epoll fd is
	 * itself pollable and reports readable whenever any ring inside it has
	 * records, so nesting it here is the supported way to fold a ring
	 * buffer into an external event loop.
	 */
	epoll_fd = epoll_create1(EPOLL_CLOEXEC);
	if (epoll_fd < 0) {
		err = -1;
		fprintf(stderr, "Failed to create epoll set: %s\n",
			strerror(errno));
		goto cleanup;
	}
	rb_epoll_fd = ring_buffer__epoll_fd(rb);
	if (rb_epoll_fd < 0 || epoll_watch(epoll_fd, rb_epoll_fd) < 0) {
		err = -1;
		fprintf(stderr, "Failed to watch ring buffer: %s\n",
			strerror(errno));
		goto cleanup;
	}
	if (socket_path) {
		capture_socket.epoll_fd = epoll_fd;
		if (epoll_watch(epoll_fd, capture_socket.listen_fd) < 0) {
			err = -1;
			fprintf(stderr, "Failed to watch capture socket: %s\n",
				strerror(errno));
			goto cleanup;
		}
	}

	if (!lock_order)
		fprintf(stderr,
			"WARNING: lock ordering OFF; concurrent mutations of the "
			"same file are captured, but their order is NOT "
			"guaranteed.\n");
	warn_about_preemption();
	if (!mmap_snapshot)
		fprintf(stderr,
			"WARNING: mmap snapshot OFF; content written through "
			"writable shared mappings (e.g. SQLite shm/WAL-index) "
			"is NOT captured. Pass --mmap-snapshot to capture it.\n");

	while (!exiting) {
		struct epoll_event evs[8];
		int drain_rb = 0, service_sock = 0;
		int nready, k;

		if (parent_pid && getppid() != parent_pid) {
			fprintf(stderr, "Parent exited; stopping capture daemon\n");
			break;
		}

		/*
		 * Sleep on the ring buffer AND the capture socket at once. A
		 * ring_buffer__poll() would sleep on the ring buffer alone, so a
		 * capture command sitting in the socket receive queue could not
		 * wake this thread. It would wait out the timeout or the next
		 * filesystem event, adding up to 100 ms to every low-load
		 * capture. The timeout below no longer gates responsiveness --
		 * both real event sources wake us directly -- it only paces the
		 * parent-liveness and stats checks.
		 */
		nready = epoll_wait(epoll_fd, evs, (int)ARRAY_SIZE(evs), 100);
		if (nready < 0) {
			if (errno == EINTR)
				continue;
			err = -errno;
			fprintf(stderr, "Error waiting for events: %s\n",
				strerror(errno));
			break;
		}

		for (k = 0; k < nready; k++) {
			if (evs[k].data.fd == rb_epoll_fd)
				drain_rb = 1;
			else
				service_sock = 1;
		}

		if (drain_rb) {
			int consumed = ring_buffer__consume(rb);

			if (consumed < 0) {
				err = consumed;
				fprintf(stderr,
					"Error consuming ring buffer: %d\n",
					consumed);
				break;
			}
		}
		// capture_and_send drains the ring buffer before sending a batch.
		if (socket_path && (service_sock || nready == 0) &&
		    service_capture_socket(&capture_socket, skel, rb, &rt) < 0) {
			err = -EIO;
			break;
		}
	}

cleanup:
	// The client must be deregistered before epoll is closed.
	close_capture_socket(&capture_socket);
	capture_socket.epoll_fd = -1;
	if (epoll_fd >= 0)
		close(epoll_fd);
	if (rb && !socket_path) {
		if (close_batch(skel, rb, &rt) < 0) {
			fprintf(stderr,
				"Not writing %s because capture became incomplete\n",
				rt.output_path);
			if (err == 0)
				err = -1;
		} else if (write_batch_file(&rt.batch, rt.output_path) < 0) {
			fprintf(stderr, "Failed to write %s: %s\n",
				rt.output_path, strerror(errno));
			if (err == 0)
				err = -1;
		}
	}
	if (socket_path && rt.batch.count)
		fprintf(stderr, "Discarding %zu unsent VFS record(s) on exit\n",
			rt.batch.count);
	ring_buffer__free(rb);
	statediff_vfs_bpf__destroy(skel);
	if (rt.dios.count)
		fprintf(stderr,
			"Discarding %zu O_DIRECT write(s) still uncompleted at exit\n",
			rt.dios.count);
	dio_free_all(&rt.dios);
	free_event_batch(&rt.batch);
	free_path_table(&rt.dirs);
	free_path_table(&rt.files);
	free_path_table(&rt.links);
	free(rt.dirty.entries);
	known_bytes_free(rt.known);
	return err < 0 ? -err : err;
}
