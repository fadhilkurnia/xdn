// SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause)
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "known_bytes.h"

#define KNOWN_PAGE 4096U
#define FILE_BUCKETS 4096U

struct known_file;

// Bytes [valid_from, valid_to) of `data` are known.
struct known_page {
	struct known_file *file;
	unsigned long long index;
	unsigned int valid_from;
	unsigned int valid_to;
	struct known_page *hash_next;
	// The least recently used page is reused first.
	struct known_page *newer, *older;
	struct known_page *file_next, *file_prev;
	unsigned char data[KNOWN_PAGE];
};

struct known_file {
	struct statediff_vfs_inode_key key;
	struct known_page *pages;
	struct known_file *hash_next;
};

struct known_bytes {
	struct known_page **page_buckets;
	size_t page_bucket_count;
	struct known_file *file_buckets[FILE_BUCKETS];
	struct known_page *newest, *oldest;
	size_t count;
	size_t max_pages;
};

static size_t mix(unsigned long long a, unsigned long long b)
{
	unsigned long long h = a * 0x9e3779b97f4a7c15ULL ^ b;

	h *= 0xff51afd7ed558ccdULL;
	return (size_t)(h ^ (h >> 32));
}

static struct known_file **file_slot(struct known_bytes *k,
				     const struct statediff_vfs_inode_key *key)
{
	struct known_file **slot =
		&k->file_buckets[mix(key->ino, key->dev) % FILE_BUCKETS];

	while (*slot && ((*slot)->key.ino != key->ino ||
			 (*slot)->key.dev != key->dev))
		slot = &(*slot)->hash_next;
	return slot;
}

static struct known_page **page_slot(struct known_bytes *k,
				     const struct known_file *file,
				     unsigned long long index)
{
	struct known_page **slot =
		&k->page_buckets[mix((uintptr_t)file, index) %
				 k->page_bucket_count];

	while (*slot && ((*slot)->file != file || (*slot)->index != index))
		slot = &(*slot)->hash_next;
	return slot;
}

static void unlink_age(struct known_bytes *k, struct known_page *p)
{
	*(p->newer ? &p->newer->older : &k->newest) = p->older;
	*(p->older ? &p->older->newer : &k->oldest) = p->newer;
}

static void make_newest(struct known_bytes *k, struct known_page *p)
{
	p->newer = NULL;
	p->older = k->newest;
	*(k->newest ? &k->newest->newer : &k->oldest) = p;
	k->newest = p;
}

// Take a page out of every list, and drop its file if it was the last one.
static void detach_page(struct known_bytes *k, struct known_page *p)
{
	struct known_file *file = p->file;
	struct known_page **slot = page_slot(k, file, p->index);

	*slot = p->hash_next;
	unlink_age(k, p);
	*(p->file_prev ? &p->file_prev->file_next : &file->pages) = p->file_next;
	if (p->file_next)
		p->file_next->file_prev = p->file_prev;
	k->count--;
	if (!file->pages) {
		struct known_file **fslot = file_slot(k, &file->key);

		*fslot = file->hash_next;
		free(file);
	}
}

struct known_bytes *known_bytes_new(size_t max_bytes)
{
	struct known_bytes *k;

	if (max_bytes < KNOWN_PAGE)
		return NULL;
	k = calloc(1, sizeof(*k));
	if (!k)
		return NULL;
	k->max_pages = max_bytes / KNOWN_PAGE;
	k->page_bucket_count = k->max_pages;
	k->page_buckets = calloc(k->page_bucket_count, sizeof(*k->page_buckets));
	if (!k->page_buckets) {
		free(k);
		return NULL;
	}
	return k;
}

void known_bytes_clear(struct known_bytes *k)
{
	while (k && k->oldest) {
		struct known_page *p = k->oldest;

		detach_page(k, p);
		free(p);
	}
}

void known_bytes_free(struct known_bytes *k)
{
	if (!k)
		return;
	known_bytes_clear(k);
	free(k->page_buckets);
	free(k);
}

// Forget bytes [from, to) of one page.
static void forget_in_page(struct known_bytes *k, struct known_page *p,
			   unsigned int from, unsigned int to)
{
	if (from >= p->valid_to || to <= p->valid_from)
		return;
	if (from > p->valid_from) {
		// What lies behind a hole in the middle is forgotten as well.
		p->valid_to = from;
	} else if (to < p->valid_to) {
		p->valid_from = to;
	} else {
		detach_page(k, p);
		free(p);
	}
}

void known_bytes_forget(struct known_bytes *k,
			const struct statediff_vfs_inode_key *key,
			unsigned long long offset, unsigned long long end)
{
	struct known_file *file;
	struct known_page *p;
	struct known_page *next;

	if (!k || offset >= end)
		return;
	file = *file_slot(k, key);
	// The file goes away with its last page, but not before `next` is read.
	for (p = file ? file->pages : NULL; p; p = next) {
		unsigned long long start = p->index * KNOWN_PAGE;

		next = p->file_next;
		if (offset >= start + KNOWN_PAGE || end <= start)
			continue;
		forget_in_page(k, p,
			       offset > start ? (unsigned int)(offset - start) : 0,
			       end < start + KNOWN_PAGE ?
			       (unsigned int)(end - start) : KNOWN_PAGE);
	}
}

static struct known_page *get_page(struct known_bytes *k,
				   const struct statediff_vfs_inode_key *key,
				   unsigned long long index)
{
	struct known_file **fslot = file_slot(k, key);
	struct known_file *file = *fslot;
	struct known_page **slot;
	struct known_page *p;

	if (file) {
		p = *page_slot(k, file, index);
		if (p) {
			unlink_age(k, p);
			make_newest(k, p);
			return p;
		}
	}

	if (k->count >= k->max_pages) {
		p = k->oldest;
		detach_page(k, p);
	} else {
		p = malloc(sizeof(*p));
		if (!p)
			return NULL;
	}
	// Detaching a page can have freed the file or moved its slot.
	fslot = file_slot(k, key);
	file = *fslot;
	if (!file) {
		file = calloc(1, sizeof(*file));
		if (!file) {
			free(p);
			return NULL;
		}
		file->key = *key;
		*fslot = file;
	}
	p->file = file;
	p->index = index;
	p->valid_from = 0;
	p->valid_to = 0;
	p->file_prev = NULL;
	p->file_next = file->pages;
	if (file->pages)
		file->pages->file_prev = p;
	file->pages = p;
	slot = page_slot(k, file, index);
	p->hash_next = NULL;
	*slot = p;
	make_newest(k, p);
	k->count++;
	return p;
}

// The parts of a write that have to be kept, merged while they are found.
struct changes {
	size_t start;
	size_t end;
	size_t min_gap;
	known_bytes_emit emit;
	void *ctx;
};

static int add_change(struct changes *c, size_t start, size_t end)
{
	if (start >= end)
		return 0;
	if (c->end > c->start && start - c->end < c->min_gap) {
		c->end = end;
		return 0;
	}
	if (c->end > c->start && c->emit(c->ctx, c->start, c->end - c->start))
		return -1;
	c->start = start;
	c->end = end;
	return 0;
}

// Compare one stretch of known bytes. `base` is where it lies in the write.
static int compare(struct changes *c, size_t base, const unsigned char *old,
		   const unsigned char *new, size_t len)
{
	size_t i = 0;

	if (memcmp(old, new, len) == 0)
		return 0;
	while (i < len) {
		size_t n = len - i < 8 ? len - i : 8;

		if (memcmp(old + i, new + i, n) != 0 &&
		    add_change(c, base + i, base + i + n) < 0)
			return -1;
		i += n;
	}
	return 0;
}

int known_bytes_write(struct known_bytes *k,
		      const struct statediff_vfs_inode_key *key,
		      unsigned long long offset, const void *data, size_t len,
		      size_t min_gap, known_bytes_emit emit, void *ctx)
{
	struct changes c = { .min_gap = min_gap, .emit = emit, .ctx = ctx };
	const unsigned char *bytes = data;
	size_t done = 0;

	while (done < len) {
		unsigned long long pos = offset + done;
		unsigned int from = (unsigned int)(pos % KNOWN_PAGE);
		unsigned int n = KNOWN_PAGE - from;
		unsigned int to, lo, hi;
		struct known_page *p;

		if (n > len - done)
			n = (unsigned int)(len - done);
		to = from + n;
		p = get_page(k, key, pos / KNOWN_PAGE);
		if (!p)
			return -1;

		// The part of this write that overlaps the known bytes.
		lo = from > p->valid_from ? from : p->valid_from;
		hi = to < p->valid_to ? to : p->valid_to;
		if (lo >= hi) {
			if (add_change(&c, done, done + n) < 0)
				return -1;
		} else if (add_change(&c, done, done + (lo - from)) < 0 ||
			   compare(&c, done + (lo - from), p->data + lo,
				   bytes + done + (lo - from), hi - lo) < 0 ||
			   add_change(&c, done + (hi - from), done + n) < 0) {
			return -1;
		}

		memcpy(p->data + from, bytes + done, n);
		if (from > p->valid_to || to < p->valid_from) {
			// Not adjacent. One interval is enough to keep.
			p->valid_from = from;
			p->valid_to = to;
		} else {
			if (from < p->valid_from)
				p->valid_from = from;
			if (to > p->valid_to)
				p->valid_to = to;
		}
		done += n;
	}
	return c.end > c.start ? emit(ctx, c.start, c.end - c.start) : 0;
}
