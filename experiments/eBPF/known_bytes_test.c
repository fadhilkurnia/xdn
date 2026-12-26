// SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause)
/*
 * Unit test for known_bytes.c. A primary applies random changes in full, and a
 * backup only gets the parts that known_bytes_write() emits. Both must stay equal.
 */
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "known_bytes.h"

#define FILES 6
#define MAX_OFFSET 40000
#define MAX_WRITE 12000
#define PAGE 4096

struct content {
	unsigned char data[MAX_OFFSET + MAX_WRITE];
	size_t size;
};

struct emit_ctx {
	struct content *backup;
	size_t offset;
	const unsigned char *data;
};

static struct content primary[FILES], backup[FILES];
static unsigned long long written, emitted;

static void resize(struct content *c, size_t size)
{
	if (size > c->size)
		memset(c->data + c->size, 0, size - c->size);
	c->size = size;
}

static void change(struct content *c, size_t offset, const void *data,
		   size_t len)
{
	if (offset + len > c->size)
		resize(c, offset + len);
	memcpy(c->data + offset, data, len);
}

static int emit(void *ctx, size_t start, size_t len)
{
	struct emit_ctx *e = ctx;

	change(e->backup, e->offset + start, e->data + start, len);
	emitted += len;
	return 0;
}

// Write what the file already has, except for a few bytes.
static void random_write(struct known_bytes *k,
			 const struct statediff_vfs_inode_key *key, int file)
{
	static unsigned char data[MAX_WRITE];
	size_t offset = (size_t)(rand() % MAX_OFFSET);
	size_t len = 1 + (size_t)(rand() % (rand() % 2 ? MAX_WRITE : 200));
	struct emit_ctx ctx = { &backup[file], 0, data };
	int changes = rand() % 6;
	size_t i;

	if (rand() % 2)
		offset -= offset % PAGE;
	for (i = 0; i < len; i++)
		data[i] = offset + i < primary[file].size ?
			primary[file].data[offset + i] : 0;
	while (changes--)
		data[(size_t)rand() % len] = (unsigned char)rand();

	change(&primary[file], offset, data, len);
	written += len;
	ctx.offset = offset;
	if (known_bytes_write(k, key, offset, data, len,
			      (size_t)(rand() % 100 + 1), emit, &ctx) < 0) {
		fprintf(stderr, "known_bytes_write failed\n");
		exit(1);
	}
}

static void random_step(struct known_bytes *k)
{
	int file = rand() % FILES;
	struct statediff_vfs_inode_key key = { .dev = 1, .ino = file + 1 };
	size_t offset = (size_t)(rand() % MAX_OFFSET);
	size_t end;

	switch (rand() % 80) {
	default:
		random_write(k, &key, file);
		break;
	case 0 ... 3: // truncate
		resize(&primary[file], offset);
		resize(&backup[file], offset);
		known_bytes_forget(k, &key, offset, ULLONG_MAX);
		break;
	case 4 ... 7: // punch a hole
		end = offset + (size_t)(rand() % 9000);
		known_bytes_forget(k, &key, offset, end);
		if (end > primary[file].size)
			end = primary[file].size;
		if (offset < end) {
			memset(primary[file].data + offset, 0, end - offset);
			memset(backup[file].data + offset, 0, end - offset);
		}
		break;
	case 8: // delete
		primary[file].size = backup[file].size = 0;
		known_bytes_forget(k, &key, 0, ULLONG_MAX);
		break;
	case 9:
		if (rand() % 10 == 0)
			known_bytes_clear(k);
		break;
	}
	if (primary[file].size != backup[file].size ||
	    memcmp(primary[file].data, backup[file].data, primary[file].size)) {
		fprintf(stderr, "file %d differs\n", file);
		exit(1);
	}
}

int main(void)
{
	unsigned int seed;
	int i;

	for (seed = 0; seed < 100; seed++) {
		// From one page, so that pages are reused all the time.
		struct known_bytes *k =
			known_bytes_new((1 + seed % 40) * (size_t)PAGE);

		srand(seed);
		memset(primary, 0, sizeof(primary));
		memset(backup, 0, sizeof(backup));
		for (i = 0; i < 3000; i++)
			random_step(k);
		known_bytes_free(k);
	}
	if (emitted >= written) {
		fprintf(stderr, "nothing was saved\n");
		return 1;
	}
	printf("PASS: %llu of %llu bytes emitted\n", emitted, written);
	return 0;
}
