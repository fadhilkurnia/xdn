/* SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause) */
#ifndef KNOWN_BYTES_H
#define KNOWN_BYTES_H

#include <stddef.h>
#include "statediff_vfs.h"

/*
 * A bounded cache of file content that earlier records already carry. Services
 * tend to write whole pages of which few bytes differ, and a WRITE only has to
 * hold the bytes that do. The kernel hooks do not see what a write replaces, so
 * the first write to a page is always kept in full.
 *
 * The cache has to be told about every record, in order. A byte that is not in
 * it counts as changed, so forgetting is always safe.
 */
struct known_bytes;

// Called for each part of a write that has to be kept. Returns 0 on success.
typedef int (*known_bytes_emit)(void *ctx, size_t start, size_t len);

struct known_bytes *known_bytes_new(size_t max_bytes);
void known_bytes_free(struct known_bytes *k);
void known_bytes_clear(struct known_bytes *k);

// Forget [offset, end) of a file, or the whole file if that is [0, ULLONG_MAX).
void known_bytes_forget(struct known_bytes *k,
			const struct statediff_vfs_inode_key *key,
			unsigned long long offset, unsigned long long end);

/*
 * Learn a write and emit the parts that differ from the known content. Parts
 * closer than `min_gap` bytes are emitted as one, because each costs a record.
 */
int known_bytes_write(struct known_bytes *k,
		      const struct statediff_vfs_inode_key *key,
		      unsigned long long offset, const void *data, size_t len,
		      size_t min_gap, known_bytes_emit emit, void *ctx);

#endif
