// SPDX-License-Identifier: (LGPL-2.1 OR BSD-2-Clause)
/*
 * Two threads race on the same file or name, once per trial. Each trial has its
 * own file or file region that nothing touches afterwards, so the final state
 * still shows which thread won every single trial. fuzz_ordering.py captures the
 * run, replays it, and compares trial by trial.
 *
 * The last line of output is "bytes=<n> creates=<n>": the payload bytes written
 * and the files created by open(O_CREAT), so that the harness can also detect
 * an event that was sent twice.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/falloc.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

// Mirrored in fuzz_ordering.py.
#define STRIDE 6144
#define APPEND_SIZE 64
#define DIRECT_STRIDE 16384
#define MAX_PAYLOAD 6000
#define BLOCK 4096

enum scenario { WRITE, APPEND, TRUNCATE, CREATE, FALLOCATE, RESIZE, RENAME, DIRECT };
static const char *const names[] = { "write",	  "append", "truncate",
				     "create",	  "fallocate", "resize",
				     "rename",	  "direct" };

static enum scenario scenario;
static int dsync;
static unsigned int trials;
static unsigned int jitter_ns = 1500;
static int fds[2] = { -1, -1 };
static char path[2][4096];
static atomic_uint go;
static atomic_uint finished;
static atomic_ullong bytes_written;
static atomic_ullong files_created;

static void die(const char *what, unsigned int trial)
{
	fprintf(stderr, "%s failed in trial %u: %s\n", what, trial,
		strerror(errno));
	exit(1);
}

static void check_written(ssize_t n, size_t want, unsigned int trial)
{
	if (n != (ssize_t)want) {
		if (n >= 0)
			errno = EIO;
		die("write", trial);
	}
	atomic_fetch_add(&bytes_written, want);
}

static void fill(char *buf, size_t size, char tag, unsigned int trial)
{
	char head[32];
	int n = snprintf(head, sizeof(head), "%c%08u|", tag, trial);

	memset(buf, tag, size);
	memcpy(buf, head, (size_t)n < size ? (size_t)n : size);
}

// A plain write on even trials, and the same bytes in three segments on odd ones.
static void write_either(int fd, char *buf, size_t size, off_t offset,
			 unsigned int trial, int vectored)
{
	struct iovec iov[3] = {
		{ buf, size / 3 },
		{ buf + size / 3, size / 3 },
		{ buf + 2 * (size / 3), size - 2 * (size / 3) },
	};
	ssize_t n;

	if (vectored)
		n = pwritev(fd, iov, 3, offset);
	else
		n = pwrite(fd, buf, size, offset);
	check_written(n, size, trial);
}

static void delay_ns(unsigned int ns)
{
	struct timespec start, now;

	clock_gettime(CLOCK_MONOTONIC, &start);
	do {
		clock_gettime(CLOCK_MONOTONIC, &now);
	} while ((now.tv_sec - start.tv_sec) * 1000000000L +
			 (now.tv_nsec - start.tv_nsec) <
		 (long)ns);
}

static void race(int id, unsigned int trial, char *buf)
{
	static const size_t write_sizes[] = { 64, 1500, MAX_PAYLOAD };
	static const off_t truncate_sizes[] = { 0, 100, 5000 };
	static const int modes[] = {
		FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
		FALLOC_FL_ZERO_RANGE,
		FALLOC_FL_ZERO_RANGE | FALLOC_FL_KEEP_SIZE,
		0,
	};
	char tag = id ? 'B' : 'A';
	size_t size;
	int fd;

	switch (scenario) {
	case WRITE:
		size = write_sizes[trial % 3];
		fill(buf, size, tag, trial);
		write_either(fds[id], buf, size, (off_t)trial * STRIDE, trial,
			     id && trial % 2);
		break;
	case APPEND:
		fill(buf, APPEND_SIZE, tag, trial);
		check_written(write(fds[id], buf, APPEND_SIZE), APPEND_SIZE, trial);
		break;
	case TRUNCATE:
		if (id) {
			if (ftruncate(fds[1], truncate_sizes[trial % 3]) < 0)
				die("ftruncate", trial);
			break;
		}
		fill(buf, 3000, tag, trial);
		write_either(fds[0], buf, 3000, 0, trial, trial % 2);
		break;
	case CREATE:
		if (id) {
			if (unlink(path[0]) < 0 && errno != ENOENT)
				die("unlink", trial);
			break;
		}
		fd = open(path[0], O_CREAT | O_WRONLY | O_CLOEXEC |
				  (trial % 4 < 2 ? O_TRUNC : 0), 0640);
		if (fd < 0)
			die("open", trial);
		fill(buf, 200, tag, trial);
		check_written(write(fd, buf, 200), 200, trial);
		close(fd);
		break;
	case FALLOCATE:
		if (id) {
			if (fallocate(fds[1], modes[trial % 4], 0, 2 * BLOCK) < 0)
				die("fallocate", trial);
			break;
		}
		fill(buf, 3000, tag, trial);
		write_either(fds[0], buf, 3000, 0, trial, trial % 2);
		break;
	case RESIZE:
		if (id) {
			if (fallocate(fds[1], modes[trial % 2 ? 1 : 3], 0,
				      2 * BLOCK) < 0)
				die("fallocate", trial);
		} else if (ftruncate(fds[0], 100) < 0) {
			die("ftruncate", trial);
		}
		break;
	case RENAME:
		if (id) {
			if (rename(path[0], path[1]) < 0)
				die("rename", trial);
			break;
		}
		// Small, so that it can finish between the unlock and the event.
		fill(buf, 64, tag, trial);
		write_either(fds[0], buf, 64, 0, trial, 0);
		break;
	case DIRECT:
		break;
	}
}

static void *worker(void *arg)
{
	int id = arg != NULL;
	unsigned int seed = 12345 + (unsigned int)id;
	unsigned int trial;
	char *buf = malloc(MAX_PAYLOAD);

	if (!buf)
		die("malloc", 0);
	for (trial = 0; trial < trials; trial++) {
		unsigned int spins = 0;

		// Touch the buffer first so the race is not decided by page faults.
		memset(buf, 0, MAX_PAYLOAD);
		while (atomic_load_explicit(&go, memory_order_acquire) <= trial) {
			if (++spins % 100000 == 0)
				sched_yield();
		}
		// Sweep the start offset so that both threads win some trials.
		delay_ns((unsigned int)rand_r(&seed) % jitter_ns);
		race(id, trial, buf);
		atomic_fetch_add_explicit(&finished, 1, memory_order_release);
	}
	free(buf);
	return NULL;
}

static int open_or_die(const char *file, int flags, unsigned int trial)
{
	int fd = open(file, flags | O_CLOEXEC, 0644);

	if (fd < 0)
		die("open", trial);
	return fd;
}

// Create this trial's file and leave each thread its own descriptor.
static void prepare(const char *dir, unsigned int trial)
{
	char old[BLOCK];
	int fd;

	if (scenario == WRITE || scenario == APPEND)
		return;
	snprintf(path[0], sizeof(path[0]), "%s/t%05u", dir, trial);
	snprintf(path[1], sizeof(path[1]), "%s/t%05u.new", dir, trial);
	// Half of the create trials start without the file.
	if (scenario == CREATE && trial % 2)
		return;
	memset(old, 'o', sizeof(old));
	fd = open_or_die(path[0], O_CREAT | O_EXCL | O_WRONLY, trial);
	check_written(write(fd, old, sizeof(old)), sizeof(old), trial);
	close(fd);
	atomic_fetch_add(&files_created, 1);
	if (scenario == CREATE)
		return;
	fds[0] = open_or_die(path[0], O_WRONLY | (dsync ? O_DSYNC : 0), trial);
	fds[1] = open_or_die(path[0], O_WRONLY, trial);
}

static void finish(void)
{
	if (scenario == WRITE || scenario == APPEND || scenario == CREATE)
		return;
	close(fds[0]);
	close(fds[1]);
}

/*
 * O_DIRECT, single-threaded. This checks that bytes which bypass the page cache
 * are still captured, once. On a filesystem without extents, ext4 writes the
 * allocated first block directly and then falls back to the page cache for the
 * hole after it, so one syscall uses both paths.
 */
static void run_direct(const char *dir)
{
	unsigned int trial;
	char *buf;
	int fd, direct;

	if (posix_memalign((void **)&buf, BLOCK, 3 * BLOCK))
		die("posix_memalign", 0);
	snprintf(path[0], sizeof(path[0]), "%s/direct.dat", dir);
	fd = open_or_die(path[0], O_CREAT | O_EXCL | O_WRONLY, 0);
	atomic_fetch_add(&files_created, 1);
	if (ftruncate(fd, (off_t)trials * DIRECT_STRIDE) < 0)
		die("ftruncate", 0);
	for (trial = 0; trial < trials; trial++) {
		memset(buf, 'o', BLOCK);
		check_written(pwrite(fd, buf, BLOCK, (off_t)trial * DIRECT_STRIDE),
			      BLOCK, trial);
	}
	if (fsync(fd) < 0)
		die("fsync", 0);
	direct = open_or_die(path[0], O_WRONLY | O_DIRECT, 0);
	for (trial = 0; trial < trials; trial++) {
		off_t offset = (off_t)trial * DIRECT_STRIDE;
		size_t size = trial % 3 == 2 ? 3 * BLOCK : 2 * BLOCK;

		fill(buf, size, 'D', trial);
		if (trial % 3 == 2) {
			struct iovec iov[2] = { { buf, BLOCK },
						{ buf + BLOCK, 2 * BLOCK } };

			check_written(pwritev(direct, iov, 2, offset), size, trial);
		} else {
			check_written(pwrite(direct, buf, size, offset), size,
				      trial);
		}
	}
	close(direct);
	close(fd);
	free(buf);
}

static void run_races(const char *dir)
{
	pthread_t threads[2];
	unsigned int trial;
	int i;

	if (scenario == WRITE || scenario == APPEND) {
		int flags = O_WRONLY | (scenario == APPEND ? O_APPEND : 0);

		snprintf(path[0], sizeof(path[0]), "%s/shared.dat", dir);
		fds[0] = open_or_die(path[0], O_CREAT | O_EXCL | flags |
				     (dsync ? O_DSYNC : 0), 0);
		atomic_fetch_add(&files_created, 1);
		fds[1] = open_or_die(path[0], flags, 0);
	}
	for (i = 0; i < 2; i++) {
		errno = pthread_create(&threads[i], NULL, worker,
				       i ? (void *)1 : NULL);
		if (errno)
			die("pthread_create", 0);
	}
	for (trial = 0; trial < trials; trial++) {
		unsigned int spins = 0;

		prepare(dir, trial);
		atomic_store_explicit(&finished, 0, memory_order_relaxed);
		atomic_store_explicit(&go, trial + 1, memory_order_release);
		while (atomic_load_explicit(&finished, memory_order_acquire) < 2) {
			if (++spins % 100000 == 0)
				sched_yield();
		}
		finish();
		// Let the capturer drain, so its ring buffer cannot overflow.
		if (trial % 100 == 99)
			usleep(1000);
	}
	for (i = 0; i < 2; i++)
		pthread_join(threads[i], NULL);
}

int main(int argc, char **argv)
{
	size_t i;

	if (argc != 4 && !(argc == 5 && strcmp(argv[4], "--dsync") == 0)) {
		fprintf(stderr, "Usage: %s SCENARIO DIR TRIALS [--dsync]\n",
			argv[0]);
		return 2;
	}
	for (i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
		if (strcmp(argv[1], names[i]) == 0)
			break;
	}
	trials = (unsigned int)strtoul(argv[3], NULL, 10);
	if (i == sizeof(names) / sizeof(names[0]) || !trials) {
		fprintf(stderr, "Unknown scenario or zero trials\n");
		return 2;
	}
	scenario = (enum scenario)i;
	dsync = argc == 5;
	if (dsync) {
		// Let B start anywhere inside A's sync, which takes far longer.
		jitter_ns = 40000;
	}

	if (scenario == DIRECT)
		run_direct(argv[2]);
	else
		run_races(argv[2]);
	printf("bytes=%llu creates=%llu\n", atomic_load(&bytes_written),
	       atomic_load(&files_created));
	return 0;
}
