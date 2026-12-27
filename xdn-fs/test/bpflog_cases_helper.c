// Writes that Python cannot issue, for test_bpflog_cases.py.
//
//   uring FILE [direct]   one 4 KiB io_uring write of 'U' at offset 4096
//   aio-unlinked KEEP     libaio writes to a deleted file, then to KEEP, with
//                         the same iocb
//   aio-reuse FILE [direct]
//                         200 libaio writes with one iocb and one buffer, both
//                         overwritten by another thread as soon as a write is
//                         reported as completed
#define _GNU_SOURCE
#include <fcntl.h>
#include <linux/aio_abi.h>
#include <linux/io_uring.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

#define LEN 4096

static void die(const char *what)
{
	perror(what);
	exit(1);
}

static void uring_write(const char *path, int flags)
{
	struct io_uring_params p = {};
	unsigned int *sq_tail, *sq_mask, *sq_array, *cq_head, *cq_mask;
	struct io_uring_sqe *sqes;
	struct io_uring_cqe *cqes;
	char *sq, *cq, *buf;
	int ring, fd, res;

	if (posix_memalign((void **)&buf, LEN, LEN))
		die("posix_memalign");
	memset(buf, 'U', LEN);
	fd = open(path, O_WRONLY | flags);
	if (fd < 0)
		die("open");
	ring = syscall(SYS_io_uring_setup, 4, &p);
	if (ring < 0)
		exit(77);  // io_uring is disabled here
	sq = mmap(NULL, p.sq_off.array + p.sq_entries * 4,
		  PROT_READ | PROT_WRITE, MAP_SHARED, ring, IORING_OFF_SQ_RING);
	cq = mmap(NULL, p.cq_off.cqes + p.cq_entries * sizeof(*cqes),
		  PROT_READ | PROT_WRITE, MAP_SHARED, ring, IORING_OFF_CQ_RING);
	sqes = mmap(NULL, p.sq_entries * sizeof(*sqes), PROT_READ | PROT_WRITE,
		    MAP_SHARED, ring, IORING_OFF_SQES);
	if (sq == MAP_FAILED || cq == MAP_FAILED || sqes == MAP_FAILED)
		die("mmap");
	sq_tail = (void *)(sq + p.sq_off.tail);
	sq_mask = (void *)(sq + p.sq_off.ring_mask);
	sq_array = (void *)(sq + p.sq_off.array);
	cq_head = (void *)(cq + p.cq_off.head);
	cq_mask = (void *)(cq + p.cq_off.ring_mask);
	cqes = (void *)(cq + p.cq_off.cqes);

	memset(&sqes[0], 0, sizeof(sqes[0]));
	sqes[0].opcode = IORING_OP_WRITE;
	sqes[0].fd = fd;
	sqes[0].addr = (unsigned long)buf;
	sqes[0].len = LEN;
	sqes[0].off = LEN;
	sq_array[*sq_tail & *sq_mask] = 0;
	__atomic_store_n(sq_tail, *sq_tail + 1, __ATOMIC_RELEASE);
	if (syscall(SYS_io_uring_enter, ring, 1, 1, IORING_ENTER_GETEVENTS,
		    NULL, 0) < 0)
		die("io_uring_enter");
	res = cqes[*cq_head & *cq_mask].res;
	if (res != LEN) {
		fprintf(stderr, "io_uring write returned %d\n", res);
		exit(1);
	}
	close(fd);
}

static void aio_write(aio_context_t ctx, struct iocb *cb, int fd, char *buf)
{
	struct io_event event;

	memset(cb, 0, sizeof(*cb));
	cb->aio_lio_opcode = IOCB_CMD_PWRITE;
	cb->aio_fildes = fd;
	cb->aio_buf = (unsigned long)buf;
	cb->aio_nbytes = LEN;
	if (syscall(SYS_io_submit, ctx, 1, &cb) != 1)
		die("io_submit");
	if (syscall(SYS_io_getevents, ctx, 1, 1, &event, NULL) != 1 ||
	    event.res != LEN)
		die("io_getevents");
}

static void aio_unlinked(const char *keep)
{
	aio_context_t ctx = 0;
	struct iocb cb;
	char gone[4096];
	char *buf;
	int fd;

	if (posix_memalign((void **)&buf, LEN, LEN))
		die("posix_memalign");
	if (syscall(SYS_io_setup, 8, &ctx) < 0)
		die("io_setup");
	snprintf(gone, sizeof(gone), "%s.gone", keep);
	fd = open(gone, O_CREAT | O_WRONLY | O_DIRECT, 0644);
	if (fd < 0 || unlink(gone) < 0)
		die(gone);
	memset(buf, 'G', LEN);
	aio_write(ctx, &cb, fd, buf);
	close(fd);

	fd = open(keep, O_CREAT | O_WRONLY | O_DIRECT, 0644);
	if (fd < 0)
		die(keep);
	memset(buf, 'K', LEN);
	aio_write(ctx, &cb, fd, buf);
	close(fd);
}

struct reuse {
	aio_context_t ctx;
	struct iocb cb;
	char *buf;
	int fd;
	int completed;
};

#define REUSE_WRITES 200

static void *reap(void *arg)
{
	struct reuse *r = arg;
	struct io_event event;
	int i;

	for (i = 1; i <= REUSE_WRITES; i++) {
		while (syscall(SYS_io_getevents, r->ctx, 0, 1, &event, NULL) != 1)
			;
		if (event.res != LEN)
			die("aio write");
		memset(r->buf, 'X', LEN);
		memset(&r->cb, 0, sizeof(r->cb));
		__atomic_store_n(&r->completed, i, __ATOMIC_RELEASE);
	}
	return NULL;
}

static void aio_reuse(const char *path, int flags)
{
	struct reuse r = {};
	struct iocb *cbs = &r.cb;
	pthread_t reaper;
	int i;

	if (posix_memalign((void **)&r.buf, LEN, LEN))
		die("posix_memalign");
	if (syscall(SYS_io_setup, 8, &r.ctx) < 0)
		die("io_setup");
	r.fd = open(path, O_CREAT | O_WRONLY | flags, 0644);
	if (r.fd < 0)
		die(path);
	if (pthread_create(&reaper, NULL, reap, &r))
		die("pthread_create");
	for (i = 0; i < REUSE_WRITES; i++) {
		memset(r.buf, 'a' + i % 16, LEN);
		r.cb.aio_lio_opcode = IOCB_CMD_PWRITE;
		r.cb.aio_fildes = r.fd;
		r.cb.aio_buf = (unsigned long)r.buf;
		r.cb.aio_nbytes = LEN;
		r.cb.aio_offset = (long long)i * LEN;
		if (syscall(SYS_io_submit, r.ctx, 1, &cbs) != 1)
			die("io_submit");
		while (__atomic_load_n(&r.completed, __ATOMIC_ACQUIRE) <= i)
			;
	}
	pthread_join(reaper, NULL);
	close(r.fd);
}

int main(int argc, char **argv)
{
	if (argc >= 3 && !strcmp(argv[1], "uring"))
		uring_write(argv[2], argc > 3 ? O_DIRECT : 0);
	else if (argc == 3 && !strcmp(argv[1], "aio-unlinked"))
		aio_unlinked(argv[2]);
	else if (argc >= 3 && !strcmp(argv[1], "aio-reuse"))
		aio_reuse(argv[2], argc > 3 ? O_DIRECT : 0);
	else
		return 2;
	return 0;
}
