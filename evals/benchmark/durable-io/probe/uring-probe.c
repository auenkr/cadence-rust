// Hosted feasibility check for two independent data-sync writes.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/io_uring.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifdef CHECK_DURABLE_WRITES
#include <liburing.h>
#endif

enum { unavailable = 77 };

static int report_error(const char *operation, int error)
{
    fprintf(stderr, "%s: errno=%d (%s)\n", operation, error, strerror(error));
    switch (error) {
    case EPERM:
    case EACCES:
    case ENOSYS:
    case EOPNOTSUPP:
        return unavailable;
    default:
        return 1;
    }
}

#ifndef CHECK_DURABLE_WRITES
int main(void)
{
    struct io_uring_params params = {0};
    int fd = syscall(SYS_io_uring_setup, 8, &params);
    if (fd < 0)
        return report_error("io_uring_setup(entries=8, flags=0)", errno);
    printf("io_uring_setup(entries=8, flags=0): ok, features=%#x\n",
           params.features);
    return close(fd) != 0;
}
#else
int main(void)
{
    const char *paths[] = {"shard-a.log", "shard-b.log"};
    char expected[2][4096];
    int files[2];
    struct io_uring ring;
    int rc = io_uring_queue_init(8, &ring, 0);
    if (rc < 0)
        return report_error("io_uring_queue_init", -rc);

    for (unsigned i = 0; i < 2; i++) {
        files[i] = open(paths[i], O_WRONLY | O_CREAT | O_EXCL | O_DSYNC, 0600);
        if (files[i] < 0)
            return report_error("open(O_DSYNC)", errno);
        int flags = fcntl(files[i], F_GETFL);
        if (flags < 0)
            return report_error("fcntl(F_GETFL)", errno);
        if ((flags & O_DSYNC) != O_DSYNC)
            return report_error("O_DSYNC missing", EIO);
        printf("%s F_GETFL=%#x (O_DSYNC=%#x)\n", paths[i], flags, O_DSYNC);
        memset(expected[i], 'A' + i, sizeof(expected[i]));
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
        if (!sqe)
            return report_error("io_uring_get_sqe", ENOSPC);
        io_uring_prep_write(sqe, files[i], expected[i], sizeof(expected[i]), 0);
        io_uring_sqe_set_data64(sqe, i);
    }

    rc = io_uring_submit(&ring);
    if (rc < 0)
        return report_error("io_uring_submit", -rc);
    if (rc != 2)
        return report_error("expected two submitted IORING_OP_WRITE SQEs", EIO);

    unsigned seen = 0;
    for (unsigned i = 0; i < 2; i++) {
        struct io_uring_cqe *cqe;
        rc = io_uring_wait_cqe(&ring, &cqe);
        if (rc < 0)
            return report_error("io_uring_wait_cqe", -rc);
        uint64_t id = cqe->user_data;
        rc = cqe->res;
        io_uring_cqe_seen(&ring, cqe);
        printf("IORING_OP_WRITE CQE id=%llu result=%d\n",
               (unsigned long long)id, rc);
        if (id >= 2 || (seen & (1U << id)))
            return report_error("unexpected completion ID", EIO);
        if (rc < 0)
            return report_error("IORING_OP_WRITE CQE", -rc);
        if (rc != sizeof(expected[0]))
            return report_error("short IORING_OP_WRITE CQE", EIO);
        seen |= 1U << id;
    }

    io_uring_queue_exit(&ring);
    for (unsigned i = 0; i < 2; i++) {
        char actual[sizeof(expected[i])];
        if (close(files[i]) != 0)
            return report_error("close writer", errno);
        int fd = open(paths[i], O_RDONLY);
        if (fd < 0)
            return report_error("reopen", errno);
        ssize_t length = read(fd, actual, sizeof(actual));
        if (length != sizeof(actual) || memcmp(actual, expected[i], sizeof(actual)) ||
            read(fd, actual, 1) != 0)
            return report_error("reopened file differs from submitted bytes", EIO);
        if (close(fd) != 0)
            return report_error("close reader", errno);
    }
    puts("Two distinct 4096-byte O_DSYNC writes completed and matched after reopen.");
    return 0;
}
#endif
