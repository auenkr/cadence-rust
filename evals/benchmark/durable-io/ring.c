#define _GNU_SOURCE
#include "ring.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <liburing.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>

struct io_uring *new_ring(int *status, int trace)
{
    cpu_set_t affinity;
    if (sched_getaffinity(0, sizeof(affinity), &affinity) < 0) {
        *status = -errno;
        return NULL;
    }
    if (CPU_COUNT(&affinity) != 2) {
        *status = -EINVAL;
        return NULL;
    }
    struct io_uring *ring = malloc(sizeof(*ring));
    if (!ring) {
        *status = -ENOMEM;
        return NULL;
    }
    *status = io_uring_queue_init(ring_depth, ring, 0);
    if (*status < 0) {
        free(ring);
        return NULL;
    }
    *status = io_uring_register_iowq_aff(ring, sizeof(affinity), &affinity);
    if (*status < 0) {
        delete_ring(ring);
        return NULL;
    }
    if (trace) {
        fprintf(stderr, "io_uring init requested_flags=0 registered io-wq affinity=");
        for (unsigned cpu = 0; cpu < CPU_SETSIZE; cpu++) {
            if (CPU_ISSET(cpu, &affinity))
                fprintf(stderr, "%u,", cpu);
        }
        fputc('\n', stderr);
    }
    return ring;
}

void delete_ring(struct io_uring *ring)
{
    io_uring_queue_exit(ring);
    free(ring);
}

int ring_step(struct io_uring *ring, const struct request *requests,
              unsigned count, struct result *results, unsigned *enter_attempts, int trace)
{
    for (unsigned i = 0; i < count; i++) {
        const struct request *req = &requests[i];
        struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
        if (!sqe)
            return -ENOSPC;
        io_uring_prep_write(sqe, req->fd, req->data, req->length, req->offset);
        io_uring_sqe_set_data64(sqe, req->id);
        if (trace) {
            fprintf(stderr, "SQE id=%" PRIu64 " opcode=WRITE fd=%d flags=%#x "
                    "rw_flags=%#x offset=%" PRId64 " bytes=%u\n",
                    req->id, req->fd, sqe->flags, sqe->rw_flags,
                    req->offset, req->length);
        }
    }

    // A signal can interrupt GETEVENTS after the kernel has accepted SQEs.
    // In that case the return value can count submissions with no CQE yet.
    // Wait again with min_complete=1; do not resubmit accepted requests.
    *enter_attempts = 0;
    do {
        int rc = io_uring_submit_and_wait(ring, 1);
        ++*enter_attempts;
        if (rc < 0 && rc != -EINTR)
            return rc;
    } while (io_uring_sq_ready(ring) || !io_uring_cq_ready(ring));

    struct io_uring_cqe *cqe;
    unsigned head;
    unsigned reaped = 0;
    io_uring_for_each_cqe(ring, head, cqe) {
        if (reaped == ring_depth)
            return -EOVERFLOW;
        results[reaped++] = (struct result){cqe->user_data, cqe->res};
        if (trace)
            fprintf(stderr, "CQE id=%" PRIu64 " result=%d\n",
                    (uint64_t)cqe->user_data, cqe->res);
    }
    io_uring_cq_advance(ring, reaped);
    return reaped;
}
