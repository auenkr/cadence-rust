#ifndef DURABLE_IO_RING_H
#define DURABLE_IO_RING_H

#include <stdint.h>

enum { ring_depth = 64 };

struct request {
    void *data;
    uint64_t id;
    int64_t offset;
    int fd;
    unsigned length;
};

struct result {
    uint64_t id;
    int res;
};

struct io_uring;

struct io_uring *new_ring(int *status, int trace);
void delete_ring(struct io_uring *ring);
int ring_step(struct io_uring *ring, const struct request *requests,
              unsigned count, struct result *results, unsigned *enter_attempts, int trace);

#endif
