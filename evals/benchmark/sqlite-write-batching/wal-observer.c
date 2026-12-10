#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

/* Replay has one SQLite writer. The controller reads the counters after it joins. */
static bool count_syncs;
static bool fail_write;
static bool fail_sync;
static uint64_t sync_count;
static uint64_t fault_count;
static const char marker[] = "sqlite-replay-fail-this-distinct-workflow-only";

void replay_configure(int count, int write_fault, int sync_fault) {
    count_syncs = count;
    fail_write = write_fault;
    fail_sync = sync_fault;
    sync_count = 0;
    fault_count = 0;
}

uint64_t replay_wal_syncs(void) { return sync_count; }
uint64_t replay_faults(void) { return fault_count; }

static bool is_wal(int fd) {
    char descriptor[64];
    char path[4096];
    snprintf(descriptor, sizeof descriptor, "/proc/self/fd/%d", fd);
    ssize_t size = readlink(descriptor, path, sizeof path);
    return size >= 4 && memcmp(path + size - 4, "-wal", 4) == 0;
}

static bool reject_write(int fd, const void *buf, size_t size) {
    if (!fail_write || !memmem(buf, size, marker, sizeof marker - 1) || !is_wal(fd))
        return false;
    fail_write = false;
    fault_count++;
    errno = EIO;
    return true;
}

ssize_t write(int fd, const void *buf, size_t size) {
    ssize_t (*actual)(int, const void *, size_t) = dlsym(RTLD_NEXT, "write");
    return reject_write(fd, buf, size) ? -1 : actual(fd, buf, size);
}

ssize_t pwrite(int fd, const void *buf, size_t size, off_t offset) {
    ssize_t (*actual)(int, const void *, size_t, off_t) = dlsym(RTLD_NEXT, "pwrite");
    return reject_write(fd, buf, size) ? -1 : actual(fd, buf, size, offset);
}

ssize_t pwrite64(int fd, const void *buf, size_t size, off64_t offset) {
    ssize_t (*actual)(int, const void *, size_t, off64_t) = dlsym(RTLD_NEXT, "pwrite64");
    return reject_write(fd, buf, size) ? -1 : actual(fd, buf, size, offset);
}

static bool reject_sync(int fd) {
    if ((!count_syncs && !fail_sync) || !is_wal(fd))
        return false;
    sync_count++;
    if (!fail_sync)
        return false;
    fail_sync = false;
    fault_count++;
    errno = EIO;
    return true;
}

int fdatasync(int fd) {
    int (*actual)(int) = dlsym(RTLD_NEXT, "fdatasync");
    return reject_sync(fd) ? -1 : actual(fd);
}

int fsync(int fd) {
    int (*actual)(int) = dlsym(RTLD_NEXT, "fsync");
    return reject_sync(fd) ? -1 : actual(fd);
}
