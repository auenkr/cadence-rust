// Test-only barrier for the first worker. Stop before creating either archive
// file so SIGKILL interrupts a real activity at a reproducible I/O boundary.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static void hold_archive_write(const char *path, int flags) {
    if (!(flags & O_CREAT)) {
        return;
    }
    const char *prefix = getenv("CADENCE_TEST_ARCHIVE_ROOT");
    if (prefix == NULL || strncmp(path, prefix, strlen(prefix)) != 0) {
        return;
    }
    const char *relative = path + strlen(prefix);
    const char *marker = NULL;
    if (strncmp(relative, "/history/", sizeof("/history/") - 1) == 0) {
        marker = getenv("CADENCE_TEST_HISTORY_BLOCKED");
    } else if (strncmp(relative, "/visibility/", sizeof("/visibility/") - 1) == 0) {
        marker = getenv("CADENCE_TEST_VISIBILITY_BLOCKED");
    }
    if (marker != NULL) {
        mkdir(marker, 0700);
        for (;;) {
            pause();
        }
    }
}

#define WRAP_OPEN(symbol)                                                   \
    int symbol(const char *path, int flags, ...) {                           \
        int (*real_open)(const char *, int, ...) = dlsym(RTLD_NEXT, #symbol); \
        mode_t mode = 0;                                                    \
        if ((flags & O_CREAT) || (flags & O_TMPFILE) == O_TMPFILE) {         \
            va_list args;                                                   \
            va_start(args, flags);                                          \
            mode = va_arg(args, mode_t);                                    \
            va_end(args);                                                    \
        }                                                                   \
        hold_archive_write(path, flags);                                    \
        return real_open(path, flags, mode);                                 \
    }

WRAP_OPEN(open)
WRAP_OPEN(open64)
