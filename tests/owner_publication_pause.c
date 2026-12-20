#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Stop at real publication boundaries, never by guessing how long startup takes. */
static void boundary(char event) {
    const char *events = getenv("AGCOORD_TEST_OWNER_EVENTS");
    const char *release = getenv("AGCOORD_TEST_OWNER_RELEASE");
    if (!events || !release) return;
    if (write(atoi(events), &event, 1) != 1) _exit(98);
    char response;
    if (read(atoi(release), &response, 1) != 1) _exit(99);
}

static int owner_lock(int fd) {
    char path[80], target[4096];
    snprintf(path, sizeof(path), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(path, target, sizeof(target)-1);
    if (n < 0) return 0;
    target[n] = 0;
    const char *name = strrchr(target, '/');
    return name && strcmp(name, "/broker.lock") == 0;
}

int ftruncate64(int fd, off64_t length) {
    int (*real)(int, off64_t) = dlsym(RTLD_NEXT, "ftruncate64");
    int result = real(fd, length);
    if (result == 0 && length == 0 && owner_lock(fd)) boundary('P');
    return result;
}

int ftruncate(int fd, off_t length) {
    int (*real)(int, off_t) = dlsym(RTLD_NEXT, "ftruncate");
    int result = real(fd, length);
    if (result == 0 && length == 0 && owner_lock(fd)) boundary('P');
    return result;
}

int fsync(int fd) {
    int (*real)(int) = dlsym(RTLD_NEXT, "fsync");
    int result = real(fd);
    if (result == 0 && owner_lock(fd)) boundary('S');
    return result;
}

int rename(const char *from, const char *to) {
    int (*real)(const char *, const char *) = dlsym(RTLD_NEXT, "rename");
    const char *name = strrchr(to, '/');
    int record = name && strcmp(name, "/broker.owner") == 0;
    if (record) boundary('P');
    int result = real(from, to);
    if (result == 0 && record) boundary('S');
    return result;
}
