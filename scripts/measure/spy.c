/* Notes every sync of a process: how long, the size, which call, on what. LD_PRELOAD, for measuring. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
static double now_ms(void) { struct timespec w; clock_gettime(CLOCK_MONOTONIC, &w); return w.tv_sec * 1e3 + w.tv_nsec / 1e6; }
static void note(const char *what, int fd, double took) {
    static _Atomic int out = -2;
    if (out == -2) { const char *p = getenv("SPY_OUT"); out = p ? open(p, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600) : -1; }
    if (out < 0) return;
    char link[64], path[4096] = "?", line[4300];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t k = readlink(link, path, sizeof path - 1); if (k > 0) path[k] = 0;
    struct stat st = {0}; fstat(fd, &st);
    int n = snprintf(line, sizeof line, "%.3f %lld %s %s\n", took, (long long)st.st_size, what, path);
    if (n > 0) { ssize_t w = write(out, line, (size_t)n); (void)w; }
}
#define SPY(name) int name(int fd) { static int (*real)(int); if (!real) real = (int (*)(int))dlsym(RTLD_NEXT, #name); \
    double b = now_ms(); int r = real(fd); int e = errno; note(#name, fd, now_ms() - b); errno = e; return r; }
SPY(fsync)
SPY(fdatasync)
