/* What Blood's library does not give: the size and the free space of a volume. */
#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <sys/statvfs.h>

/* The volume that holds `path`: out[0] is its size, out[1] what a process without special rights can
 * still use, both in bytes. Returns 0, or the error of the system. */
int32_t arc_space_of(const uint8_t *path, size_t len, uint64_t *out, size_t cap) {
    char name[4096];
    if (cap < 2) return EINVAL;
    if (len == 0 || len >= sizeof name) return ENAMETOOLONG;
    memcpy(name, path, len);
    name[len] = 0;
    struct statvfs v;
    int r;
    do r = statvfs(name, &v); while (r != 0 && errno == EINTR);
    if (r != 0) return errno;
    uint64_t unit = v.f_frsize ? v.f_frsize : v.f_bsize, size, left;
    if (__builtin_mul_overflow((uint64_t)v.f_blocks, unit, &size)) size = UINT64_MAX;
    if (__builtin_mul_overflow((uint64_t)v.f_bavail, unit, &left)) left = UINT64_MAX;
    out[0] = size;
    out[1] = left;
    return 0;
}
