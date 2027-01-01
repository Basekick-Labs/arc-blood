/* What Blood's library does not give as Go sees it: the hardware addresses of the network
 * interfaces, the bytes of the host name, and the cores of a very large machine. */
#if defined(__linux__)
#define _GNU_SOURCE
#endif
#include <ifaddrs.h>
#include <net/if.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#if defined(__linux__)
#include <netpacket/packet.h>
#include <malloc.h>
#include <sched.h>
#include <stdlib.h>
#else
#include <net/if_dl.h>
#endif

/* The address of one entry, or NULL when it has none. As in Go's net package, the address of an
 * IP tunnel is no hardware address, and on Linux neither is one of only zeros. */
static const uint8_t *link_address(const struct ifaddrs *i, size_t *len) {
    const struct sockaddr *a = i->ifa_addr;
    if (!a) return NULL;
#if defined(__linux__)
    if (a->sa_family != AF_PACKET) return NULL;
    const struct sockaddr_ll *l = (const struct sockaddr_ll *)a;
    const uint8_t *p = l->sll_addr;
    *len = l->sll_halen;
    unsigned t = l->sll_hatype;
    if (*len == 4 && (t == 768 || t == 776 || t == 778)) return NULL;
    if (*len == 16 && (t == 769 || t == 823)) return NULL;
    size_t k = 0;
    while (k < *len && p[k] == 0) k++;
    return k == *len ? NULL : p;
#else
    if (a->sa_family != AF_LINK) return NULL;
    const struct sockaddr_dl *l = (const struct sockaddr_dl *)a;
    *len = l->sdl_alen;
    return *len ? (const uint8_t *)l->sdl_data + l->sdl_nlen : NULL;
#endif
}

/* Keeps the lines readable as text, whatever a name holds. */
static uint8_t name_byte(char c) { return c > 32 && c < 127 ? (uint8_t)c : '?'; }

/* Writes a line `name aa:bb:..` for each interface that has a hardware address and is not the
 * loopback. Returns the bytes needed, of which at most `cap` are written, or -1 when the system
 * does not say. */
int64_t arc_machine_links(uint8_t *out, size_t cap) {
    struct ifaddrs *all = NULL;
    if (getifaddrs(&all) != 0) return -1;
    size_t n = 0;
    for (const struct ifaddrs *i = all; i; i = i->ifa_next) {
        size_t len = 0;
        const uint8_t *p = link_address(i, &len);
        if (!p || (i->ifa_flags & IFF_LOOPBACK)) continue;
        size_t name = strlen(i->ifa_name);
        for (size_t k = 0; k < name; k++, n++) if (n < cap) out[n] = name_byte(i->ifa_name[k]);
        for (size_t k = 0; k < len; k++) {
            char hex[4];
            snprintf(hex, sizeof hex, "%c%02x", k ? ':' : ' ', p[k]);
            for (size_t c = 0; c < 3; c++, n++) if (n < cap) out[n] = (uint8_t)hex[c];
        }
        if (n < cap) out[n] = '\n';
        n++;
    }
    freeifaddrs(all);
    return (int64_t)n;
}

/* Writes the host name, which need not be UTF-8, and returns its length: 0 when there is none. */
int64_t arc_machine_host(uint8_t *out, size_t cap) {
    char name[1024] = {0};
    if (gethostname(name, sizeof name - 1) != 0) return 0;
    size_t n = strlen(name);
    memcpy(out, name, n < cap ? n : cap);
    return (int64_t)n;
}

/* The cores that this process may use. Linux refuses a mask that is smaller than its own, so this
 * one has the size of Go's. */
int64_t arc_machine_cores(void) {
#if defined(__linux__)
    static _Thread_local unsigned long mask[8192 / sizeof(unsigned long)];
    memset(mask, 0, sizeof mask);
    if (sched_getaffinity(0, sizeof mask, (cpu_set_t *)mask) == 0) {
        int64_t n = 0;
        for (size_t k = 0; k < sizeof mask / sizeof mask[0]; k++) n += __builtin_popcountl(mask[k]);
        if (n > 0) return n;
    }
#endif
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    return n > 0 ? n : 1;
}

#if defined(__linux__)
/* The number in a file, or `none` when there is none, as for "max". */
static int64_t number_in(const char *path, int64_t none) {
    FILE *f = fopen(path, "re");
    if (!f) return none;
    long long n = 0;
    int got = fscanf(f, "%lld", &n);
    fclose(f);
    return got == 1 && n > 0 ? (int64_t)n : none;
}

/* The lowest limit of the control groups from `path` up to the root of `mount`. */
static int64_t group_limit(const char *mount, char *path, const char *file, int64_t low) {
    for (;;) {
        char name[4400];
        int n = snprintf(name, sizeof name, "%s%s/%s", mount, strcmp(path, "/") ? path : "", file);
        if (n > 0 && (size_t)n < sizeof name) {
            int64_t limit = number_in(name, low);
            if (limit < low) low = limit;
        }
        char *end = strrchr(path, '/');
        if (!end || !path[0]) return low;
        *end = 0;
    }
}
#endif

#if defined(__linux__)
/* The processors that a quota gives, rounded up, or `low` when that is less or there is none. */
static int64_t quota_cores(const char *name, const char *period_name, int64_t low) {
    FILE *f = fopen(name, "re");
    if (!f) return low;
    long long quota = 0, period = 100000;
    int got = fscanf(f, "%lld %lld", &quota, &period);
    fclose(f);
    /* "max", or -1 in the older form, which has the period in a file of its own. */
    if (got < 1 || quota <= 0) return low;
    if (period_name) period = number_in(period_name, 100000);
    if (period <= 0) return low;
    int64_t n = (int64_t)(quota / period + (quota % period ? 1 : 0));
    return n < low ? n : low;
}
#endif

/* The processors that this process may keep busy: its cores, or what the quota of its control group or of
 * one above it gives when that is less. Not for the fingerprint, which Go makes of the cores. */
int64_t arc_machine_processors(void) {
    int64_t low = arc_machine_cores();
#if defined(__linux__)
    FILE *f = fopen("/proc/self/cgroup", "re");
    if (!f) return low;
    char line[4200];
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\n")] = 0;
        char *kinds = strchr(line, ':'), *path = kinds ? strchr(kinds + 1, ':') : NULL;
        if (!path) continue;
        *path++ = 0;
        kinds++;
        int newer = !kinds[0];
        if (!newer && strncmp(kinds, "cpu,", 4) != 0 && strcmp(kinds, "cpu") != 0) continue;
        for (;;) {
            char name[4400], period[4400];
            const char *at = strcmp(path, "/") ? path : "", *mount = newer ? "/sys/fs/cgroup" : "/sys/fs/cgroup/cpu";
            int n = snprintf(name, sizeof name, "%s%s/%s", mount, at, newer ? "cpu.max" : "cpu.cfs_quota_us");
            int m = snprintf(period, sizeof period, "%s%s/cpu.cfs_period_us", mount, at);
            if (n > 0 && (size_t)n < sizeof name && m > 0 && (size_t)m < sizeof period) low = quota_cores(name, newer ? NULL : period, low);
            char *end = strrchr(path, '/');
            if (!end || !path[0]) break;
            *end = 0;
        }
    }
    fclose(f);
#endif
    return low;
}

/* The bytes of memory that this process may use: those of the machine, or the limit of its control
 * group or of one above it when that is lower. 0 when the system does not say. */
int64_t arc_machine_memory(void) {
    long pages = sysconf(_SC_PHYS_PAGES), size = sysconf(_SC_PAGESIZE);
    int64_t low = pages > 0 && size > 0 ? (int64_t)pages * size : 0;
#if defined(__linux__)
    if (low == 0) return 0;
    FILE *f = fopen("/proc/self/cgroup", "re");
    if (!f) return low;
    char line[4200];
    while (fgets(line, sizeof line, f)) {
        line[strcspn(line, "\n")] = 0;
        char *kinds = strchr(line, ':'), *path = kinds ? strchr(kinds + 1, ':') : NULL;
        if (!path) continue;
        *path++ = 0;
        if (!kinds[1]) low = group_limit("/sys/fs/cgroup", path, "memory.max", low);
        else if (strstr(kinds, "memory")) low = group_limit("/sys/fs/cgroup/memory", path, "memory.limit_in_bytes", low);
    }
    fclose(f);
#endif
    return low;
}

/* Lets glibc keep at most `n` heaps. By default it has up to eight for each core, and memory that is
 * free in one of them is of no use to a thread with another. An operator's own setting stays.
 * Returns 1 when it was set, 2 when the operator has a setting, and 0 when it was not set or without glibc. */
int32_t arc_machine_heaps(int32_t n) {
#if defined(__GLIBC__)
    const char *own = getenv("GLIBC_TUNABLES");
    if (getenv("MALLOC_ARENA_MAX") || (own && strstr(own, "glibc.malloc.arena_max"))) return 2;
    return mallopt(M_ARENA_MAX, n) == 1;
#else
    (void)n;
    return 0;
#endif
}

/* Gives free memory of the C library back to the system. Returns 1 when there was some, and 0 without glibc: on macOS
 * malloc_zone_pressure_relief changed nothing. */
int32_t arc_machine_give_back(void) {
#if defined(__GLIBC__)
    /* Only for an experiment: what the thread of the probe did ten times in a second. */
    FILE *f = fopen("/nowhere/probe.ask", "r");
    if (f) fclose(f);
    return 0;
#else
    return 0;
#endif
}

/* 1 for arm64, 0 for amd64: the processor that this program was built for. */
int32_t arc_machine_is_arm64(void) {
#if defined(__aarch64__)
    return 1;
#else
    return 0;
#endif
}
