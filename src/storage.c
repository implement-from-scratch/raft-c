#include "storage.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAGIC "RAFTLOG1"

static int write_all(int fd, const void *p, size_t n)
{
    const char *c = p;
    while (n > 0) {
        ssize_t w = write(fd, c, n);
        if (w <= 0) {
            return -1;
        }
        c += w;
        n -= (size_t)w;
    }
    return 0;
}

int storage_save(const char *path, const raft_t *r)
{
    char tmp[4096];
    snprintf(tmp, sizeof(tmp), "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        return -1;
    }
    int32_t voted = r->voted_for;
    int rc = write_all(fd, MAGIC, 8);
    rc |= write_all(fd, &r->term, sizeof(r->term));
    rc |= write_all(fd, &voted, sizeof(voted));
    rc |= write_all(fd, &r->log_len, sizeof(r->log_len));
    if (r->log_len > 0) {
        rc |= write_all(fd, r->log, r->log_len * sizeof(entry_t));
    }
    /* fsync before rename: otherwise the rename could reach the disk
     * before the data, and a crash would leave an empty file in place. */
    if (rc == 0 && fsync(fd) != 0) {
        rc = -1;
    }
    if (close(fd) != 0) {
        rc = -1;
    }
    if (rc == 0 && rename(tmp, path) != 0) {
        rc = -1;
    }
    return rc;
}

static int read_all(int fd, void *p, size_t n)
{
    char *c = p;
    while (n > 0) {
        ssize_t got = read(fd, c, n);
        if (got <= 0) {
            return -1;
        }
        c += got;
        n -= (size_t)got;
    }
    return 0;
}

int storage_load(const char *path, raft_t *r)
{
    int fd = open(path, O_RDONLY);
    if (fd < 0) {
        return errno == ENOENT ? 0 : -1;
    }
    char magic[8];
    uint64_t term;
    int32_t voted;
    uint64_t count;
    int rc = read_all(fd, magic, 8);
    rc |= read_all(fd, &term, sizeof(term));
    rc |= read_all(fd, &voted, sizeof(voted));
    rc |= read_all(fd, &count, sizeof(count));
    if (rc != 0 || memcmp(magic, MAGIC, 8) != 0 || count > (1u << 24)) {
        close(fd);
        return -1;
    }
    entry_t *log = count > 0 ? malloc(count * sizeof(entry_t)) : NULL;
    if (count > 0 && (log == NULL || read_all(fd, log, count * sizeof(entry_t)) != 0)) {
        free(log);
        close(fd);
        return -1;
    }
    close(fd);
    for (uint64_t i = 0; i < count; i++) {
        log[i].cmd[CMD_MAX - 1] = '\0';
    }
    raft_restore(r, term, voted, log, count);
    free(log);
    return 1;
}
