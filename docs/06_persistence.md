# Chapter 06: Persistence

## What must survive

Three things must be on stable storage before a node acts on them:

- **The term.** A node that forgot its term after a restart could accept messages from a leader that was deposed long ago.
- **The vote.** A node that forgot its vote could vote twice in one term, and elect two leaders.
- **The log.** A follower that acknowledged an entry has helped commit it. If it forgot the entry, the majority holding it might shrink below a majority, and a later leader without it could be elected and overwrite it.

The commit index and the state machine need not be saved: after a restart, a node relearns the commit index from the leader and rebuilds its state by applying its log from the start.

## Saving atomically

```c
/*
 * A node's persistent state in one file: the current term, the vote cast
 * in it, and the log.
 *
 *   "RAFTLOG1" | u64 term | i32 voted_for | u64 count | count x entry_t
 *
 * Saving writes a new file beside the old one, flushes it to disk, and
 * renames it over the old one. A crash at any moment leaves either the old
 * file or the new one, never half of each.
 */
```

```c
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
```

Writing the state over the old file would leave a half-written file if the machine stopped part way. Writing a new file and renaming it into place is atomic on POSIX file systems: the name refers to the old file or the new one, never a mix. The `fsync` before the rename is essential. File systems may reorder writes, and without it the rename could reach the disk before the data, leaving a correctly named, empty file after a power failure.

This rewrites the whole log on every change, which is simple and fine for the few hundred entries of the tests. A real implementation appends new entries to a log file and syncs it, rewriting only when entries are truncated, and periodically takes a *snapshot* of the state machine so the log can be discarded up to that point.

## Persist, then send

`raftd` saves after every event and before sending any message that event produced:

```c
static void flush(void)
{
    if (g_raft.persist_needed) {
        if (storage_save(g_state_path, &g_raft) != 0) {
            perror("raftd: saving state");
            exit(1); /* never send what was not stored */
        }
        g_raft.persist_needed = false;
    }
    for (int i = 0; i < g_raft.outbox_len; i++) {
        const msg_t *m = &g_raft.outbox[i];
        if (g_dropped[m->to]) {
            continue;
        }
        char buf[1 + sizeof(msg_t)];
        buf[0] = 'R';
        memcpy(buf + 1, m, sizeof(*m));
        sendto(g_fd,
               buf,
               sizeof(buf),
               0,
               (const struct sockaddr *)&g_peers[m->to],
               sizeof(g_peers[m->to]));
    }
    g_raft.outbox_len = 0;
```

If saving fails, `raftd` exits rather than send a message it cannot stand behind. A node that is down is a normal event in Raft; a node that broke its promises is not.

## Restarting

On start, `raftd` loads the file if there is one:

```c
    raft_init(&g_raft, id, n, (uint32_t)(now_ms() ^ (id * 2654435761u)));
    if (storage_load(g_state_path, &g_raft) < 0) {
        fprintf(stderr, "raftd: %s is damaged\n", g_state_path);
        return 1;
    }
```

The node comes back as a follower with its term, vote, and log, and nothing else. The integration test kills every node with `SIGKILL`, which gives a process no chance to clean up, starts them all again, and reads back keys written before.
