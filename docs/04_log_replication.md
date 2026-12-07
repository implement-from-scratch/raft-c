# Chapter 04: Log Replication

## Becoming leader

A new leader knows nothing about the other logs. It assumes optimistically that they match its own, so the next entry to send each follower is the one after its last, and it appends an entry of its own term at once:

```c
/* A new leader knows nothing about the others' logs; it starts by assuming
 * they match its own and backs off when they say no. It appends an empty
 * entry of its own term at once, so that earlier entries can commit. */
static void become_leader(raft_t *r)
{
    r->role = LEADER;
    r->leader = r->id;
    for (int i = 0; i < r->n; i++) {
        r->next[i] = r->log_len + 1;
        r->match[i] = 0;
    }
    append(r, r->term, "");
    r->match[r->id] = r->log_len;
    advance_commit(r); /* a cluster of one commits on its own */
    broadcast_append(r);
}
```

The empty entry has a purpose, explained in [the next chapter](./05_committing.md).

## AppendEntries

To each follower, the leader sends the entries from `next[peer]` on (up to 16 at a time), together with the index and term of the entry just before them:

```c
static void send_append(raft_t *r, int peer)
{
    msg_t m;
    memset(&m, 0, sizeof(m));
    m.type = MSG_APPEND;
    m.to = peer;
    m.prev_index = r->next[peer] - 1;
    m.prev_term = term_at(r, m.prev_index);
    m.commit = r->commit;
    uint64_t available = r->log_len - m.prev_index;
    m.count = (uint32_t)(available < MAX_BATCH ? available : MAX_BATCH);
    memcpy(m.entries, &r->log[m.prev_index], m.count * sizeof(entry_t));
    send(r, &m);
}
```

`prev_index` and `prev_term` are the *consistency check*. A follower accepts the new entries only if its log has an entry at `prev_index` with term `prev_term`. Raft maintains an invariant, *log matching*: if two logs hold an entry with the same index and term, they are identical in every entry up to that one. So when the check passes, the follower's log matches the leader's up to `prev_index`, and the new entries go right after.

## The follower's side

```c
static void on_append(raft_t *r, const msg_t *m)
{
    msg_t reply;
    memset(&reply, 0, sizeof(reply));
    reply.type = MSG_APPEND_REPLY;
    reply.to = m->from;
    if (m->term < r->term) {
        send(r, &reply); /* a stale leader: our term in the reply tells it so */
        return;
    }
    /* The leader of our term: a candidate gives up, everyone waits again. */
    r->role = FOLLOWER;
    r->leader = m->from;
    reset_timeout(r);

    /* The entries fit only after an entry that matches the leader's. */
    if (m->prev_index > r->log_len || term_at(r, m->prev_index) != m->prev_term) {
        uint64_t hint = m->prev_index > 0 ? m->prev_index - 1 : 0;
        reply.match = hint < r->log_len ? hint : r->log_len;
        send(r, &reply);
        return;
    }
    for (uint32_t k = 0; k < m->count; k++) {
        uint64_t i = m->prev_index + 1 + k;
        if (i <= r->log_len) {
            if (term_at(r, i) == m->entries[k].term) {
                continue; /* already have it (a repeated or reordered message) */
            }
            r->log_len = i - 1; /* a conflict: drop it and everything after */
            r->persist_needed = true;
        }
        append(r, m->entries[k].term, m->entries[k].cmd);
    }
    uint64_t last_new = m->prev_index + m->count;
    if (m->commit > r->commit) {
        r->commit = m->commit < last_new ? m->commit : last_new;
    }
    reply.success = 1;
    reply.match = last_new;
    send(r, &reply);
}
```

If the check fails, the follower says so, with a hint: how long its log is, or one entry before the failed position. The leader moves `next[peer]` back and tries again, until it reaches a point where the logs agree.

If it passes, each entry is compared with what the follower already has at its index:

- the same term: the follower has it already (a repeated or reordered message), and keeps it;
- a different term: a *conflict*. The follower's entry was never committed (leader completeness guarantees the leader would have it), so it is deleted, with everything after it, and replaced;
- no entry yet: appended.

The middle case is how a leader repairs a follower that accepted entries from an old leader that never committed them. The unit test builds such a follower, with four stale entries of term 1 where the leader has entries of terms 2 and 3, and checks that it ends with the leader's log.

Deleting only on a real conflict, never just because new entries arrived, matters: messages arrive out of order, and an old AppendEntries with fewer entries must not truncate entries a newer one already added.

## The leader's side

```c
static void on_append_reply(raft_t *r, const msg_t *m)
{
    if (r->role != LEADER || m->term != r->term) {
        return;
    }
    int peer = m->from;
    if (m->success) {
        if (m->match > r->match[peer]) {
            r->match[peer] = m->match;
        }
        r->next[peer] = r->match[peer] + 1;
        advance_commit(r);
        if (r->next[peer] <= r->log_len) {
            send_append(r, peer); /* more to send: do not wait for the heartbeat */
        }
        return;
    }
    /* Back off to the follower's hint, but always at least one entry. */
    uint64_t next = m->match + 1;
    if (next >= r->next[peer]) {
        next = r->next[peer] > 1 ? r->next[peer] - 1 : 1;
    }
    r->next[peer] = next;
    send_append(r, peer);
}
```

On success, the leader records how far the follower's log matches (`match`), moves `next` past it, and sends more if there is more. On failure, it steps `next` back to the follower's hint, never by less than one entry, and retries at once rather than waiting for the next heartbeat.

The hint makes catching up fast. A node that comes back after missing a thousand entries says on the first failure how long its log is, and the leader jumps there instead of stepping back a thousand times. The Raft paper describes a finer version that also skips a whole conflicting term at once.
