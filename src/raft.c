#include "raft.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---- helpers --------------------------------------------------------------- */

/* xorshift32: a small, fast generator, good enough to spread timeouts. */
static uint32_t next_random(raft_t *r)
{
    uint32_t x = r->rng;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    r->rng = x != 0 ? x : 1;
    return x;
}

/* Each wait for a leader gets a fresh random timeout, so that after a
 * leader fails, one follower usually times out well before the others and
 * wins the election before anyone else starts one. */
static void reset_timeout(raft_t *r)
{
    r->elapsed = 0;
    r->timeout = ELECTION_MIN + (int)(next_random(r) % (ELECTION_MAX - ELECTION_MIN));
}

static int majority(const raft_t *r)
{
    return r->n / 2 + 1;
}

static uint64_t term_at(const raft_t *r, uint64_t i)
{
    return i == 0 || i > r->log_len ? 0 : r->log[i - 1].term;
}

static uint64_t last_term(const raft_t *r)
{
    return term_at(r, r->log_len);
}

static void *grow(void *p, int *cap, int need, size_t size)
{
    if (need <= *cap) {
        return p;
    }
    int cap2 = *cap ? *cap * 2 : 16;
    while (cap2 < need) {
        cap2 *= 2;
    }
    void *q = realloc(p, (size_t)cap2 * size);
    if (q == NULL) {
        fprintf(stderr, "raft: out of memory\n");
        exit(1);
    }
    *cap = cap2;
    return q;
}

static void append(raft_t *r, uint64_t term, const char *cmd)
{
    if (r->log_len == r->log_cap) {
        uint64_t cap = r->log_cap ? r->log_cap * 2 : 64;
        entry_t *log = realloc(r->log, cap * sizeof(entry_t));
        if (log == NULL) {
            fprintf(stderr, "raft: out of memory\n");
            exit(1);
        }
        r->log = log;
        r->log_cap = cap;
    }
    entry_t *e = &r->log[r->log_len++];
    memset(e, 0, sizeof(*e));
    e->term = term;
    snprintf(e->cmd, sizeof(e->cmd), "%s", cmd);
    r->persist_needed = true;
}

static void send(raft_t *r, msg_t *m)
{
    m->from = r->id;
    m->term = r->term;
    r->outbox = grow(r->outbox, &r->outbox_cap, r->outbox_len + 1, sizeof(msg_t));
    r->outbox[r->outbox_len++] = *m;
}

/* ---- setup ----------------------------------------------------------------- */

void raft_init(raft_t *r, int id, int n, uint32_t seed)
{
    memset(r, 0, sizeof(*r));
    r->id = id;
    r->n = n;
    r->voted_for = -1;
    r->leader = -1;
    r->role = FOLLOWER;
    r->rng = seed != 0 ? seed : 1;
    reset_timeout(r);
}

void raft_free(raft_t *r)
{
    free(r->log);
    free(r->outbox);
    memset(r, 0, sizeof(*r));
}

void raft_restore(raft_t *r, uint64_t term, int voted_for, const entry_t *log, uint64_t len)
{
    r->term = term;
    r->voted_for = voted_for;
    r->log_len = 0;
    for (uint64_t i = 0; i < len; i++) {
        append(r, log[i].term, log[i].cmd);
    }
    r->persist_needed = false; /* it came from storage */
}

const entry_t *raft_entry(const raft_t *r, uint64_t i)
{
    return i == 0 || i > r->log_len ? NULL : &r->log[i - 1];
}

/* ---- roles ----------------------------------------------------------------- */

/* A higher term anywhere means this node is out of date: whatever it was,
 * it becomes a follower in that term, with no vote cast yet. */
static void become_follower(raft_t *r, uint64_t term, int leader)
{
    if (term > r->term) {
        r->term = term;
        r->voted_for = -1;
        r->persist_needed = true;
    }
    r->role = FOLLOWER;
    r->leader = leader;
    reset_timeout(r);
}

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

static void broadcast_append(raft_t *r)
{
    for (int i = 0; i < r->n; i++) {
        if (i != r->id) {
            send_append(r, i);
        }
    }
    r->elapsed = 0;
}

/*
 * The leader commits entry N once a majority holds it, but only an entry
 * of its own term: an older entry on a majority can still be overwritten
 * by a later leader (Figure 8 of the Raft paper). Older entries become
 * committed along with the first entry of the current term after them.
 */
static void advance_commit(raft_t *r)
{
    for (uint64_t n = r->log_len; n > r->commit && term_at(r, n) == r->term; n--) {
        int count = 0;
        for (int i = 0; i < r->n; i++) {
            count += r->match[i] >= n ? 1 : 0;
        }
        if (count >= majority(r)) {
            r->commit = n;
            return;
        }
    }
}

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

static void start_election(raft_t *r)
{
    r->role = CANDIDATE;
    r->term++;
    r->voted_for = r->id;
    r->persist_needed = true;
    r->leader = -1;
    memset(r->votes, 0, sizeof(r->votes));
    r->votes[r->id] = true;
    reset_timeout(r);
    if (majority(r) == 1) {
        become_leader(r);
        return;
    }
    for (int i = 0; i < r->n; i++) {
        if (i != r->id) {
            msg_t m;
            memset(&m, 0, sizeof(m));
            m.type = MSG_VOTE;
            m.to = i;
            m.last_index = r->log_len;
            m.last_term = last_term(r);
            send(r, &m);
        }
    }
}

void raft_tick(raft_t *r)
{
    r->elapsed++;
    if (r->role == LEADER) {
        if (r->elapsed >= HEARTBEAT) {
            broadcast_append(r);
        }
    } else if (r->elapsed >= r->timeout) {
        start_election(r);
    }
}

uint64_t raft_propose(raft_t *r, const char *cmd)
{
    if (r->role != LEADER) {
        return 0;
    }
    append(r, r->term, cmd);
    r->match[r->id] = r->log_len;
    advance_commit(r);
    broadcast_append(r);
    return r->log_len;
}

/* ---- messages -------------------------------------------------------------- */

/* A candidate's log is at least as up to date as ours if its last entry
 * has a later term, or the same term and an index at least as high. Only
 * such a candidate gets our vote, which guarantees that a new leader holds
 * every committed entry. */
static bool up_to_date(const raft_t *r, uint64_t index, uint64_t term)
{
    return term > last_term(r) || (term == last_term(r) && index >= r->log_len);
}

static void on_vote(raft_t *r, const msg_t *m)
{
    msg_t reply;
    memset(&reply, 0, sizeof(reply));
    reply.type = MSG_VOTE_REPLY;
    reply.to = m->from;
    if (m->term == r->term && (r->voted_for == -1 || r->voted_for == m->from) &&
        up_to_date(r, m->last_index, m->last_term)) {
        r->voted_for = m->from;
        r->persist_needed = true;
        reset_timeout(r); /* give the candidate time to win */
        reply.granted = 1;
    }
    send(r, &reply);
}

static void on_vote_reply(raft_t *r, const msg_t *m)
{
    if (r->role != CANDIDATE || m->term != r->term || !m->granted) {
        return;
    }
    r->votes[m->from] = true;
    int count = 0;
    for (int i = 0; i < r->n; i++) {
        count += r->votes[i] ? 1 : 0;
    }
    if (count >= majority(r)) {
        become_leader(r);
    }
}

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

void raft_receive(raft_t *r, const msg_t *m)
{
    if (m->from < 0 || m->from >= r->n || m->from == r->id || m->count > MAX_BATCH) {
        return; /* not from a peer, or malformed */
    }
    if (m->term > r->term) {
        become_follower(r, m->term, m->type == MSG_APPEND ? m->from : -1);
    }
    switch (m->type) {
        case MSG_VOTE:
            on_vote(r, m);
            break;
        case MSG_VOTE_REPLY:
            on_vote_reply(r, m);
            break;
        case MSG_APPEND:
            on_append(r, m);
            break;
        case MSG_APPEND_REPLY:
            on_append_reply(r, m);
            break;
        default:
            break;
    }
}
