#ifndef RAFT_H
#define RAFT_H

#include <stdbool.h>
#include <stdint.h>

/*
 * The Raft consensus algorithm (Ongaro and Ousterhout, 2014), as a pure
 * state machine: it reads no clock and does no I/O. Its caller feeds it
 * time (raft_tick) and messages (raft_receive), and collects the messages
 * it wants sent from its outbox:
 *
 *     ticks, messages, proposals --> [ raft_t ] --> outbox, committed entries
 *
 * That makes the same code run in a real server (src/main.c) and in a
 * simulated network inside a test, where time and failures are under the
 * test's control.
 *
 * Every node keeps a log of commands. Raft's job is to make all nodes'
 * logs agree, so that applying the commands in order gives every node the
 * same state, even when nodes crash and messages are lost.
 */

#define MAX_NODES 9
#define CMD_MAX 64   /* bytes in one command, NUL included */
#define MAX_BATCH 16 /* entries in one append message */

/* Time, in ticks. A server ticks every 20 ms. */
#define ELECTION_MIN 10 /* a follower waits 10 to 19 ticks for a leader */
#define ELECTION_MAX 20
#define HEARTBEAT 3 /* a leader sends at least every 3 ticks */

typedef struct {
    uint64_t term;     /* the leader's term when it received the command */
    char cmd[CMD_MAX]; /* "" for the no-op a new leader appends */
} entry_t;

typedef enum { MSG_VOTE = 1, MSG_VOTE_REPLY, MSG_APPEND, MSG_APPEND_REPLY } msg_type_t;

/* One message. The fields used depend on the type. */
typedef struct {
    uint32_t type;
    int32_t from;
    int32_t to;
    uint64_t term; /* the sender's current term */
    /* MSG_VOTE: the candidate's last log entry */
    uint64_t last_index;
    uint64_t last_term;
    /* MSG_VOTE_REPLY */
    uint32_t granted;
    /* MSG_APPEND: entries after prev_index, and the leader's commit index */
    uint64_t prev_index;
    uint64_t prev_term;
    uint64_t commit;
    uint32_t count;
    entry_t entries[MAX_BATCH];
    /* MSG_APPEND_REPLY: whether the entries fit, and how far the log now
     * matches (on failure, a hint where to try next) */
    uint32_t success;
    uint64_t match;
} msg_t;

typedef enum { FOLLOWER, CANDIDATE, LEADER } role_t;

typedef struct {
    int id;
    int n; /* nodes in the cluster, numbered 0 to n - 1 */

    /* Persistent state: must be on stable storage before any message that
     * depends on it is sent. persist_needed says it changed. */
    uint64_t term;
    int voted_for; /* in this term; -1 for nobody */
    entry_t *log;  /* entry i (1-based) is log[i - 1] */
    uint64_t log_len;
    uint64_t log_cap;
    bool persist_needed;

    /* Volatile state. */
    role_t role;
    int leader; /* as far as this node knows; -1 if unknown */
    uint64_t commit;
    uint64_t next[MAX_NODES];  /* leader: the next entry to send to each node */
    uint64_t match[MAX_NODES]; /* leader: the last entry known to be on each node */
    bool votes[MAX_NODES];     /* candidate: who voted for it */
    int elapsed;               /* ticks since the last sign of a leader (or heartbeat sent) */
    int timeout;               /* the election timeout drawn for this wait */
    uint32_t rng;

    /* Messages to send, filled by every call; the caller empties it. */
    msg_t *outbox;
    int outbox_len;
    int outbox_cap;
} raft_t;

void raft_init(raft_t *r, int id, int n, uint32_t seed);
void raft_free(raft_t *r);

/* Restores the persistent state saved before a restart. */
void raft_restore(raft_t *r, uint64_t term, int voted_for, const entry_t *log, uint64_t len);

void raft_tick(raft_t *r);
void raft_receive(raft_t *r, const msg_t *m);

/* Appends a command to the leader's log. Returns its index, or 0 if this
 * node is not the leader. The command is committed once raft_t's commit
 * reaches that index, and only if the entry there still has this term. */
uint64_t raft_propose(raft_t *r, const char *cmd);

/* Entry i of the log, 1-based. */
const entry_t *raft_entry(const raft_t *r, uint64_t i);

#endif /* RAFT_H */
