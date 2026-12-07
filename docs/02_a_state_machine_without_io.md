# Chapter 02: A State Machine Without I/O

Distributed algorithms are notoriously hard to test. Bugs appear only for particular interleavings of messages and failures, which happen rarely on a real network and almost never twice the same way. So the Raft code in this guide does no I/O at all:

```c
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
```

The core never reads the clock: time arrives as calls to `raft_tick`, one per 20 ms in the server. It never touches a socket: incoming messages arrive through `raft_receive`, and outgoing ones are left in an outbox for the caller to send. It never writes a file: it sets `persist_needed` when its durable state changes, and the caller saves it.

The same object then runs in two very different worlds. In `raftd`, the caller is a loop around `poll` and a UDP socket. In the test, the caller is a simulated network in which messages take a random number of ticks to arrive, a tenth of them vanish, nodes crash and restart, and the network splits in two, all decided by a seeded random number generator. A failure in the test is reproducible exactly, from its seed. Many production implementations are built this way, among them etcd's Raft library, and for the same reason.

## The state

```c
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
```

The fields fall into two groups, and the difference matters. The *persistent* state (the term, the vote, the log) must survive a crash, because other nodes have been told things that depend on it: a node that voted in term 5 and forgot after a restart could vote again, for someone else, and elect two leaders. The *volatile* state can be rebuilt: after a restart, a node is a follower that knows nothing about commitment until a leader tells it.

## One message type

Raft needs only two requests, each with its reply: *RequestVote*, sent by candidates, and *AppendEntries*, sent by leaders both to copy entries and, empty, as a heartbeat. `msg_t` holds the fields of all four:

```c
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
```

## The caller's duties

Every call into the core may change the persistent state and fill the outbox, and the caller must handle them in this order:

1. If `persist_needed` is set, save the persistent state to stable storage.
2. Send the messages in the outbox.
3. Apply newly committed entries to the state machine.

The order of the first two is not optional. When a node votes, the reply in its outbox promises a vote; if the node sent the reply and crashed before saving, it could restart and vote again in the same term. The same holds for log entries a follower acknowledges. [Persistence](./06_persistence.md) shows how `raftd` saves.
