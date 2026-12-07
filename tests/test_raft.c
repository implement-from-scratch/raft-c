/*
 * Tests the Raft core in a simulated cluster. Time, the network, and
 * failures are all under the test's control: messages are delayed,
 * dropped, and reordered, nodes crash (losing everything but what they
 * persisted) and restart, and the network splits into groups that cannot
 * reach each other. Throughout, the test checks Raft's safety properties:
 *
 *   election safety      at most one leader in any term
 *   state machine safety no two nodes apply different commands at one index
 *   log matching         two logs with the same entry at an index agree
 *                        on everything before it
 *
 * and at the end, once failures stop, that the cluster makes progress.
 */
#include "check.h"
#include "raft.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define N 5

typedef struct {
    msg_t m;
    long at; /* delivery time */
} packet_t;

typedef struct {
    uint64_t term;
    int voted_for;
    entry_t *log;
    uint64_t len;
} saved_t;

static raft_t g_nodes[N];
static saved_t g_saved[N];
static bool g_down[N];
static int g_group[N]; /* nodes in different groups cannot talk */
static uint64_t g_applied[N];

static packet_t *g_net;
static int g_net_len;
static int g_net_cap;

static char (*g_committed)[CMD_MAX]; /* the command applied at each index, by anyone */
static size_t g_committed_cap;
static int *g_leader_of_term;
static size_t g_terms_cap;

static uint32_t g_seed;
static long g_now;
static int g_proposed;
static double g_drop_rate;

static uint32_t rnd(void)
{
    g_seed ^= g_seed << 13;
    g_seed ^= g_seed >> 17;
    g_seed ^= g_seed << 5;
    return g_seed;
}

static void *grow(void *p, size_t *cap, size_t need, size_t size)
{
    if (need <= *cap) {
        return p;
    }
    size_t old = *cap;
    while (*cap < need) {
        *cap = *cap ? *cap * 2 : 64;
    }
    char *q = realloc(p, *cap * size);
    CHECK(q != NULL);
    memset(q + old * size, 0, (*cap - old) * size);
    return q;
}

/* What a node would have on disk: copied whenever it asks to persist. */
static void persist(int i)
{
    raft_t *r = &g_nodes[i];
    saved_t *s = &g_saved[i];
    s->term = r->term;
    s->voted_for = r->voted_for;
    free(s->log);
    s->log = malloc((r->log_len + 1) * sizeof(entry_t));
    CHECK(s->log != NULL);
    if (r->log_len > 0) {
        memcpy(s->log, r->log, r->log_len * sizeof(entry_t));
    }
    s->len = r->log_len;
    r->persist_needed = false;
}

static void check_safety(int i)
{
    raft_t *r = &g_nodes[i];
    if (r->role == LEADER) {
        g_leader_of_term = grow(g_leader_of_term, &g_terms_cap, r->term + 1, sizeof(int));
        int *who = &g_leader_of_term[r->term];
        if (*who == 0) {
            *who = i + 1;
        }
        if (*who != i + 1) {
            fprintf(stderr,
                    "seed: two leaders in term %llu: %d and %d\n",
                    (unsigned long long)r->term,
                    *who - 1,
                    i);
        }
        CHECK(*who == i + 1);
    }
    /* Apply what is committed, checking it against every other node. */
    while (g_applied[i] < r->commit) {
        uint64_t idx = ++g_applied[i];
        const entry_t *e = raft_entry(r, idx);
        CHECK(e != NULL);
        g_committed = grow(g_committed, &g_committed_cap, idx + 1, CMD_MAX);
        if (g_committed[idx][0] == '\0' && strcmp(e->cmd, "") != 0) {
            memcpy(g_committed[idx], e->cmd, CMD_MAX);
        } else if (g_committed[idx][0] == '\0') {
            snprintf(g_committed[idx], CMD_MAX, "<no-op %llu>", (unsigned long long)e->term);
        }
        char want[CMD_MAX];
        if (e->cmd[0] == '\0') {
            snprintf(want, sizeof(want), "<no-op %llu>", (unsigned long long)e->term);
        } else {
            memcpy(want, e->cmd, CMD_MAX);
        }
        if (strcmp(g_committed[idx], want) != 0) {
            fprintf(stderr,
                    "index %llu: node %d applied '%s', another applied '%s'\n",
                    (unsigned long long)idx,
                    i,
                    want,
                    g_committed[idx]);
        }
        CHECK(strcmp(g_committed[idx], want) == 0);
    }
}

/* After any call into a node: persist, then put its messages on the wire. */
static void after(int i)
{
    raft_t *r = &g_nodes[i];
    if (r->persist_needed) {
        persist(i);
    }
    for (int k = 0; k < r->outbox_len; k++) {
        size_t cap = (size_t)g_net_cap;
        g_net = grow(g_net, &cap, (size_t)g_net_len + 1, sizeof(packet_t));
        g_net_cap = (int)cap;
        g_net[g_net_len].m = r->outbox[k];
        g_net[g_net_len].at = g_now + 1 + (long)(rnd() % 5);
        g_net_len++;
    }
    r->outbox_len = 0;
    check_safety(i);
}

static void crash(int i)
{
    raft_free(&g_nodes[i]);
    g_down[i] = true;
}

static void restart(int i)
{
    raft_init(&g_nodes[i], i, N, rnd() | 1);
    saved_t *s = &g_saved[i];
    raft_restore(&g_nodes[i], s->term, s->voted_for, s->log, s->len);
    g_down[i] = false;
    g_applied[i] = 0; /* the state machine is rebuilt from the log */
}

static void deliver(void)
{
    int kept = 0;
    for (int k = 0; k < g_net_len; k++) {
        packet_t *p = &g_net[k];
        if (p->at > g_now) {
            g_net[kept++] = *p;
            continue;
        }
        int to = p->m.to;
        bool lost = (double)(rnd() % 1000) / 1000.0 < g_drop_rate;
        if (!g_down[to] && !g_down[p->m.from] && g_group[to] == g_group[p->m.from] && !lost) {
            raft_receive(&g_nodes[to], &p->m);
            after(to);
        }
    }
    g_net_len = kept;
}

static void step(void)
{
    g_now++;
    deliver();
    for (int i = 0; i < N; i++) {
        if (!g_down[i]) {
            raft_tick(&g_nodes[i]);
            after(i);
        }
    }
}

/* Proposes a command at whichever live node thinks it leads. */
static void propose_somewhere(void)
{
    for (int i = 0; i < N; i++) {
        if (!g_down[i] && g_nodes[i].role == LEADER) {
            char cmd[CMD_MAX];
            snprintf(cmd, sizeof(cmd), "cmd-%d", g_proposed++);
            raft_propose(&g_nodes[i], cmd);
            after(i);
            return;
        }
    }
}

static void start(uint32_t seed, double drop_rate)
{
    g_seed = seed;
    g_drop_rate = drop_rate;
    g_now = 0;
    g_net_len = 0;
    g_proposed = 0;
    memset(g_applied, 0, sizeof(g_applied));
    memset(g_group, 0, sizeof(g_group));
    if (g_committed) {
        memset(g_committed, 0, g_committed_cap * CMD_MAX);
    }
    if (g_leader_of_term) {
        memset(g_leader_of_term, 0, g_terms_cap * sizeof(int));
    }
    for (int i = 0; i < N; i++) {
        free(g_saved[i].log);
        memset(&g_saved[i], 0, sizeof(g_saved[i]));
        g_saved[i].voted_for = -1;
        raft_init(&g_nodes[i], i, N, rnd() | 1);
        g_down[i] = false;
    }
}

static void stop(void)
{
    for (int i = 0; i < N; i++) {
        if (!g_down[i]) {
            raft_free(&g_nodes[i]);
        }
    }
}

static int count_leaders(void)
{
    int n = 0;
    for (int i = 0; i < N; i++) {
        n += !g_down[i] && g_nodes[i].role == LEADER ? 1 : 0;
    }
    return n;
}

/* Two logs that agree at an index agree on everything before it. */
static void check_log_matching(void)
{
    for (int a = 0; a < N; a++) {
        for (int b = a + 1; b < N; b++) {
            const raft_t *x = &g_nodes[a];
            const raft_t *y = &g_nodes[b];
            uint64_t len = x->log_len < y->log_len ? x->log_len : y->log_len;
            uint64_t last_same = 0;
            for (uint64_t i = 1; i <= len; i++) {
                if (raft_entry(x, i)->term == raft_entry(y, i)->term) {
                    last_same = i;
                }
            }
            for (uint64_t i = 1; i <= last_same; i++) {
                CHECK(raft_entry(x, i)->term == raft_entry(y, i)->term);
                CHECK(strcmp(raft_entry(x, i)->cmd, raft_entry(y, i)->cmd) == 0);
            }
        }
    }
}

/* A calm network: one leader, and every proposal reaches every node. */
static void test_calm(void)
{
    start(42, 0.0);
    for (int t = 0; t < 100; t++) {
        step();
    }
    CHECK(count_leaders() == 1);
    for (int k = 0; k < 20; k++) {
        propose_somewhere();
        step();
    }
    for (int t = 0; t < 50; t++) {
        step();
    }
    for (int i = 0; i < N; i++) {
        CHECK(g_nodes[i].commit == g_nodes[i].log_len && g_applied[i] == g_nodes[i].log_len);
        CHECK(g_nodes[i].log_len == g_nodes[0].log_len && g_nodes[i].log_len >= 21);
    }
    check_log_matching();
    stop();
}

/* A follower with a long tail of entries from an old term, which the new
 * leader never had, gets them replaced (Figure 7 of the Raft paper). */
static void test_conflicting_follower(void)
{
    start(7, 0.0);
    entry_t leader_log[4] = {{1, "a"}, {1, "b"}, {2, "c"}, {3, "d"}};
    entry_t stale_log[6] = {{1, "a"}, {1, "b"}, {1, "x"}, {1, "y"}, {1, "z"}, {1, "w"}};
    for (int i = 0; i < N; i++) {
        if (i == 4) {
            raft_restore(&g_nodes[i], 3, -1, stale_log, 6);
        } else {
            raft_restore(&g_nodes[i], 3, -1, leader_log, 4);
        }
        persist(i);
    }
    for (int t = 0; t < 200; t++) {
        step();
    }
    CHECK(count_leaders() == 1);
    for (int t = 0; t < 100; t++) {
        step();
    }
    const raft_t *stale = &g_nodes[4];
    CHECK(stale->log_len == g_nodes[0].log_len && stale->log_len >= 5);
    CHECK(strcmp(raft_entry(stale, 3)->cmd, "c") == 0 &&
          strcmp(raft_entry(stale, 4)->cmd, "d") == 0);
    check_log_matching();
    stop();
}

/* Chaos: drops, delays, crashes, restarts, partitions. Then calm, and the
 * cluster must still agree and make progress. */
static void test_chaos(uint32_t seed)
{
    start(seed, 0.1);
    for (int t = 0; t < 3000; t++) {
        step();
        uint32_t r = rnd() % 1000;
        if (r < 30) {
            propose_somewhere();
        } else if (r < 33) {
            int i = (int)(rnd() % N);
            if (!g_down[i]) {
                crash(i);
            }
        } else if (r < 40) {
            int i = (int)(rnd() % N);
            if (g_down[i]) {
                restart(i);
            }
        } else if (r < 42) {
            for (int i = 0; i < N; i++) {
                g_group[i] = (int)(rnd() % 2); /* split the network in two */
            }
        } else if (r < 47) {
            memset(g_group, 0, sizeof(g_group)); /* heal it */
        }
    }
    check_log_matching();
    /* Calm: everyone up, one network, no loss. A leader must emerge and
     * commit a new command on every node. */
    memset(g_group, 0, sizeof(g_group));
    g_drop_rate = 0.0;
    for (int i = 0; i < N; i++) {
        if (g_down[i]) {
            restart(i);
        }
    }
    for (int t = 0; t < 300; t++) {
        step();
    }
    CHECK(count_leaders() == 1);
    propose_somewhere();
    for (int t = 0; t < 200; t++) {
        step();
    }
    uint64_t len = 0;
    for (int i = 0; i < N; i++) {
        len = g_nodes[i].log_len > len ? g_nodes[i].log_len : len;
    }
    for (int i = 0; i < N; i++) {
        CHECK(g_nodes[i].log_len == len && g_nodes[i].commit == len && g_applied[i] == len);
    }
    check_log_matching();
    printf("seed %u: %d proposals, log of %llu entries on every node, final term %llu\n",
           seed,
           g_proposed,
           (unsigned long long)len,
           (unsigned long long)g_nodes[0].term);
    stop();
}

int main(void)
{
    test_calm();
    test_conflicting_follower();
    for (uint32_t seed = 1; seed <= 20; seed++) {
        test_chaos(seed * 2654435761u);
    }
    for (int i = 0; i < N; i++) {
        free(g_saved[i].log);
    }
    free(g_net);
    free(g_committed);
    free(g_leader_of_term);
    printf("raft tests passed\n");
    return 0;
}
