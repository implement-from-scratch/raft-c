/* raftd: one node of a Raft cluster on this machine, serving a replicated
 * key-value store over UDP.
 *
 *   raftd ID DATA_DIR PORT0 PORT1 PORT2 ...
 *
 * Node ID listens on 127.0.0.1:PORT<ID>. Every datagram starts with a byte
 * that says what it is:
 *
 *   'R' + msg_t     from another node
 *   'C' + text      from a client: "set k v", "get k", or "status"
 *   'X' + text      from a test: "drop 1 2" ignores nodes 1 and 2, "heal" undoes it
 */
#include "kv.h"
#include "raft.h"
#include "storage.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define TICK_MS 20
#define MAX_PENDING 256

/* A client waiting for its command to be applied: the reply goes out only
 * if the entry at that index still has the term it was proposed in. A new
 * leader may have replaced it, and then the client must try again. */
typedef struct {
    bool used;
    uint64_t index;
    uint64_t term;
    struct sockaddr_in addr;
} pending_t;

static raft_t g_raft;
static kv_t g_kv;
static int g_fd;
static struct sockaddr_in g_peers[MAX_NODES];
static bool g_dropped[MAX_NODES];
static pending_t g_pending[MAX_PENDING];
static uint64_t g_applied;
static char g_state_path[4096];

static long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void reply(const struct sockaddr_in *to, const char *text)
{
    sendto(g_fd, text, strlen(text), 0, (const struct sockaddr *)to, sizeof(*to));
}

/*
 * After every event: first make the persistent state durable, then send
 * what the event produced, then apply what became committed. The order of
 * the first two is what Raft's safety rests on: a vote or an accepted entry
 * must survive a crash before anyone hears about it.
 */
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
    while (g_applied < g_raft.commit) {
        g_applied++;
        const entry_t *e = raft_entry(&g_raft, g_applied);
        char result[64];
        kv_apply(&g_kv, e->cmd, result, sizeof(result));
        for (int i = 0; i < MAX_PENDING; i++) {
            pending_t *p = &g_pending[i];
            if (p->used && p->index == g_applied) {
                reply(&p->addr, p->term == e->term ? result : "retry");
                p->used = false;
            }
        }
    }
}

static void on_client(const char *text, const struct sockaddr_in *from)
{
    char out[160];
    if (strcmp(text, "status") == 0) {
        static const char *const ROLES[] = {"follower", "candidate", "leader"};
        snprintf(out,
                 sizeof(out),
                 "id %d role %s term %llu leader %d commit %llu applied %llu log %llu",
                 g_raft.id,
                 ROLES[g_raft.role],
                 (unsigned long long)g_raft.term,
                 g_raft.leader,
                 (unsigned long long)g_raft.commit,
                 (unsigned long long)g_applied,
                 (unsigned long long)g_raft.log_len);
        reply(from, out);
        return;
    }
    if (!kv_valid(text)) {
        reply(from,
              "error: expected 'set KEY VALUE' or 'get KEY' (keys and values up to 31 bytes)");
        return;
    }
    /* Reads go through the log too, so a read never returns data older
     * than a write that completed before it (a deposed leader that did not
     * know it yet could otherwise answer from stale data). */
    uint64_t index = raft_propose(&g_raft, text);
    if (index == 0) {
        snprintf(out, sizeof(out), "redirect %d", g_raft.leader);
        reply(from, out);
        return;
    }
    for (int i = 0; i < MAX_PENDING; i++) {
        if (!g_pending[i].used) {
            g_pending[i] =
                (pending_t){.used = true, .index = index, .term = g_raft.term, .addr = *from};
            return;
        }
    }
    reply(from, "busy");
}

static void on_control(const char *text)
{
    if (strcmp(text, "heal") == 0) {
        memset(g_dropped, 0, sizeof(g_dropped));
        return;
    }
    if (strncmp(text, "drop", 4) == 0) {
        const char *p = text + 4;
        char *end;
        long id;
        while ((id = strtol(p, &end, 10)), end != p) {
            if (id >= 0 && id < g_raft.n) {
                g_dropped[id] = true;
            }
            p = end;
        }
    }
}

static void on_datagram(const char *buf, ssize_t n, const struct sockaddr_in *from)
{
    if (n == (ssize_t)(1 + sizeof(msg_t)) && buf[0] == 'R') {
        msg_t m;
        memcpy(&m, buf + 1, sizeof(m));
        if (m.from >= 0 && m.from < g_raft.n && !g_dropped[m.from] && m.to == g_raft.id) {
            raft_receive(&g_raft, &m);
        }
        return;
    }
    if (n >= 1 && n < 200 && (buf[0] == 'C' || buf[0] == 'X')) {
        char text[200];
        memcpy(text, buf + 1, (size_t)n - 1);
        text[n - 1] = '\0';
        if (buf[0] == 'C') {
            on_client(text, from);
        } else {
            on_control(text);
        }
    }
}

int main(int argc, char *argv[])
{
    if (argc < 5) {
        fprintf(stderr, "Usage: %s ID DATA_DIR PORT0 PORT1 [PORT2 ...]\n", argv[0]);
        return 2;
    }
    int id = atoi(argv[1]);
    int n = argc - 3;
    if (n > MAX_NODES || id < 0 || id >= n) {
        fprintf(stderr, "raftd: bad node id or too many nodes (at most %d)\n", MAX_NODES);
        return 2;
    }
    for (int i = 0; i < n; i++) {
        g_peers[i].sin_family = AF_INET;
        g_peers[i].sin_port = htons((uint16_t)atoi(argv[3 + i]));
        g_peers[i].sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    }
    snprintf(g_state_path, sizeof(g_state_path), "%s/node%d.state", argv[2], id);

    raft_init(&g_raft, id, n, (uint32_t)(now_ms() ^ (id * 2654435761u)));
    if (storage_load(g_state_path, &g_raft) < 0) {
        fprintf(stderr, "raftd: %s is damaged\n", g_state_path);
        return 1;
    }
    g_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (g_fd < 0 || bind(g_fd, (struct sockaddr *)&g_peers[id], sizeof(g_peers[id])) != 0) {
        perror("raftd: socket");
        return 1;
    }
    fprintf(stderr,
            "raftd: node %d of %d, term %llu, %llu log entries\n",
            id,
            n,
            (unsigned long long)g_raft.term,
            (unsigned long long)g_raft.log_len);

    long next_tick = now_ms() + TICK_MS;
    for (;;) {
        long wait = next_tick - now_ms();
        struct pollfd p = {.fd = g_fd, .events = POLLIN};
        if (poll(&p, 1, wait > 0 ? (int)wait : 0) > 0) {
            char buf[1 + sizeof(msg_t)];
            struct sockaddr_in from;
            socklen_t len = sizeof(from);
            ssize_t got = recvfrom(g_fd, buf, sizeof(buf), 0, (struct sockaddr *)&from, &len);
            if (got > 0) {
                on_datagram(buf, got, &from);
                flush();
            }
        }
        if (now_ms() >= next_tick) {
            raft_tick(&g_raft);
            flush();
            next_tick += TICK_MS;
        }
    }
}
