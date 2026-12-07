# Chapter 07: The Server and Its Clients

## The loop

`raftd` waits for a datagram or the next tick, whichever comes first, and after either one calls `flush`:

```c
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
```

Nodes talk over UDP, one message per datagram, sent as the raw bytes of `msg_t`. Raft needs nothing more from the network: it tolerates lost, repeated, and reordered messages by design, so the reliability TCP would add buys nothing, and its connections would add state. Sending a struct's bytes works because every node is the same program on the same machine; between different machines, the fields would need a defined byte order and layout.

## Clients

A client sends `set KEY VALUE` or `get KEY` to any node. A follower answers with where it thinks the leader is:

```c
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
```

The leader appends the command and remembers the client. Only when the entry is applied does the client get an answer, and only if the entry at that index is still the one it proposed. A leader that loses its office may have its uncommitted entries replaced by the next leader; the client then gets `retry`, or no answer at all if the old leader crashed, and must try again.

## Reads go through the log

`get` is appended to the log like `set`. It seems wasteful, since a read changes nothing, but answering from the leader's local state is wrong in one case: a leader cut off by a partition does not know it has been replaced, while the new leader on the other side accepts writes. A read served by the old one would return stale data. Putting reads in the log means a read is answered only after a majority has acknowledged a leader of the current term. The Raft paper describes cheaper ways to the same guarantee, *ReadIndex* (confirm leadership with one round of heartbeats) and *leases* (assume leadership for a bounded time, which relies on clocks).

## A partition, from the outside

The test can cut a node off: a control datagram tells nodes to ignore messages from given peers. The integration test cuts off the leader and checks each step:

```text
ok:   the majority side elects its own leader
ok:   the cut-off leader cannot commit a write
ok:   the majority side accepts writes
ok:   after healing, the old leader follows and the logs agree
ok:   the cut-off leader's write was replaced
```

The cut-off leader still believes it leads, and accepts a write into its log. It cannot reach a majority, so the write is never committed and the client gets no answer. When the partition heals, the old leader hears the higher term, steps down, and its uncommitted entry is replaced by the new leader's, exactly as in chapter 4.

## Exactly once

A client that gets no answer and retries may cause its command to run twice: the first attempt may have been committed after all. For `set`, that does no harm. For a command like "add 10 to x" it would. Real systems give each client a session and number its requests, and the state machine remembers the last request number from each session to ignore repeats.
