# Chapter 08: Testing

```bash
make test               # the simulation: safety under random failures
make integration-test   # three raftd processes over UDP
make sanitize           # both under ASan and UBSan
make valgrind           # both under valgrind
```

## The simulation

`tests/test_raft.c` runs five `raft_t` nodes in one process with a simulated network, and checks Raft's safety properties after every single event:

```c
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
```

The simulation follows the caller's duties exactly: after any call into a node, it copies the persistent state if asked (that copy is all a crashed node keeps), then puts the outbox on the network with a random delay of 1 to 5 ticks:

```c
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
```

A crash frees the node; a restart makes a new one from the saved copy, with a fresh state machine that must replay the log. Between them, the chaos test changes the world at random: proposals at whichever node leads, crashes, restarts, a network split into two random groups, healing. Ten percent of messages are lost throughout.

Election safety is checked by remembering the leader of every term. State machine safety is checked by remembering every applied command by index: whenever any node applies index `i`, its command must equal what anyone else applied at `i`. At the end, failures stop, every node restarts, and the cluster must elect one leader and commit a new command on every node. Twenty seeds, from CI:

```text
seed 2654435761: 85 proposals, log of 88 entries on every node, final term 40
seed 1013904226: 82 proposals, log of 89 entries on every node, final term 92
seed 3668339987: 75 proposals, log of 83 entries on every node, final term 58
...
seed 1549107668: 97 proposals, log of 102 entries on every node, final term 115
```

Terms in the hundreds show how often leadership changed. A log holds the no-op entries of the leaders whose entries survived as well as the proposals; a proposal made at a leader about to be deposed may have been replaced.

## Real processes

`tests/integration.py` starts three `raftd` processes and talks to them over UDP like a client, following redirects and retrying. It checks an election, 20 writes and reads, convergence of all logs, the leader killed with `SIGKILL` and a new one elected in a later term, the killed node restarted and caught up, a partition (as in chapter 7), and finally a restart of every node with the data intact.

One lesson from writing it: the first version killed "the leader" it had found at the start of the test. Under the load of a CI machine running sanitizers, the cluster sometimes held another election in between, so the node killed was a follower, and the test's expectations were wrong. The test now asks for the current leader just before killing it. Timing assumptions in tests of distributed systems are bugs waiting to happen; the simulation avoids them by owning time.

## Where to go from here

- **Snapshots and log compaction**: periodically save the state machine and discard the log before it, and send the snapshot to followers too far behind (InstallSnapshot).
- **Membership changes**: adding and removing nodes safely, with joint consensus or one node at a time.
- **Pre-vote**, so that a node returning from a partition does not depose a healthy leader.
- **ReadIndex or leases**, for reads without a log entry.
- **Client sessions**, for exactly-once commands.
