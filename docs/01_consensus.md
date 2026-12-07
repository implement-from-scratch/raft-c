# Chapter 01: Consensus

One server holding data is simple and fragile: when it fails, the data is unavailable, perhaps lost. Several servers holding copies survive a failure, but only if the copies stay the same, and keeping them the same is hard. Messages between servers are delayed, lost, and reordered; servers crash and come back; the network splits so that some servers cannot reach others. Through all of it, the copies must never disagree about what has happened.

Getting a group of machines to agree on a value despite such failures is the problem of *consensus*. Raft (Diego Ongaro and John Ousterhout, 2014) solves it, and was designed above all to be understandable, after two decades in which Paxos, the classic algorithm, was known mostly for being hard to get right. etcd (which stores Kubernetes' state), Consul, CockroachDB, and TiKV all run Raft.

## Replicated state machines

Raft does not replicate data. It replicates a *log of commands*, and every server applies the commands in log order to a deterministic state machine:

```text
client: "set x 3"
            |
            v
   +------------------+   +------------------+   +------------------+
   | log: 1 2 3 4 5   |   | log: 1 2 3 4 5   |   | log: 1 2 3 4     |
   |      | | | | |   |   |      | | | | |   |   |      | | | |     |
   |      v v v v v   |   |      v v v v v   |   |      v v v v     |
   | state machine    |   | state machine    |   | state machine    |
   | (x = 3, y = 7)   |   | (x = 3, y = 7)   |   | (y = 7)          |
   +------------------+   +------------------+   +------------------+
        node 0                 node 1               node 2, behind
```

If every log holds the same commands in the same order, every state machine reaches the same state. So the whole problem reduces to agreeing on the log. A node may be behind (node 2 above), but it must never hold a different command at an index another node has applied.

## Majorities

Raft's central idea is the majority. An entry is *committed*, safe to apply, once a majority of the nodes have stored it. Any two majorities of the same cluster overlap in at least one node, so any later majority, including the one that elects the next leader, includes a node that knows about the entry. With 3 nodes, any 2 can make progress; with 5, any 3. A cluster of `2f + 1` nodes survives `f` failures, and a minority cut off by a partition can do nothing at all, which is exactly what keeps it from contradicting the majority.

## Leaders and terms

At any moment, at most one node is the *leader*. Clients send commands to it; it appends them to its log and copies them to the others. The others are *followers*, which do what the leader says, and between leaders some nodes may be *candidates*, asking to be elected.

Time is divided into *terms*, numbered 1, 2, 3, and so on. Each term begins with an election, and has at most one leader. Every message carries its sender's term, and a node that sees a higher term than its own learns that it is out of date: whatever it was, it becomes a follower in that term. This one rule is how a deposed leader that missed an election finds out.

## This guide's program

`raftd` runs one node of a cluster and serves a replicated key-value store. Three nodes on one machine, from the integration test's log in CI:

```text
id 0 role follower term 8 leader 1 commit 51 applied 51 log 52
id 1 role leader term 8 leader 1 commit 52 applied 52 log 52
id 2 role follower term 8 leader 1 commit 52 applied 52 log 52
```

The leader has committed entry 52; node 0 has received it but not yet heard that it is committed, which it will learn with the next message from the leader. The term is 8 because the test killed leaders, restarted nodes, and partitioned the network before it took this picture.

The code is about 950 lines:

| File | What it does |
|------|--------------|
| `src/raft.c` | The algorithm: elections, replication, commitment |
| `src/storage.c` | Saving and loading the term, vote, and log |
| `src/kv.c` | The state machine: `set` and `get` |
| `src/main.c` | `raftd`: UDP, timing, clients |
