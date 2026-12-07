# Raft in C

`raftd`, an implementation of the Raft consensus algorithm built from scratch, serving a replicated key-value store. Nodes elect a leader with randomized timeouts and votes restricted to up-to-date logs; the leader replicates its log with AppendEntries, repairs followers that diverged, and commits entries stored on a majority (only those of its own term, as Raft requires). Terms, votes, and logs are saved atomically before any message depends on them. It is an educational implementation, not meant for production use.

```text
$ raftd 0 /tmp/raft 7000 7001 7002 &   (and nodes 1 and 2)
a client sends "Cset color blue" to any node: a follower answers "redirect 1",
the leader answers "ok" once the command is committed and applied
```

## Architecture Overview

```text
          +-------------------------------------------------------------+
          | raftd (src/main.c)                                          |
 UDP  --> |  'R' msg_t  ---> raft_receive ---+                          |
          |  'C' client ---> raft_propose  --+--> raft_t (src/raft.c)   |
          |  20 ms tick ---> raft_tick ------+     pure: no clock, no I/O|
          |                                         |                   |
          |  flush():  1. persist_needed? storage_save (src/storage.c)  |
          |            2. send the outbox over UDP                      |
          |            3. apply committed entries to kv (src/kv.c),     |
          |               answer waiting clients                        |
          +-------------------------------------------------------------+
```

- **`src/raft.c`**: the algorithm as a state machine: follower, candidate, and leader; RequestVote and AppendEntries with their replies; the commit rule. Time comes in as ticks, messages come in as calls and go out through an outbox, and changes to durable state are flagged.
- **`src/storage.c`**: term, vote, and log in one file, replaced atomically (write, `fsync`, rename).
- **`src/kv.c`**: the replicated state machine: `set` and `get`.
- **`src/main.c`**: one node: a UDP socket, a 20 ms tick, persist-before-send, client requests with redirects, and a test hook that simulates partitions.

## Memory Layout

```text
raft_t (one node)
+--------------------------------------------+
| id, n                                      |
| term, voted_for         persistent: saved  |
| log -> [entry 1][entry 2] ... [entry len]  |   heap array, doubled when full
|         { u64 term | char cmd[64] }        |
| persist_needed                             |
+--------------------------------------------+
| role, leader, commit    volatile: rebuilt  |
| next[9], match[9]       leader's view of each follower
| votes[9]                candidate's tally  |
| elapsed, timeout, rng   election timer     |
| outbox -> [msg_t][msg_t]...                |   emptied by the caller after each call
+--------------------------------------------+

msg_t (one datagram after a 1-byte tag, about 1.2 KB):
| type | from | to | term | last_index last_term | granted |
| prev_index prev_term commit count entries[16] | success match |

node0.state:  "RAFTLOG1" | u64 term | i32 voted_for | u64 count | count x entry_t
```

## How it Works

1. **Followers** wait 10 to 19 ticks (random) for a leader; then they become **candidates**: new term, vote for themselves, ask the others.
2. A node votes once per term, and only for a candidate whose log is at least as up to date as its own. A majority makes a **leader**, which appends a no-op entry of its term.
3. The leader sends **AppendEntries** every 3 ticks: entries after `prev_index`, if the follower has `prev_index` with `prev_term`; otherwise the follower says no, and the leader backs up.
4. Followers drop conflicting entries and append the leader's. The leader commits the highest entry of its own term stored on a majority; followers learn the commit index from it.
5. Every node applies committed entries in order to its key-value store. Any message with a higher term turns its receiver into a follower.

## Building and Testing

Requires a C11 compiler, `make`, and Python 3 for the integration tests.

```bash
make build                 # ./raftd
make test                  # five nodes in a simulated network, 20 random scenarios
make integration-test      # three raftd processes: elections, crashes, a partition, restarts
make check                 # format-check, cppcheck, docs-check, unit and integration tests
make sanitize              # everything under ASan and UBSan
make valgrind              # everything under valgrind
make docker-check          # check and sanitize inside the Dockerfile's image
```

Formatting uses clang-format 18.1.8 (`pipx install clang-format==18.1.8`), the version CI pins.

## Documentation

The guide in [docs/](docs/README.md) explains the code chapter by chapter:

1. [Consensus](docs/01_consensus.md)
2. [A State Machine Without I/O](docs/02_a_state_machine_without_io.md)
3. [Leader Election](docs/03_leader_election.md)
4. [Log Replication](docs/04_log_replication.md)
5. [Committing](docs/05_committing.md)
6. [Persistence](docs/06_persistence.md)
7. [The Server and Its Clients](docs/07_the_server_and_clients.md)
8. [Testing](docs/08_testing.md)

## Limitations

No snapshots (the log grows forever and is rewritten whole on every save), no membership changes, no pre-vote, reads go through the log, no client sessions (a retried command may run twice), messages are raw structs (all nodes must be the same build on the same kind of machine), and nodes are on one host.

## License

MIT. See [LICENSE](LICENSE).
