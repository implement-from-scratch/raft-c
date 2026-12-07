# raft-c Documentation

This guide builds `raftd`, an implementation of the Raft consensus algorithm with a replicated key-value store: leader election, log replication, commitment, persistence, and a UDP server, with the algorithm written as a pure state machine so that a simulation can test it under random failures. Read the chapters in order; each one explains one part of the code and names the file it lives in.

## Part 1: The Problem

1. [Consensus](./01_consensus.md): replicated state machines, majorities, leaders, and terms.
2. [A State Machine Without I/O](./02_a_state_machine_without_io.md): the design of the core, its state, its messages, and the caller's duties (`include/raft.h`).

## Part 2: The Algorithm

3. [Leader Election](./03_leader_election.md): timeouts, votes, and why a leader holds every committed entry (`src/raft.c`).
4. [Log Replication](./04_log_replication.md): AppendEntries, the consistency check, and repairing followers (`src/raft.c`).
5. [Committing](./05_committing.md): the commit rule, Figure 8, and safety (`src/raft.c`).

## Part 3: A Server

6. [Persistence](./06_persistence.md): what must survive a crash, and saving it atomically (`src/storage.c`).
7. [The Server and Its Clients](./07_the_server_and_clients.md): UDP, redirects, reads through the log, partitions (`src/main.c`, `src/kv.c`).

## Part 4: Proving It Works

8. [Testing](./08_testing.md): a simulated network with crashes and partitions, and real processes (`tests/`).
