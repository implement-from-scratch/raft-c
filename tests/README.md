# Tests

- `test_raft.c`: five nodes in a simulated network with delays, losses, crashes, restarts, and partitions; checks election safety, state machine safety, and log matching after every event, over 20 random seeds.
- `integration.py` (run by `integration.sh`): three `raftd` processes over UDP: an election, writes and reads, killing the leader, a restart that catches up, a partition, and a restart of every node.

```bash
make test
make integration-test
```
