# Source

| File | What it does |
| :--- | :--- |
| `raft.c` | the Raft algorithm, with no I/O |
| `storage.c` | saving and loading term, vote, and log |
| `kv.c` | the replicated key-value store |
| `main.c` | `raftd`: UDP, ticks, clients |
