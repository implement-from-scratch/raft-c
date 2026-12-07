# Chapter 05: Committing

An entry is committed once it is stored on a majority of nodes, and from then on Raft guarantees it will never be lost or replaced. The leader decides when that point is reached, from what followers report in `match`, and tells the followers through the `commit` field of its next AppendEntries.

## The rule

```c
/*
 * The leader commits entry N once a majority holds it, but only an entry
 * of its own term: an older entry on a majority can still be overwritten
 * by a later leader (Figure 8 of the Raft paper). Older entries become
 * committed along with the first entry of the current term after them.
 */
static void advance_commit(raft_t *r)
{
    for (uint64_t n = r->log_len; n > r->commit && term_at(r, n) == r->term; n--) {
        int count = 0;
        for (int i = 0; i < r->n; i++) {
            count += r->match[i] >= n ? 1 : 0;
        }
        if (count >= majority(r)) {
            r->commit = n;
            return;
        }
    }
}
```

The loop looks for the highest index stored on a majority, but it stops at the first entry of an older term. That restriction is the subtlest point of Raft.

## Why only the current term

Counting replicas is not enough for entries from earlier terms. The Raft paper's Figure 8 shows how, with five nodes:

```text
term 2: S1 leads, appends entry X at index 2, copies it to S2, crashes
term 3: S5 wins (votes from S3, S4, itself), appends Y at index 2, crashes
term 4: S1 restarts, wins, copies X to S3: X is now on S1, S2, S3, a majority
        S1 crashes before committing anything of its own
term 5: S5 can win again: its last entry (Y, term 3) is newer than X (term 2),
        so S2, S3, S4 vote for it; it overwrites X everywhere with Y
```

X was on a majority and was still replaced. So a leader may not commit an entry from an earlier term by counting replicas. It commits entries of its own term that way, and the earlier entries before them become committed along with them, because log matching guarantees everything before a committed entry is identical on every node that holds it.

That is why a new leader appends an empty entry immediately. Without it, a leader that receives no new commands would have no entry of its own term, and could never commit the entries left by its predecessors, including ones clients are waiting for.

## Followers

A follower learns the commit index from the leader and adopts it, but never past what it has itself received and checked in that message:

```c
    uint64_t last_new = m->prev_index + m->count;
    if (m->commit > r->commit) {
        r->commit = m->commit < last_new ? m->commit : last_new;
    }
```

## Safety, all together

The properties the earlier chapters established combine into the one that matters to users, *state machine safety*: no two nodes ever apply different commands at the same index.

- Election safety: at most one leader per term.
- Leader append-only: a leader never changes or deletes its own entries.
- Log matching: same index and term means identical logs up to there.
- Leader completeness: every leader holds every committed entry.

The test checks the first and last directly. Every time any node applies an entry, the test compares it with what any other node applied at that index, across crashes, restarts, partitions, and 20 random scenarios:

```text
seed 2654435761: 85 proposals, log of 88 entries on every node, final term 40
seed 1013904226: 82 proposals, log of 89 entries on every node, final term 92
...
raft tests passed
```
