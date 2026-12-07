# Chapter 03: Leader Election

## Waiting for a leader

A follower expects to hear from a leader regularly, because a leader sends AppendEntries to every follower at least every three ticks, as a heartbeat if there is nothing to copy. If a follower hears nothing for its *election timeout*, it assumes the leader has failed and starts an election:

```c
void raft_tick(raft_t *r)
{
    r->elapsed++;
    if (r->role == LEADER) {
        if (r->elapsed >= HEARTBEAT) {
            broadcast_append(r);
        }
    } else if (r->elapsed >= r->timeout) {
        start_election(r);
    }
}
```

The timeout is random, between 10 and 19 ticks, drawn again every time a follower starts waiting:

```c
/* Each wait for a leader gets a fresh random timeout, so that after a
 * leader fails, one follower usually times out well before the others and
 * wins the election before anyone else starts one. */
static void reset_timeout(raft_t *r)
{
    r->elapsed = 0;
    r->timeout = ELECTION_MIN + (int)(next_random(r) % (ELECTION_MAX - ELECTION_MIN));
}
```

The randomness is what makes elections work in practice. If every follower waited exactly the same time, they would all start elections at once, split the votes, time out together, and do it again, forever. With random timeouts, one usually starts first and has won before the others wake up.

## Asking for votes

A candidate starts a new term, votes for itself, and asks everyone else:

```c
static void start_election(raft_t *r)
{
    r->role = CANDIDATE;
    r->term++;
    r->voted_for = r->id;
    r->persist_needed = true;
    r->leader = -1;
    memset(r->votes, 0, sizeof(r->votes));
    r->votes[r->id] = true;
    reset_timeout(r);
    if (majority(r) == 1) {
        become_leader(r);
        return;
    }
    for (int i = 0; i < r->n; i++) {
        if (i != r->id) {
            msg_t m;
            memset(&m, 0, sizeof(m));
            m.type = MSG_VOTE;
            m.to = i;
            m.last_index = r->log_len;
            m.last_term = last_term(r);
            send(r, &m);
        }
    }
}
```

The request carries the index and term of the candidate's last log entry, for the check that follows.

## Granting a vote

A node grants its vote if three things hold: the request is for its current term, it has not voted for anyone else in this term, and the candidate's log is at least as up to date as its own:

```c
static void on_vote(raft_t *r, const msg_t *m)
{
    msg_t reply;
    memset(&reply, 0, sizeof(reply));
    reply.type = MSG_VOTE_REPLY;
    reply.to = m->from;
    if (m->term == r->term && (r->voted_for == -1 || r->voted_for == m->from) &&
        up_to_date(r, m->last_index, m->last_term)) {
        r->voted_for = m->from;
        r->persist_needed = true;
        reset_timeout(r); /* give the candidate time to win */
        reply.granted = 1;
    }
    send(r, &reply);
}
```

One vote per term per node means at most one candidate can collect a majority in a term: two majorities would share a node, which would have voted twice. That is Raft's *election safety*, and the vote must be saved before it is sent, or a restart could undo it.

The up-to-date check is what makes a leader trustworthy:

```c
/* A candidate's log is at least as up to date as ours if its last entry
 * has a later term, or the same term and an index at least as high. Only
 * such a candidate gets our vote, which guarantees that a new leader holds
 * every committed entry. */
static bool up_to_date(const raft_t *r, uint64_t index, uint64_t term)
{
    return term > last_term(r) || (term == last_term(r) && index >= r->log_len);
}
```

A committed entry is on a majority of nodes. A candidate needs a majority of votes, so at least one voter holds every committed entry, and that voter refuses a candidate whose log is behind its own. So a node missing a committed entry can never win, and every leader holds every committed entry. Raft calls this *leader completeness*; it is why a leader never has to fetch entries from anyone, only send them.

## Winning, and losing

Votes are counted as replies arrive, and a majority makes the candidate leader:

```c
static void on_vote_reply(raft_t *r, const msg_t *m)
{
    if (r->role != CANDIDATE || m->term != r->term || !m->granted) {
        return;
    }
    r->votes[m->from] = true;
    int count = 0;
    for (int i = 0; i < r->n; i++) {
        count += r->votes[i] ? 1 : 0;
    }
    if (count >= majority(r)) {
        become_leader(r);
    }
}
```

A candidate can also lose: if it receives AppendEntries from a leader of its own term (someone else won), or any message with a higher term, it becomes a follower. If nobody wins, the timeout runs out again and a new election starts in the next term.

Any message with a higher term demotes its receiver, before the message is even looked at:

```c
/* A higher term anywhere means this node is out of date: whatever it was,
 * it becomes a follower in that term, with no vote cast yet. */
static void become_follower(raft_t *r, uint64_t term, int leader)
{
    if (term > r->term) {
        r->term = term;
        r->voted_for = -1;
        r->persist_needed = true;
    }
    r->role = FOLLOWER;
    r->leader = leader;
    reset_timeout(r);
}
```

## What can go wrong

A node cut off from the others keeps timing out and starting elections, incrementing its term each time. When it reconnects, its high term forces the current leader to step down, causing an election the cluster did not need. Raft's *pre-vote* extension fixes this: a node first asks whether it *would* win, without incrementing its term, and starts a real election only if a majority says yes. `raftd` does not implement it.
