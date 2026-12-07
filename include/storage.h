#ifndef STORAGE_H
#define STORAGE_H

#include "raft.h"

/*
 * A node's persistent state in one file: the current term, the vote cast
 * in it, and the log.
 *
 *   "RAFTLOG1" | u64 term | i32 voted_for | u64 count | count x entry_t
 *
 * Saving writes a new file beside the old one, flushes it to disk, and
 * renames it over the old one. A crash at any moment leaves either the old
 * file or the new one, never half of each.
 */

/* Writes r's persistent state. Returns 0 or -1. */
int storage_save(const char *path, const raft_t *r);

/* Loads it into r (raft_restore). Returns 1 if there was a file, 0 if
 * not (a new node), -1 if it is unreadable. */
int storage_load(const char *path, raft_t *r);

#endif /* STORAGE_H */
