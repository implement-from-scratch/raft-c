#ifndef KV_H
#define KV_H

#include <stddef.h>

/*
 * The replicated state machine: a small key-value store. Every node applies
 * the same committed commands in the same order, so every node's store
 * holds the same data:
 *
 *   "set KEY VALUE"  ->  "ok"
 *   "get KEY"        ->  the value, or "(nil)"
 *   ""               ->  nothing (a new leader's no-op entry)
 */

#define KV_MAX 1024
#define KV_KEY 32
#define KV_VALUE 32

typedef struct {
    char keys[KV_MAX][KV_KEY];
    char values[KV_MAX][KV_VALUE];
    int count;
} kv_t;

/* Applies one command and writes its result into out. */
void kv_apply(kv_t *kv, const char *cmd, char *out, size_t len);

/* Whether a client's command is well formed and fits in a log entry. */
int kv_valid(const char *cmd);

#endif /* KV_H */
