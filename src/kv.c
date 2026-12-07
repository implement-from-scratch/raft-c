#include "kv.h"

#include "raft.h"

#include <stdio.h>
#include <string.h>

static int find(const kv_t *kv, const char *key)
{
    for (int i = 0; i < kv->count; i++) {
        if (strcmp(kv->keys[i], key) == 0) {
            return i;
        }
    }
    return -1;
}

int kv_valid(const char *cmd)
{
    char key[KV_KEY + 1];
    char value[KV_VALUE + 1];
    char extra;
    if (strlen(cmd) >= CMD_MAX) {
        return 0;
    }
    if (sscanf(cmd, "set %32s %32s %c", key, value, &extra) == 2) {
        return strlen(key) < KV_KEY && strlen(value) < KV_VALUE;
    }
    if (sscanf(cmd, "get %32s %c", key, &extra) == 1) {
        return strlen(key) < KV_KEY;
    }
    return 0;
}

void kv_apply(kv_t *kv, const char *cmd, char *out, size_t len)
{
    char key[KV_KEY + 1];
    char value[KV_VALUE + 1];
    out[0] = '\0';
    if (sscanf(cmd, "set %32s %32s", key, value) == 2 && strlen(key) < KV_KEY &&
        strlen(value) < KV_VALUE) {
        int i = find(kv, key);
        if (i < 0 && kv->count < KV_MAX) {
            i = kv->count++;
            snprintf(kv->keys[i], KV_KEY, "%.*s", KV_KEY - 1, key);
        }
        if (i >= 0) {
            snprintf(kv->values[i], KV_VALUE, "%.*s", KV_VALUE - 1, value);
            snprintf(out, len, "ok");
        } else {
            snprintf(out, len, "full");
        }
    } else if (sscanf(cmd, "get %32s", key) == 1) {
        int i = find(kv, key);
        snprintf(out, len, "%s", i >= 0 ? kv->values[i] : "(nil)");
    }
}
