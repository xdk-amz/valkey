/* Copyright Valkey Contributors. SPDX-License-Identifier: BSD-3-Clause */
#ifndef VALKEY_INTERNSET_H
#define VALKEY_INTERNSET_H

#include "server.h"

/* Only the keyspace owner mutates the directory. A detached set can be
 * handed back from lazyfree without resolving any IDs on the worker. */
#define INTERN_MEMBER_MAX 64
void internSetWrap(robj *o);
/* Positive for more work, zero on completion, negative while waiting for BIO. */
int internIdSetWalk(robj *o, hashtableWalk *walk);
void internIdSetWalkCancel(void);
int internIdSetAdd(robj *o, char *str, size_t len, int is_sds);
int internIdSetRemove(robj *o, char *str, size_t len, int is_sds);
int internIdSetContains(robj *o, char *str, size_t len, int is_sds);
hashtable *internIdSetPrivateTable(const robj *o);
hashtable *internIdSetDefragTables(robj *o, void *(*move)(void *));
size_t internIdSetSize(const robj *o);
size_t internIdSetMemUsage(const robj *o, size_t samples);
void internIdSetFree(robj *o);
size_t internIdSetLive(void);
bool internIdSetPending(void);
void internIdSetDrain(void);
sds internIdSetInfo(sds info);
struct internInfo;
void internIdSetStats(struct internInfo *info);

typedef struct {
    setTypeIterator *source_iter;
    bool source_done;
    uint64_t prefix;
    const void *leaf;
    unsigned pos;
    hashtableIterator *private_iter;
} internIdIterator;
int internIdNext(const robj *o, internIdIterator *it, char **str, size_t *len, int64_t *num);
void internIdRandom(robj *o, char **str, size_t *len, int64_t *num);
uint64_t internIdScan(robj *o, uint64_t cursor, hashtableScanFunction fn, void *ctx);
int setTypeAddNative(robj *set, char *str, size_t len, int64_t llval, int str_is_sds, bool share);
__attribute__((cold, noinline)) int internSetAdd(robj *set, char *str, size_t len, int64_t llval, int str_is_sds);
__attribute__((cold, noinline)) int internSetAddArgs(robj *set, robj **argv, int argc);

__attribute__((cold, noinline)) void internSetCopyMembers(hashtable *ht, setTypeIterator *si);

#endif
