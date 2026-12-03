/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef FASTPATH_H
#define FASTPATH_H

#include "server.h"
#include "queues.h"

#define IO_BATCH_MAX 64

#define FP_ACTIVE 0   /* read by IO threads, commands flow through batches */
#define FP_LEAVING 1  /* stopped reading; main takes it back after the reply phase */
#define FP_CLOSING 2  /* stopped reading; main frees it after the reply phase */
#define FP_DETACHED 3 /* main owns it again */

/* Separately allocated fast-path state of one connection: identity and lifecycle. Main reads it while
 * executing an entry so it never touches the client itself; never place connection, socket, parser,
 * query buffer or output state here. */
typedef struct ClientControl {
    uint64_t client_id; /* Immutable: the connection's stable client id, set once at init. */
    uint8_t lifecycle;  /* Single source of truth: FP_ACTIVE/LEAVING/CLOSING/DETACHED. */
    uint8_t closing;    /* Set by main: freeClient asked to close it; its entries are skipped and its replies dropped. */
} ClientControl;

/* Produced by an IO thread in the read phase, executed by main in the write phase, replied by the same IO thread. */
typedef struct cmdEntry {
    client *c;              /* Owning client: valid until the reply phase of the iteration that produced the entry. Main never dereferences it. */
    ClientControl *control; /* c->control, which main reads instead of the client. */
    robj **argv;
    size_t argv_len_sum;
    unsigned long long input_bytes;
    struct serverCommand *cmd;
    serverDb *db;
    char *reply_big;
    int argc;
    int argv_len;
    int slot;
    int read_flags;
    uint32_t reply_off;
    uint32_t reply_len;
    uint32_t reply_big_len;
    uint8_t resp;
    uint8_t requeued;      /* Main did not execute it; the IO thread hands it back for the main path. */
    uint8_t readonly;      /* The client sent READONLY: a cluster replica serves its reads. */
    uint8_t obuf_close;    /* A write lane found its reply past the output buffer limit; main closes the client. */
    CommandOrigin origin;  /* Written by the IO thread with the entry; main reads it only to attribute events. */
    char *reply_base;      /* Reply bytes are at reply_base + reply_off; NULL means the batch arena. */
    struct laneProp *prop; /* Propagation a write lane captured as ops; main replays it in T order. */
    uint32_t frames_off;   /* Replication frames a write lane formatted for it, in that lane's buffer. */
    uint32_t frames_len;
    int32_t lane;          /* Write lane, or -1: executed by main alone (a barrier, or lanes off). */
    int32_t shard;         /* Keyspace hashtable index of every key of a lane entry. */
    uint32_t seg;          /* Barriers this IO thread harvested before this entry, in this iteration. */
    uint8_t frames_wrap;   /* The frames go out inside MULTI/EXEC. */
    uint8_t part;          /* One lane's share of a split entry, not an entry of a batch. */
    uint8_t part_extra;    /* A part after the first: the command is counted once, by the first. */
    uint8_t has_xadd_maxlen; /* This entry carries MAXLEN ~ <bound> followed by an auto ID; the bound is the batch's. */
    struct fpSplit *split; /* Keys on several lanes: the parts the lanes run, assembled at delivery. */
} cmdEntry;

typedef struct cmdBatch {
    int count;
    int io_tid;
    /* Command generation the batch's XADD hints were parsed under. One field for the whole batch: a
     * batch is filled in one read phase and never spans two, and main bumps the generation only while
     * executing a command, which is the write phase. */
    uint64_t xadd_cmd_gen;
    char *arena;
    size_t arena_cap;
    size_t arena_used;    /* main writes this per executed command while a STREAM worker reads the arena. */
    size_t arena_spilled; /* main: reply bytes that did not fit the arena; sizes the arena when recycled. */
    /* The MAXLEN bound of each entry whose has_xadd_maxlen is set, by entry index. Beside the entries
     * rather than in them, so a command that carries no hint pays no bytes in the array main walks. */
    long long xadd_maxlen[IO_BATCH_MAX];
    /* executed and delivered are the streaming hand-off and sit on their own cache line, away from
     * arena_used: a worker spins on executed (and reads delivered) while main advances arena_used per
     * command, so sharing a line would bounce it to main on every reply byte. */
    _Alignas(CACHE_LINE_SIZE) _Atomic(int) executed;    /* entries main has finished executing; published release at client-run boundaries. */
    int delivered;                                      /* worker-owned: entries this thread has already written in STREAM/REPLY. */
    _Alignas(CACHE_LINE_SIZE) cmdEntry e[IO_BATCH_MAX]; /* own line so the first entries never share the polled line. */
} cmdBatch;

int fastpathEligible(client *c);
int fastpathMayJoinLater(client *c);
int fastpathAttach(client *c);
int fastpathReadmitAuthenticated(client *c);
void fastpathRetryAofReadmits(void);
int fastpathExecutorOutputLimitReached(client *ec);
/* acl-offload: a reading thread brackets its rule-set reads; main waits them out after an ACL change. */
void fastpathAdmitReadBegin(void);
void fastpathAdmitReadEnd(void);
void fastpathAdmissionQuiesce(void);
uint32_t testOnlyFastpathAdmitSeq(int tid);
void fastpathRequestDetach(client *c);
int fastpathDetachConsumed(client *c);
void fastpathHandoffDone(client *c, int closing);
size_t fastpathClientCount(void);
void fastpathInfo(sds *info);
int fastpathTakeXaddMaxlen(client *c, long long *maxlen);

/* Allocate and initialize the connection's ClientControl once, on first crossing-capable admission; a
 * no-op if it already has one. Reclaimed only by fastpathControlReclaim at free. */
int fastpathControlEnsure(client *c);
/* The single final reclaimer: free the connection's ClientControl at client teardown. */
void fastpathControlReclaim(client *c);

void fastpathInitThread(int tid);
void fastpathFreeThread(int tid);

/* Staged loop (driven by staged_loop.c). */
int fastpathStagedOn(void);
void fastpathStagedSet(int on);
void fastpathStagedSetDepth(int depth);
void fastpathStagedReadPhase(int tid);
int fastpathStagedExecute(void);
int fastpathStagedExecuteStreaming(void);
int fastpathStagedRepliesPending(void);
void fastpathStagedDeferReplies(void);
int fastpathStagedRepliesDeferred(void);
void fastpathStagedDeferredDelivered(void);
int fastpathStagedHandoffsPending(void);
void fastpathStagedReplyPhase(int tid);
void fastpathStagedStreamPhase(int tid);
void fastpathStagedStreamBegin(void);
void fastpathStagedStreamAbort(void);
int fastpathStagedStreamBatchCount(void);
void fastpathStagedFinish(void);
void fastpathStagedReleaseAll(void);
void fastpathStagedAdoptClients(void);

/* Parallel write phase. */
#define FP_MAX_LANES 64 /* write lanes; more IO threads than this leave the rest idle in the write phase */

/* Who asks whether a primary's work may run on lanes now. A replica's stream: fastpathStreamParallelAllowed. */
enum {
    FP_PAR_CLIENTS,
    FP_PAR_MAINT,
    FP_PAR_COUNT
};
/* Why it may not: the first condition that failed. */
enum {
    FP_VETO_NONE,
    FP_VETO_OFF,
    FP_VETO_NOT_STAGED,
    FP_VETO_UNSPLIT,
    FP_VETO_SLOT_MIGRATING,
    FP_VETO_ROLE,
    FP_VETO_LOADING,
    FP_VETO_PAUSED,
    FP_VETO_MONITOR,
    FP_VETO_TRACKING,
    FP_VETO_KEYSPACE_EVENTS,
    FP_VETO_MODULE,
    FP_VETO_FORKLESS_SAVE,
    FP_VETO_THROTTLE,
    FP_VETO_MAXMEMORY,
    FP_VETO_HOTKEYS,
    FP_VETO_KEY_DICTS,
    FP_VETO_DISK_ERROR,
    FP_VETO_MIN_REPLICAS,
    FP_VETO_COUNT
};
/* Main: FP_VETO_NONE when role's work may run on lanes now, else the reason it may not. */
int fastpathParallelVeto(int role);
/* The reason the last ask for role returned, and its INFO name. */
int fastpathLastParallelVeto(int role);
const char *fastpathParallelVetoName(int veto);
/* Main, before the read phase: decide whether this iteration's entries are sorted into write lanes. */
void fastpathStagedPrepareLanes(void);
/* Main, after the read phase: the write phase will run lane phases on the IO threads. */
int fastpathStagedLanesWillRun(void);
/* Test only: sort the next read phase's entries into nlanes lanes, as fastpathStagedPrepareLanes does
 * with that many lane threads (0 turns the lanes off). */
void testOnlyFastpathSetLanes(int nlanes);
/* Thread tid (0 = main): run its lane of the current write segment. */
void fastpathStagedWriteLane(int tid);

/* Replica: the primary's stream on the write lanes (repl_apply.c). */
/* Main: nothing outside a lane's own hashtables would observe or order the stream's writes, held or
 * planned. */
int fastpathStreamParallelAllowed(void);
/* Main: as fastpathStreamParallelAllowed, and the stream may be planned onto the write lanes. */
int fastpathStreamLanesAllowed(void);
/* IO thread, read phase: the keyspace hashtable of every key the command declares, or -1 when it has
 * none, they are in several, or a client is blocked on or watches one. */
int fastpathKeysShard(serverDb *db, struct serverCommand *cmd, robj **argv, int argc, int slot);
/* Main, before an APPLY phase of the stream on lanes [0, nlanes). */
void fastpathStreamLanesPrepare(int nlanes, int main_lane);
/* Lane thread, APPLY phase: enter the lane, apply commands of the stream on it, leave. */
void fastpathStreamLaneEnter(int lane);
void fastpathStreamLaneCall(int lane, serverDb *db, struct serverCommand *cmd, robj **argv, int argc, int argv_len, size_t argv_len_sum, unsigned long long input_bytes, int shard, uint64_t pos);
void fastpathStreamLaneLeave(void);
/* Main, after an APPLY phase of the stream: fold what lanes [0, nlanes) accumulated. */
void fastpathStreamLanesMerge(int nlanes);

#endif
