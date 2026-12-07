/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#ifndef STAGED_LOOP_H
#define STAGED_LOOP_H

/* Staged main event loop for the IO-thread fast path.
 *
 * With io-threads-fast-path on (and io-threads-strict-offload, io-threads >= 2), one main iteration
 * runs collect (beforeSleep, poll) -> read -> write -> AOF write -> reply -> crons -> maint, and IO
 * threads work only inside the phases main opens: read, STREAM, reply, DRAIN, and the lanes of write,
 * APPLY and MAINT. Otherwise the loop is stock ae. Non-epoll builds are always stock.
 *
 * Invariants:
 * - IO threads touch the keyspace only in the read phase and in lane phases, where each thread
 *   touches only its own tables. The barrier between phases is the only synchronization.
 * - Within one iteration exactly one IO thread reads a fast-path client, owns its batch entries and
 *   writes their replies, so a client's replies stay in order. Main touches the client itself only
 *   at a handoff, between phases.
 * - A client's leading GETs run in the read phase; its first other command and everything behind it
 *   run on main in the write phase, so a read never overtakes an earlier write of the same client.
 * - A fast-path client is freed only after main took it back following the reply phase of every
 *   iteration that produced entries for it. */

#include "fastpath_no_epoll.h"
#include <stdint.h>

#define STAGED_MAX_DEPTH 2 /* outer iteration, plus one nested iteration from processEventsWhileBlocked */

/* Phase ids opened on the staged barrier. */
#define STAGED_PHASE_READ 1
#define STAGED_PHASE_REPLY 2
#define STAGED_PHASE_SYNC 3   /* workers leave the staged loop and recheck their enrollment */
#define STAGED_PHASE_DRAIN 4  /* workers only drain their job inboxes */
#define STAGED_PHASE_APPLY 5  /* workers apply their lane of held replicated writes */
#define STAGED_PHASE_MAINT 6  /* workers run their lane of due table maintenance (rehash, resize, expire) */
#define STAGED_PHASE_STREAM 7 /* workers deliver completed runs while main still executes */
#define STAGED_PHASE_WRITE 8  /* workers execute their lane of the write phase's current segment */
#define STAGED_PHASE_KINDS 9  /* phase ids are below this */

struct aeEventLoop;
struct poller;
struct phaseBarrier;
struct client;

/* Main loop: staged iterations while staged mode is wanted, stock ae iterations otherwise. */
void stagedMain(struct aeEventLoop *el);
/* Main, with the module GIL: publish any pending staged before-sleep and poll samples. */
void stagedRecordSleepSamples(void);
/* Main thread: staged mode is on for the current iteration. */
int stagedLoopActive(void);
/* Main thread: IO threads enrolled in the staged loop. */
int stagedWorkerCount(void);
/* io-threads-epoll-thread on needs io-threads 3 or more. 1 when the pair is valid, else 0 with *err set. */
int stagedEpollThreadConfigValid(int on, int io_threads, const char **err);
/* io-threads-epoll-thread-cpu: -1, or a CPU the server may run on that neither main nor an IO thread
 * is pinned to alone. 1 when valid, else 0 with *err set. */
int stagedEpollThreadCpuValid(int cpu, const char **err);
/* Main: re-place a running epoll thread after io-threads-epoll-thread-cpu changed. */
void stagedEpollThreadReplace(void);
/* The configuration asks for the epoll thread: io-threads N then runs N-2 IO threads besides main. */
int stagedEpollThreadWanted(void);
/* DEBUG: make a running epoll thread exit as on an epoll_wait error. 0 when none runs. */
int stagedDebugFailEpollThread(void);
/* Main, from processEventsWhileBlocked: one nested read/write/reply pass so fast-path clients get
 * their BUSY/LOADING replies while main is blocked. A no-op outside staged mode or when nested. */
void stagedNestedIteration(void);
/* Main: have every staged worker drain its job inboxes now (drainIOThreadsQueue in staged mode). */
void stagedDrainWorkers(void);
/* Main, process exit: wake every staged worker so it can stop. */
void stagedStopWorkers(void);

/* Main: staged workers can take an APPLY phase now (staged on, not nested, workers enrolled). */
int stagedApplyReady(void);
/* Main: run the primary link's read in the next read phase on a worker, which reads and parses it;
 * its commands run at the start of that iteration's write phase. 1 when deferred. */
int stagedDeferRead(struct client *c);
/* Main: main takes a lane in APPLY phases (it is not pinned onto a worker's CPUs). */
int stagedMainTakesLane(void);
/* Main: lanes a lane phase has, one per enrolled worker plus main's when it takes one, at most
 * FP_MAX_LANES. */
int stagedLaneCount(void);
/* IO thread tid: spin before sleeping at the barrier. 0 while it is pinned to main's one CPU,
 * where spinning would hold the CPU main needs. */
int stagedWorkerSpins(int tid);
/* Main: run an APPLY phase; with_workers 0 runs lane 0 on main alone. */
void stagedRunApplyPhase(int with_workers);
/* Main: run a WRITE phase, main taking lane 0 when stagedMainTakesLane(). */
void stagedRunWritePhase(void);

/* A phase's per-thread lane body, run by main (tid 0) and each enrolled worker (tid 1..n). */
typedef void (*stagedLaneFn)(int tid);
/* Main, once at startup: bind the lane body a phase runs. phase is STAGED_PHASE_APPLY or
 * STAGED_PHASE_MAINT. */
void stagedSetLaneRunner(int phase, stagedLaneFn fn);
/* Main: open phase for the workers, run main's lane when stagedMainTakesLane(), and wait. With no
 * enrolled worker, or with_workers 0, main runs lane 0 inline with no barrier. */
void stagedRunLanePhase(int phase, int with_workers);
/* IO thread: run the bound lane body for phase as thread tid. */
void stagedRunLane(int phase, int tid);

/* Main: grow the poller with maxclients, as ae grows; 0 on success. */
int stagedResize(int setsize);

struct poller *stagedPoller(void);
struct phaseBarrier *stagedBarrier(void);
/* IO thread tid: returns 1 when main enrolled it in the staged loop, adopting the barrier sequence to
 * wait from on a new enrollment. *seen and *gen are the thread's own, kept across calls. */
int stagedWorkerEnrolled(int tid, uint64_t *seen, uint32_t *gen);

/* Phase timing for INFO fastpath. A monotonic clock in nanoseconds; a worker's busy time in one
 * phase, recorded by the worker before it reports the phase done; the INFO fields; RESETSTAT. */
uint64_t stagedNowNs(void);
void stagedWorkerPhaseTime(int tid, int phase, uint64_t ns);
void stagedInfo(char **info);
void stagedResetStats(void);

/* Unit tests: turn staged fast-path admission on and off without enrolling workers; 0 on success. */
int testOnlyStagedStart(void);
void testOnlyStagedStop(void);

#endif /* STAGED_LOOP_H */
