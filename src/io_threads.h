#ifndef IO_THREADS_H
#define IO_THREADS_H

#include "server.h"

/* Tag values for tagged pointers on work/response queues.
 * Tags must fit in 3 bits (0-7) due to 8-byte alignment from jemalloc
 * with --with-lg-quantum=3. SPSC and SPMC tags are separate enums
 * because they occupy independent queues and may reuse values. */

/* Tags for the SPSC private inbox (main thread → specific I/O thread). */
typedef enum {
    JOB_SPSC_FREE_ARGV = 0,
    JOB_SPSC_POLL = 1,
    JOB_SPSC_WRITE_SLAB = 2, /* batch of clients to write, one job per event loop drain */
    JOB_SPSC_FREE_SLAB = 3,  /* batch of terminal frees from main */
} JobRequestSPSC;

/* Tags for the SPMC shared inbox (main thread → any I/O thread). */
typedef enum {
    JOB_REQ_READ_CLIENT = 0,
    JOB_REQ_WRITE_CLIENT,
    JOB_REQ_FREE_OBJ,
    JOB_REQ_POLL,
    JOB_REQ_ACCEPT,
    JOB_REQ_CLUSTER_READ,
    JOB_REQ_CLUSTER_WRITE,
    JOB_REQ_CLUSTER_ACCEPT,
    JOB_REQ_COUNT
} JobRequestSPMC;
static_assert(JOB_REQ_COUNT <= 8, "JOB_REQ_COUNT must not exceed 8 for pointer arithmetic");

/* Tags for the MPSC response queue (I/O threads → main thread). */
typedef enum {
    JOB_RES_READ_CLIENT = 0,
    JOB_RES_WRITE_CLIENT,
    JOB_RES_CLUSTER_READ,
    JOB_RES_CLUSTER_WRITE,
    JOB_RES_CLUSTER_ACCEPT,
    JOB_RES_WRITE_SLAB, /* the write slab coming back with every client written */
    JOB_RES_COUNT
} JobResult;
static_assert(JOB_RES_COUNT <= 8, "JOB_RES_COUNT must not exceed 8 for pointer arithmetic");

typedef void (*job_handler)(void *);

void initIOThreads(int prev_threads_num);
void killIOThreads(void);
int inMainThread(void);
int trySendReadToIOThreads(client *c);
/* Main, staged loop: queue a read that drains the socket before parsing; C_OK when queued or
 * when the client is already busy with IO. */
int ioThreadsSendStagedRead(client *c);
int trySendWriteToIOThreads(client *c);
void flushWriteSlab(void);
/* Partitioned client sockets remain owned by one IO thread. */
int tryPartitionClient(client *c);
void unpartitionClient(client *c);
void unpartitionAllClients(void);
void partitionedClientDetach(client *c);
void armPartitionedClientRead(client *c);
void partitionedClientWaitArm(client *c);
int partitionedClientHold(client *c);
int partitionedClientInputWaiting(client *c);
void ioThreadQueueReadCompletion(client *c);
void reconcileLazyWrite(client *c);
void partitionedClientRelease(client *c);
int partitionedClientHoldReads(client *c);
/* Main: stop every partitioned read, and let them start again. Brackets a change to state that a
 * read job reads on an IO thread, such as the command table. */
void partitionedReadsPause(void);
void partitionedReadsResume(void);
int partitionedClientClaimRead(client *c);
int tryOffloadFreeObjToIOThreads(robj *o);
int tryOffloadFreeArgvToIOThreads(client *c, int argc, robj **argv);
int tryOffloadFreePtrToIOThreads(void *ptr);
void beginInlineReclaim(void);
void endInlineReclaim(void);
void beginMaintLaneFree(void);
void endMaintLaneFree(void);
void freeValueNeverOnMain(robj *key, robj *val, int dbid);
void drainPendingMainFrees(void);
size_t pendingMainFreesLen(void);
/* Bytes committed to off-main frees but not yet physically reclaimed. */
size_t offloadPendingFreeBytes(void);
void IOThreadsAfterSleep(int numevents);
void IOThreadsBeforeSleep(long long current_time);
void drainIOThreadsQueue(void);
void testOnlyInitIOThreadQueues(void);
void testOnlyFreeIOThreadQueues(void);
void testOnlyFillIOThreadInbox(void);
size_t testOnlyGetClusterIOPendingResponses(void);
const void *testOnlyGetIOThreadActiveTimeSlot(int id);
const void *testOnlyGetIOJobsFinishedCounter(void);
const void *testOnlyGetIOJobsSubmittedCounter(void);
void testOnlySetIOThreadReady(int tid, int epfd);
void testOnlySetIOThreadSleeping(int tid, int fd);
int testOnlyIOThreadSleeping(int tid);
void testOnlySetCurTid(int tid);
void trySendPollJobToIOThreads(void);
int trySendAcceptToIOThreads(connection *conn);
struct clusterLink;
int trySendClusterReadToIOThreads(struct clusterLink *link);
int trySendClusterWriteToIOThreads(struct clusterLink *link);
int trySendClusterAcceptToIOThreads(connection *conn);
int updateIOThreads(const char **err);
int ioThreadsStagedIdle(void);
/* Outside the staged loop: wakes for IO threads and main that block when idle. */
void ioThreadWake(int tid);
void ioThreadsWakeAll(void);
void ioThreadsWakeMain(void);
int ioThreadsMainMustPoll(void);
void ioThreadsMainAwake(void);
int ioThreadsInboxPending(void);
void ioThreadsStagedUnpark(void);
int ioThreadGetAffinity(int tid, void *cpuset, size_t cpusetsize);
int applyIOThreadsFastpathConfig(const char **err);
/* Worker lifecycle: main reconciles live threads with the configuration from beforeSleep. */
void ioThreadsConverge(void);
void ioThreadsStopForExit(void);
int ioThreadsReadyNum(void);
bool ioThreadsMainOnly(void);
/* Thread slots, main included, that io-threads asks for: one fewer when the configuration runs the
 * staged epoll thread in place of an IO thread. */
int ioThreadsTarget(void);
int ioThreadsRunningNum(void);
int ioThreadsRetiringNum(void);
void ioThreadsDebugFailCreate(int tid);
long long getIOThreadActiveTimeMicroseconds(int id);
int clientHasPendingIO(struct client *c);
int processIOThreadsResponses(void);
int inIOThreadsResponses(void);
void commitIOJobs(void);
int getCurTid(void);
void sendToMainThread(void *data, int type);

#endif /* IO_THREADS_H */
