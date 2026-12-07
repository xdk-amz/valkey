/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include "fake_connection.hpp"

#include <climits>
#include <cstdio>
#include <cstring>

extern "C" {
#include "server.h"

/* Internal types from networking.c */
typedef enum {
    PLAIN_REPLY,
    BULK_STR_REF,
} payloadType;

typedef struct bulkStrRef {
    robj *obj;
    sds str;
} bulkStrRef;

typedef struct __attribute__((__packed__)) payloadHeader {
    size_t payload_len;
    size_t reply_len;
    int16_t slot;
    uint8_t payload_type : 1;
    uint8_t track_bytes : 1;
    uint8_t reserved : 6;
    _Atomic(uint8_t) tracked_for_cob;
} payloadHeader;

typedef struct bufWriteMetadata {
    char *buf;
    size_t bufpos;
    uint64_t data_len;
    int complete;
} bufWriteMetadata;

#define BULK_STR_LEN_PREFIX_MAX_SIZE 24

typedef struct replyIOV {
    int iovcnt;
    int iovsize;
    struct iovec *iov;
    ssize_t iov_len_total;
    size_t last_written_len;
    int limit_reached;
    int prfxcnt;
    char (*prefixes)[BULK_STR_LEN_PREFIX_MAX_SIZE];
    char *crlf;
} replyIOV;

/* Forward declarations for helper functions from networking.c */
void _addReplyToBufferOrList(client *c, const char *s, size_t len);
int inMainThread(void);
int clusterSlotStatsEnabled(int slot);

/* Wrapper functions for static functions in networking.c */
void testOnlyPostWriteToReplica(client *c);
void testOnlyWriteToReplica(client *c);
void testOnlyBackupAndUpdateClientArgv(client *c, int new_argc, robj **new_argv);
size_t testOnlyUpsertPayloadHeader(char *buf, size_t *bufpos, payloadHeader **last_header, uint8_t type, size_t len, int slot, size_t available);
int testOnlyIsCopyAvoidPreferred(client *c, robj *obj);
size_t testOnlyAddReplyPayloadToBuffer(client *c, const void *payload, size_t len, uint8_t payload_type);
size_t testOnlyAddBulkStrRefToBuffer(client *c, const void *payload, size_t len);
void testOnlyAddReplyPayloadToList(client *c, list *reply_list, const char *payload, size_t len, uint8_t payload_type);
void testOnlyAddBulkStrRefToToList(client *c, const void *payload, size_t len);
void testOnlyAddBulkStrRefToBufferOrList(client *c, robj *obj);
void testOnlyInitReplyIOV(client *c, int iovsize, struct iovec *iov_arr, char (*prefixes)[BULK_STR_LEN_PREFIX_MAX_SIZE], char *crlf, replyIOV *reply);
void testOnlyAddPlainBufferToReplyIOV(char *buf, size_t buf_len, replyIOV *reply, bufWriteMetadata *metadata);
void testOnlyAddBulkStringToReplyIOV(char *buf, size_t buf_len, replyIOV *reply, bufWriteMetadata *metadata);
void testOnlyAddEncodedBufferToReplyIOV(char *buf, size_t bufpos, replyIOV *reply, bufWriteMetadata *metadata);
void testOnlyAddBufferToReplyIOV(int encoded, char *buf, size_t bufpos, replyIOV *reply, bufWriteMetadata *metadata);
void testOnlySaveLastWrittenBuf(client *c, bufWriteMetadata *metadata, int bufcnt, size_t totlen, size_t totwritten);
void testOnlyTrimReplyUnusedTailSpace(client *c);
/* Non-static engine function exercised directly by the deferred-reply tests. */
void setDeferredReply(client *c, void *node, const char *s, size_t length);
}

/* Test fixture for networking tests - minimal fixture with no setup/teardown.
 * The fake connection itself lives in fake_connection.hpp, shared with the
 * other unit tests that need one. */
class NetworkingTest : public ::testing::Test {
  protected:
    void SetUp() override {
        /* Initialize server fields that are accessed by networking functions */
        server.commandlog[COMMANDLOG_TYPE_LARGE_REPLY].threshold = -1; /* Disable tracking */
        server.debug_client_enforce_reply_list = 0;
    }
};

TEST_F(NetworkingTest, TestWriteToReplica) {
    client *c = (client *)(zcalloc(sizeof(client)));
    initClientReplicationData(c);
    server.repl_buffer_blocks = listCreate();
    /* Ensure replicas list exists before creating backlog */
    if (!server.replicas) {
        server.replicas = listCreate();
    }
    createReplicationBacklog();
    c->reply = listCreate();
    /* Test 1: Single block write */
    {
        fakeConnection *fake_conn = connCreateFake(1024);
        c->conn = (connection *)fake_conn;

        /* Create replication buffer block */
        replBufBlock *block = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block->size = 128;
        block->used = 64;
        block->refcount = 1; /* Initialize refcount - client will reference it */
        memset(block->buf, 'A', 64);

        /* Setup client state */
        listAddNodeTail(server.repl_buffer_blocks, block);
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 0;
        c->bufpos = 0;

        testOnlyWriteToReplica(c);

        ASSERT_EQ(c->nwritten, 64);
        ASSERT_EQ(fake_conn->written, 64u);
        ASSERT_EQ(memcmp(fake_conn->buffer, block->buf, 64), 0);
        ASSERT_EQ((c->write_flags & WRITE_FLAGS_WRITE_ERROR), 0);

        /* Cleanup */
        connFreeFake(fake_conn);
        zfree(block);
        listEmpty(server.repl_buffer_blocks);
    }

    /* Test 2: Multiple blocks write */
    {
        fakeConnection *fake_conn = connCreateFake(1024);
        c->conn = (connection *)fake_conn;

        /* Create multiple replication buffer blocks */
        replBufBlock *block1 = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        replBufBlock *block2 = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block1->size = 128;
        block1->used = 64;
        block1->refcount = 1; /* Initialize refcount */
        block2->size = 128;
        block2->used = 32;
        block2->refcount = 0; /* Not referenced by client initially */
        memset(block1->buf, 'A', 64);
        memset(block2->buf, 'B', 32);

        /* Setup client state */
        listAddNodeTail(server.repl_buffer_blocks, block1);
        listAddNodeTail(server.repl_buffer_blocks, block2);
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 0;
        c->bufpos = 0;

        testOnlyWriteToReplica(c);

        ASSERT_EQ(c->nwritten, 96); /* 64 + 32 */
        ASSERT_EQ(fake_conn->written, 96u);
        ASSERT_EQ(memcmp(fake_conn->buffer, block1->buf, 64), 0);
        ASSERT_EQ(memcmp(fake_conn->buffer + 64, block2->buf, 32), 0);
        ASSERT_EQ((c->write_flags & WRITE_FLAGS_WRITE_ERROR), 0);

        /* Cleanup */
        connFreeFake(fake_conn);
        zfree(block1);
        zfree(block2);
        listEmpty(server.repl_buffer_blocks);
    }

    /* Test 3: Write error */
    {
        fakeConnection *fake_conn = connCreateFake(1024);
        fake_conn->error = 1; /* Simulate write error */
        c->conn = (connection *)fake_conn;

        /* Create replication buffer block */
        replBufBlock *block = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block->size = 128;
        block->used = 64;
        memset(block->buf, 'A', 64);

        /* Setup client state */
        listAddNodeTail(server.repl_buffer_blocks, block);
        block->refcount = 1;
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 0;
        c->bufpos = 0;

        testOnlyWriteToReplica(c);

        ASSERT_LE(c->nwritten, 0);
        ASSERT_NE((c->write_flags & WRITE_FLAGS_WRITE_ERROR), 0);

        /* Cleanup */
        listEmpty(server.repl_buffer_blocks);
        connFreeFake(fake_conn);
        zfree(block);
        c->repl_data->ref_repl_buf_node = nullptr;
    }

    /* Cleanup */
    listRelease(server.repl_buffer_blocks);
    listRelease(c->reply);
    freeClientReplicationData(c);
    zfree(c);

    /* Clean up replication backlog */
    if (server.repl_backlog) {
        if (server.repl_backlog->ref_repl_buf_node) {
            server.repl_backlog->ref_repl_buf_node = NULL;
        }
        raxFree(server.repl_backlog->blocks_index);
        zfree(server.repl_backlog);
        server.repl_backlog = NULL;
    }
}

TEST_F(NetworkingTest, TestPostWriteToReplica) {
    client *c = (client *)(zcalloc(sizeof(client)));
    initClientReplicationData(c);
    server.repl_buffer_blocks = listCreate();
    /* Ensure replicas list exists before creating backlog */
    if (!server.replicas) {
        server.replicas = listCreate();
    }
    createReplicationBacklog();
    c->reply = listCreate();
    /* Test 1: No write case */
    {
        c->nwritten = 0;
        server.stat_net_repl_output_bytes = 0;

        testOnlyPostWriteToReplica(c);

        ASSERT_EQ(server.stat_net_repl_output_bytes, 0);
    }

    /* Test 2: Single block partial write */
    {
        replBufBlock *block = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block->size = 128;
        block->used = 100;
        block->refcount = 1;

        listAddNodeTail(server.repl_buffer_blocks, block);
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 20;
        c->nwritten = 30;

        server.stat_net_repl_output_bytes = 0;

        testOnlyPostWriteToReplica(c);

        ASSERT_EQ(server.stat_net_repl_output_bytes, 30);
        ASSERT_EQ(c->repl_data->ref_block_pos, 50u); /* 20 + 30 */
        ASSERT_EQ(c->repl_data->ref_repl_buf_node, listFirst(server.repl_buffer_blocks));
        ASSERT_EQ(block->refcount, 1);

        /* Cleanup */
        zfree(block);
        listEmpty(server.repl_buffer_blocks);
    }

    /* Test 3: Multiple blocks write */
    {
        replBufBlock *block1 = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        replBufBlock *block2 = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block1->size = 128;
        block1->used = 64;
        block1->refcount = 1;
        block2->size = 128;
        block2->used = 100;
        block2->refcount = 0;

        listAddNodeTail(server.repl_buffer_blocks, block1);
        listAddNodeTail(server.repl_buffer_blocks, block2);
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 30;
        c->nwritten = 50;

        server.stat_net_repl_output_bytes = 0;

        testOnlyPostWriteToReplica(c);

        ASSERT_EQ(server.stat_net_repl_output_bytes, 50);
        ASSERT_EQ(c->repl_data->ref_block_pos, 16u); /* (30 + 50) - 64 */
        ASSERT_EQ(c->repl_data->ref_repl_buf_node, listLast(server.repl_buffer_blocks));
        ASSERT_EQ(block1->refcount, 0);
        ASSERT_EQ(block2->refcount, 1);

        /* Cleanup */
        zfree(block1);
        zfree(block2);
        listEmpty(server.repl_buffer_blocks);
    }

    /* Test 4: Write exactly to block boundary */
    {
        replBufBlock *block = (replBufBlock *)(zmalloc(sizeof(replBufBlock) + 128));
        block->size = 128;
        block->used = 64;
        block->refcount = 1;

        /* Setup client state */
        listAddNodeTail(server.repl_buffer_blocks, block);
        c->repl_data->ref_repl_buf_node = listFirst(server.repl_buffer_blocks);
        c->repl_data->ref_block_pos = 30;
        c->nwritten = 34; /* Should reach exactly the end of block */

        server.stat_net_repl_output_bytes = 0;

        testOnlyPostWriteToReplica(c);

        ASSERT_EQ(server.stat_net_repl_output_bytes, 34);
        ASSERT_EQ(c->repl_data->ref_block_pos, 64u);
        ASSERT_EQ(c->repl_data->ref_repl_buf_node, listFirst(server.repl_buffer_blocks));
        ASSERT_EQ(block->refcount, 1); /* we don't free the last block even if it's fully written */

        /* Cleanup */
        zfree(block);
        c->repl_data->ref_repl_buf_node = nullptr;
        listEmpty(server.repl_buffer_blocks);
    }

    /* Cleanup */
    freeClientReplicationData(c);
    raxFree(server.repl_backlog->blocks_index);
    zfree(server.repl_backlog);
    listRelease(server.repl_buffer_blocks);
    listRelease(c->reply);
    zfree(c);
}

TEST_F(NetworkingTest, TestBackupAndUpdateClientArgv) {
    client *c = (client *)(zmalloc(sizeof(client)));
    /* Test 1: Initial backup of arguments */
    c->argc = 2;
    robj **initial_argv = (robj **)(zmalloc(sizeof(robj *) * 2));
    c->argv = initial_argv;
    c->argv[0] = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test"));
    c->argv[1] = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test2"));
    c->original_argv = nullptr;

    testOnlyBackupAndUpdateClientArgv(c, 3, nullptr);

    ASSERT_NE(c->argv, initial_argv);
    ASSERT_EQ(c->original_argv, initial_argv);
    ASSERT_EQ(c->original_argc, 2);
    ASSERT_EQ(c->argc, 3);
    ASSERT_EQ(c->argv_len, 3);
    ASSERT_EQ(c->argv[0]->refcount, 2u);
    ASSERT_EQ(c->argv[1]->refcount, 2u);
    ASSERT_EQ(c->argv[2], nullptr);

    /* Test 2: Direct argv replacement */
    robj **new_argv = (robj **)(zmalloc(sizeof(robj *) * 2));
    new_argv[0] = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test"));
    new_argv[1] = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test2"));

    testOnlyBackupAndUpdateClientArgv(c, 2, new_argv);

    ASSERT_EQ(c->argv, new_argv);
    ASSERT_EQ(c->argc, 2);
    ASSERT_EQ(c->argv_len, 2);
    ASSERT_NE(c->original_argv, c->argv);
    ASSERT_EQ(c->original_argv, initial_argv);
    ASSERT_EQ(c->original_argc, 2);
    ASSERT_EQ(c->original_argv[0]->refcount, 1u);
    ASSERT_EQ(c->original_argv[1]->refcount, 1u);

    /* Test 3: Expanding argc */
    testOnlyBackupAndUpdateClientArgv(c, 4, nullptr);

    ASSERT_EQ(c->argc, 4);
    ASSERT_EQ(c->argv_len, 4);
    ASSERT_NE(c->argv[0], nullptr);
    ASSERT_NE(c->argv[1], nullptr);
    ASSERT_EQ(c->argv[2], nullptr);
    ASSERT_EQ(c->argv[3], nullptr);
    ASSERT_EQ(c->original_argv, initial_argv);

    /* Cleanup */
    for (int i = 0; i < c->original_argc; i++) {
        decrRefCount(c->original_argv[i]);
    }
    zfree(c->original_argv);

    for (int i = 0; i < c->argc; i++) {
        if (c->argv[i]) decrRefCount(c->argv[i]);
    }
    zfree(c->argv);
    zfree(c);
}

TEST_F(NetworkingTest, TestRewriteClientCommandArgument) {
    client *c = (client *)(zmalloc(sizeof(client)));
    c->argc = 3;
    robj **initial_argv = (robj **)(zmalloc(sizeof(robj *) * 3));
    c->argv = initial_argv;
    c->original_argv = nullptr;
    c->argv_len_sum = 0;

    /* Initialize client with command "SET key value" */
    c->argv[0] = createStringObject("SET", 3);
    robj *original_key = createStringObject("key", 3);
    c->argv[1] = original_key;
    c->argv[2] = createStringObject("value", 5);
    c->argv_len_sum = 11; // 3 + 3 + 5

    /* Test 1: Rewrite existing argument */
    robj *newval = createStringObject("newkey", 6);
    rewriteClientCommandArgument(c, 1, newval);

    ASSERT_EQ(c->argv[1], newval);
    ASSERT_EQ(c->argv[1]->refcount, 2u);
    ASSERT_EQ(c->argv_len_sum, 14u); // 3 + 6 + 5
    ASSERT_EQ(c->original_argv, initial_argv);
    ASSERT_EQ(c->original_argv[1], original_key);
    ASSERT_EQ(c->original_argv[1]->refcount, 1u);

    /* Test 2: Extend argument vector */
    robj *extraval = createStringObject("extra", 5);
    rewriteClientCommandArgument(c, 3, extraval);

    ASSERT_EQ(c->argc, 4);
    ASSERT_EQ(c->argv[3], extraval);
    ASSERT_EQ(c->argv_len_sum, 19u); // 3 + 6 + 5 + 5
    ASSERT_EQ(c->original_argv, initial_argv);

    /* Cleanup */
    for (int i = 0; i < c->argc; i++) {
        if (c->argv[i]) decrRefCount(c->argv[i]);
    }
    zfree(c->argv);

    for (int i = 0; i < c->original_argc; i++) {
        if (c->original_argv[i]) decrRefCount(c->original_argv[i]);
    }
    zfree(c->original_argv);

    decrRefCount(newval);
    decrRefCount(extraval);

    zfree(c);
}

/* Helper function to create test client */
static client *createTestClient(void) {
    client *c = (client *)(zcalloc(sizeof(client)));

    c->buf = (char *)zmalloc_usable(PROTO_REPLY_CHUNK_BYTES, &c->buf_usable_size);
    c->reply = listCreate();
    listSetFreeMethod(c->reply, freeClientReplyValue);
    listSetDupMethod(c->reply, dupClientReplyValue);
    /* dummy connection to bypass assert in closeClientOnOutputBufferLimitReached */
    c->conn = (connection *)c;
    c->deferred_reply_bytes = ULLONG_MAX;

    return c;
}

static void freeReplyOffloadClient(client *c) {
    listRelease(c->reply);
    zfree(c->buf);
    zfree(c);
}

/* The unit build instruments networking.c. Same-file calls, including failed
 * preparations, cannot be observed with a linker wrapper. */
static thread_local unsigned int write_preparations;

extern "C" void __cyg_profile_func_enter(void *fn, void *) {
    if (fn == (void *)prepareClientToWrite) write_preparations++;
}

extern "C" void __cyg_profile_func_exit(void *, void *) {}

static void checkBulkPreparations(client *c, robj *value, unsigned int expected) {
    write_preparations = 0;
    addReplyBulk(c, value);
    EXPECT_EQ(expected, write_preparations);
}

struct BulkAppend {
    client *c;
    robj *value;
};

static void *appendBulkOffMain(void *arg) {
    BulkAppend *append = (BulkAppend *)arg;
    checkBulkPreparations(append->c, append->value, 3);
    return NULL;
}

TEST_F(NetworkingTest, CopiedBulkFitsOrSpillsIntoReplyList) {
    const char wire[] = "*1\r\n$3\r\na\0b\r\n";
    const size_t length = sizeof(wire) - 1;
    const size_t capacities[] = {length + 16, length, length - 1};
    user default_user = {};
    default_user.flags = USER_FLAG_NOPASS;
    user *previous_user = DefaultUser;
    DefaultUser = &default_user;
    pthread_t main_thread = server.main_thread_id;
    server.main_thread_id = pthread_self();
    int threads = server.io_threads_num;
    int mode = server.copy_avoid_mode;
    server.copy_avoid_mode = COPY_AVOID_MODE_OFF;
    list *pending = server.clients_pending_write;
    robj *previous_header = shared.bulkhdr[3];
    shared.bulkhdr[3] = createStringObject("$3\r\n", 4);
    robj *value = createStringObject("a\0b", 3);
    server.io_threads_num = 1;
    server.clients_pending_write = listCreate();

    for (size_t i = 0; i < sizeof(capacities) / sizeof(capacities[0]); i++) {
        client *c = createTestClient();
        SCOPED_TRACE(capacities[i]);
        c->buf_usable_size = capacities[i];
        listInitNode(&c->clients_pending_write_node, c);
        addReplyProto(c, wire, 4);
        checkBulkPreparations(c, value, capacities[i] >= length ? 1 : 3);

        size_t used = capacities[i] < length ? capacities[i] : length;
        EXPECT_EQ(used, c->bufpos);
        EXPECT_EQ(used, c->buf_peak);
        EXPECT_EQ(0, memcmp(wire, c->buf, used));
        EXPECT_EQ(length, c->net_output_bytes_curr_cmd);
        EXPECT_EQ(1u, value->refcount);
        EXPECT_EQ(1u, c->flag.pending_write);
        EXPECT_EQ(1u, listLength(server.clients_pending_write));
        EXPECT_EQ(&c->clients_pending_write_node, listFirst(server.clients_pending_write));
        EXPECT_EQ(used < length ? 1u : 0u, listLength(c->reply));
        if (listFirst(c->reply)) {
            clientReplyBlock *tail = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
            EXPECT_EQ(1u, tail->used);
            EXPECT_EQ('\n', tail->buf[0]);
        }
        listUnlinkNode(server.clients_pending_write, &c->clients_pending_write_node);
        freeReplyOffloadClient(c);
    }
    listRelease(server.clients_pending_write);
    server.clients_pending_write = pending;
    DefaultUser = previous_user;
    server.main_thread_id = main_thread;
    server.io_threads_num = threads;
    server.copy_avoid_mode = mode;
    decrRefCount(value);
    decrRefCount(shared.bulkhdr[3]);
    shared.bulkhdr[3] = previous_header;
}

TEST_F(NetworkingTest, CopiedBulkRespectsReplyRoutingAndSilencing) {
    enum {
        ForcedList,
        Deferred,
        Push,
        SilencedPush,
        CloseAfterCommand,
        CloseAsap,
        CloseAfterReply,
        ReplyOff,
        ReplySkip,
        Fake,
        Primary,
        ForcedPrimary,
        CachedResponse,
        Script,
        Module,
        Executor,
        Pubsub,
        Monitor,
        ReplicaMonitor,
        Blocked,
        ImportSource,
        Partitioned,
        FastPath,
        QueuedRead,
        DeferredRead,
        NumCases
    };
    ClientFlags flags[NumCases] = {};
    flags[Push].pushing = 1;
    flags[SilencedPush].pushing = flags[SilencedPush].reply_off = 1;
    flags[CloseAfterCommand].close_after_command = 1;
    flags[CloseAsap].close_asap = 1;
    flags[CloseAfterReply].close_after_reply = 1;
    flags[ReplyOff].reply_off = 1;
    flags[ReplySkip].reply_skip = 1;
    flags[Fake].fake = 1;
    flags[Primary].primary = 1;
    flags[ForcedPrimary].primary = flags[ForcedPrimary].primary_force_reply = 1;
    flags[CachedResponse].fake = 1;
    flags[Script].script = 1;
    flags[Module].module = 1;
    flags[Executor].executor = 1;
    flags[Pubsub].pubsub = 1;
    flags[Monitor].monitor = 1;
    flags[ReplicaMonitor].replica = flags[ReplicaMonitor].monitor = 1;
    flags[ImportSource].import_source = 1;
    flags[Partitioned].partitioned = 1;
    flags[FastPath].fastpath = 1;
    flags[QueuedRead].pending_read = 1;
    flags[DeferredRead].pending_read_deferred = 1;
    flags[Blocked].blocked = 1;

    /* Use a non-shared length so this fixture only needs the reply buffers. */
    char text[100];
    memset(text, 'x', sizeof(text));
    robj *value = createRawStringObject(text, sizeof(text));
    sds frame = sdscatlen(sdsnew("$100\r\n"), text, sizeof(text));
    frame = sdscatlen(frame, "\r\n", 2);
    user default_user = {};
    default_user.flags = USER_FLAG_NOPASS;
    user *previous_user = DefaultUser;
    DefaultUser = &default_user;
    pthread_t main_thread = server.main_thread_id;
    server.main_thread_id = pthread_self();
    int threads = server.io_threads_num;
    int mode = server.copy_avoid_mode;
    server.io_threads_num = 1;
    server.copy_avoid_mode = COPY_AVOID_MODE_OFF;
    list *pushes = server.pending_push_messages;
    client *current = ectx->current_client;
    client *executing = ectx->executing_client;
    fakeConnection *conn = connCreateFake();
    for (int i = 0; i < NumCases; i++) {
        SCOPED_TRACE(i);
        client *c = createTestClient();
        c->buf[0] = '+';
        c->bufpos = 1;
        c->flag = flags[i];
        c->conn = &conn->conn;
        if (i == CachedResponse) c->id = CLIENT_ID_CACHED_RESPONSE;
        if (i == Fake) c->id = CLIENT_ID_AOF;
        if (i == Fake || i == Script || i == Module || i == Executor) c->conn = NULL;
        list *destination = NULL;
        if (i == ForcedList) {
            server.debug_client_enforce_reply_list = 1;
            destination = c->reply;
        } else if (i == Deferred) {
            destination = c->deferred_reply = listCreate();
            listSetFreeMethod(destination, freeClientReplyValue);
            c->deferred_reply_bytes = 0;
        } else if (i == Push || i == SilencedPush) {
            ectx->current_client = ectx->executing_client = c;
            destination = server.pending_push_messages = listCreate();
            listSetFreeMethod(destination, freeClientReplyValue);
        }
        checkBulkPreparations(c, value, 3);
        bool dropped = i >= CloseAsap && i <= Primary;
        EXPECT_EQ(dropped ? 0u : sdslen(frame), c->net_output_bytes_curr_cmd);
        EXPECT_EQ(0u, c->flag.pending_write);
        EXPECT_EQ(1u, value->refcount);
        if (destination) {
            EXPECT_EQ(1u, listLength(destination));
            if (listFirst(destination)) {
                clientReplyBlock *block = (clientReplyBlock *)listNodeValue(listFirst(destination));
                EXPECT_EQ(sdslen(frame), block->used);
                EXPECT_EQ(0, memcmp(frame, block->buf, sdslen(frame)));
            }
        } else if (!dropped) {
            EXPECT_EQ(0, memcmp(frame, c->buf + 1, sdslen(frame)));
        }
        EXPECT_EQ(destination || dropped ? 1u : 1 + sdslen(frame), c->bufpos);
        if (destination && destination != c->reply) listRelease(destination);
        freeReplyOffloadClient(c);
        server.debug_client_enforce_reply_list = 0;
        server.pending_push_messages = pushes;
        ectx->current_client = current;
        ectx->executing_client = executing;
    }
    client *c = createTestClient();
    c->conn = &conn->conn;
    _addReplyToBufferOrList(c, "+OK\r\n", 5);
    /* Keep appending to the same buffer as ownership moves back to main. */
    const struct {
        int threads;
        int read_state;
        int write_state;
        bool partitioned;
        unsigned int preparations;
    } states[] = {
        {1, CLIENT_IDLE, CLIENT_IDLE, false, 1},
        {2, CLIENT_IDLE, CLIENT_IDLE, false, 3},
        {8, CLIENT_IDLE, CLIENT_IDLE, false, 3},
        {32, CLIENT_IDLE, CLIENT_IDLE, false, 3},
        {8, CLIENT_IDLE, CLIENT_IDLE, false, 3},
        {2, CLIENT_IDLE, CLIENT_IDLE, false, 3},
        {1, CLIENT_IDLE, CLIENT_IDLE, true, 3},
        {1, CLIENT_PENDING_IO, CLIENT_IDLE, false, 3},
        {1, CLIENT_COMPLETED_IO, CLIENT_IDLE, false, 3},
        {1, CLIENT_IDLE, CLIENT_PENDING_IO, false, 3},
        {1, CLIENT_IDLE, CLIENT_COMPLETED_IO, false, 3},
        {1, CLIENT_IDLE, CLIENT_IDLE, false, 1},
    };
    for (size_t i = 0; i < sizeof(states) / sizeof(states[0]); i++) {
        SCOPED_TRACE(i);
        server.io_threads_num = states[i].threads;
        c->flag.partitioned = states[i].partitioned;
        c->io_read_state = states[i].read_state;
        c->io_write_state = states[i].write_state;
        size_t start = c->bufpos;
        checkBulkPreparations(c, value, states[i].preparations);
        EXPECT_EQ(start + sdslen(frame), c->bufpos);
        EXPECT_EQ(0, memcmp(frame, c->buf + start, sdslen(frame)));
    }
    BulkAppend append = {c, value};
    pthread_t worker;
    size_t start = c->bufpos;
    ASSERT_EQ(0, pthread_create(&worker, NULL, appendBulkOffMain, &append));
    ASSERT_EQ(0, pthread_join(worker, NULL));
    EXPECT_EQ(start + sdslen(frame), c->bufpos);
    EXPECT_EQ(0, memcmp(frame, c->buf + start, sdslen(frame)));

    /* Pending encoded output still needs its payload header after policy changes. */
    c->bufpos = 0;
    int min_threads = server.min_io_threads_copy_avoid;
    server.copy_avoid_mode = COPY_AVOID_MODE_STATIC;
    server.min_io_threads_copy_avoid = 1;
    _addReplyToBufferOrList(c, "+OK\r\n", 5);
    EXPECT_TRUE(c->flag.buf_encoded);
    server.copy_avoid_mode = COPY_AVOID_MODE_OFF;
    start = c->bufpos;
    checkBulkPreparations(c, value, 3);
    EXPECT_EQ(start + sdslen(frame), c->bufpos);
    EXPECT_EQ(5 + sdslen(frame), c->last_header->payload_len);
    EXPECT_EQ(0, memcmp(frame, c->buf + start, sdslen(frame)));
    c->bufpos = 0;
    c->last_header = NULL;
    _addReplyToBufferOrList(c, "+", 1);
    EXPECT_FALSE(c->flag.buf_encoded);
    c->net_output_bytes_curr_cmd = 0;
    server.min_io_threads_copy_avoid = min_threads;

    /* A policy match can still fail write preparation on a silenced client. */
    c->flag.reply_off = 1;
    int floor = server.min_string_size_copy_avoid;
    server.copy_avoid_mode = COPY_AVOID_MODE_STATIC;
    server.min_string_size_copy_avoid = 1;
    EXPECT_TRUE(testOnlyIsCopyAvoidPreferred(c, value));
    checkBulkPreparations(c, value, 4);
    EXPECT_EQ(1u, c->bufpos);
    EXPECT_EQ(0u, c->bulk_str_refs_added);
    EXPECT_EQ(0u, c->net_output_bytes_curr_cmd);
    EXPECT_EQ(1u, value->refcount);
    c->flag.reply_off = 0;
    checkBulkPreparations(c, value, 1);
    EXPECT_EQ(1u, c->bufpos);
    EXPECT_EQ(1u, c->bulk_str_refs_added);
    EXPECT_EQ(2u, value->refcount);
    if (listLength(c->reply) == 1) {
        clientReplyBlock *block = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
        EXPECT_EQ(BULK_STR_REF, block->last_header->payload_type);
    } else {
        ADD_FAILURE() << "expected one referenced bulk on the reply list";
    }
    releaseReplyReferences(c);
    EXPECT_EQ(1u, value->refcount);
    freeReplyOffloadClient(c);
    connFreeFake(conn);
    server.min_string_size_copy_avoid = floor;
    DefaultUser = previous_user;
    server.main_thread_id = main_thread;
    server.io_threads_num = threads;
    server.copy_avoid_mode = mode;
    decrRefCount(value);
    sdsfree(frame);
}

/* Each bulk offload puts 2 pointers to a reply buffer */
#define PTRS_LEN (sizeof(void *) * 2)

TEST_F(NetworkingTest, TestAddRepliesWithOffloadsToBuffer) {
    client *c = createTestClient();
    /* Test 1: Add bulk offloads to the buffer */
    robj *obj = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test"));
    testOnlyAddBulkStrRefToBufferOrList(c, obj);

    ASSERT_EQ(obj->refcount, 2u);
    ASSERT_EQ(c->bufpos, sizeof(payloadHeader) + PTRS_LEN);

    payloadHeader *header1 = c->last_header;
    ASSERT_EQ(header1->payload_type, BULK_STR_REF);
    ASSERT_EQ(header1->payload_len, PTRS_LEN);

    robj *ptr;
    memcpy(&ptr, c->buf + sizeof(payloadHeader), sizeof(ptr));
    ASSERT_EQ(obj, ptr);

    robj *obj2 = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test2"));
    testOnlyAddBulkStrRefToBufferOrList(c, obj2);

    /* 2 offloads expected in c->buf */
    ASSERT_EQ(c->bufpos, sizeof(payloadHeader) + 2 * PTRS_LEN);
    ASSERT_EQ(header1->payload_type, BULK_STR_REF);
    ASSERT_EQ(header1->payload_len, 2 * PTRS_LEN);

    memcpy(&ptr, c->buf + sizeof(payloadHeader) + PTRS_LEN, sizeof(ptr));
    ASSERT_EQ(obj2, ptr);

    /* Test 2: Add plain reply to the buffer */
    const char *plain = "+OK\r\n";
    size_t plain_len = strlen(plain);
    _addReplyToBufferOrList(c, plain, plain_len);

    /* 2 offloads and plain reply expected in c->buf. So 2 headers expected as well */
    ASSERT_EQ(c->bufpos, 2 * sizeof(payloadHeader) + 2 * PTRS_LEN + plain_len);
    ASSERT_EQ(header1->payload_type, BULK_STR_REF);
    ASSERT_EQ(header1->payload_len, 2 * PTRS_LEN);
    payloadHeader *header2 = c->last_header;
    ASSERT_EQ(header2->payload_type, PLAIN_REPLY);
    ASSERT_EQ(header2->payload_len, plain_len);

    /* Add more plain replies. Check same plain reply header updated properly */
    for (int i = 0; i < 9; ++i) _addReplyToBufferOrList(c, plain, plain_len);
    ASSERT_EQ(c->bufpos, 2 * sizeof(payloadHeader) + 2 * PTRS_LEN + 10 * plain_len);
    ASSERT_EQ(header2->payload_type, PLAIN_REPLY);
    ASSERT_EQ(header2->payload_len, plain_len * 10);

    /* Test 3: Add one more bulk offload to the buffer */
    testOnlyAddBulkStrRefToBufferOrList(c, obj);
    ASSERT_EQ(obj->refcount, 3u);
    ASSERT_EQ(c->bufpos, 3 * sizeof(payloadHeader) + 3 * PTRS_LEN + 10 * plain_len);
    payloadHeader *header3 = c->last_header;
    ASSERT_EQ(header3->payload_type, BULK_STR_REF);

    memcpy(&ptr, (char *)c->last_header + sizeof(payloadHeader), sizeof(ptr));
    ASSERT_EQ(obj, ptr);

    releaseReplyReferences(c);
    decrRefCount(obj);
    decrRefCount(obj2);

    freeReplyOffloadClient(c);
}

TEST_F(NetworkingTest, TestAddRepliesWithOffloadsToList) {
    /* Required for isCopyAvoidPreferred / isCopyAvoidIndicatedByIOThreads */
    int io_threads_num = server.io_threads_num;
    int min_io_threads_for_copy_avoid = server.min_io_threads_copy_avoid;
    server.io_threads_num = 1;
    server.min_io_threads_copy_avoid = 1;

    client *c = createTestClient();

    // Mock ACL
    user u;
    DefaultUser = &u;
    DefaultUser->flags = USER_FLAG_NOPASS;
    /* Test 1: Add bulk offloads to the reply list */
    /* Select reply length so that there is place for 2 headers and 4 bytes only
     * 4 bytes is not enough for object pointer(s)
     * This will force bulk offload to be added to reply list
     */
    size_t reply_len = c->buf_usable_size - 2 * sizeof(payloadHeader) - 4;
    char *reply = (char *)zmalloc(reply_len);
    memset(reply, 'a', reply_len);
    _addReplyToBufferOrList(c, reply, reply_len);
    ASSERT_TRUE(c->flag.buf_encoded);
    ASSERT_EQ(c->bufpos, sizeof(payloadHeader) + reply_len);
    ASSERT_EQ(listLength(c->reply), 0u);

    /* As bulk offload header+pointer can't be accommodated in c->buf
     * then one block is expected in c->reply */
    robj *obj = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "test"));
    testOnlyAddBulkStrRefToBufferOrList(c, obj);
    ASSERT_EQ(obj->refcount, 2u);
    ASSERT_EQ(c->bufpos, sizeof(payloadHeader) + reply_len);
    ASSERT_EQ(listLength(c->reply), 1u);

    /* Check bulk offload header+pointer inside c->reply */
    listIter iter;
    listRewind(c->reply, &iter);
    listNode *next = listNext(&iter);
    clientReplyBlock *blk = (clientReplyBlock *)(listNodeValue(next));

    ASSERT_EQ(blk->used, sizeof(payloadHeader) + PTRS_LEN);
    payloadHeader *header1 = blk->last_header;
    ASSERT_EQ(header1->payload_type, BULK_STR_REF);
    ASSERT_EQ(header1->payload_len, PTRS_LEN);

    robj *ptr;
    memcpy(&ptr, blk->buf + sizeof(payloadHeader), sizeof(ptr));
    ASSERT_EQ(obj, ptr);

    /* Test 2: Add one more bulk offload to the reply list */
    testOnlyAddBulkStrRefToBufferOrList(c, obj);
    ASSERT_EQ(obj->refcount, 3u);
    ASSERT_EQ(listLength(c->reply), 1u);
    ASSERT_EQ(blk->used, sizeof(payloadHeader) + 2 * PTRS_LEN);
    ASSERT_EQ(header1->payload_type, BULK_STR_REF);
    ASSERT_EQ(header1->payload_len, 2 * PTRS_LEN);

    /* Test 3: Add plain replies to cause reply list grow */
    while (reply_len < blk->size - blk->used) _addReplyToBufferOrList(c, reply, reply_len);
    _addReplyToBufferOrList(c, reply, reply_len);

    ASSERT_EQ(listLength(c->reply), 2u);
    /* last header in 1st block */
    payloadHeader *header2 = blk->last_header;
    listRewind(c->reply, &iter);
    listNext(&iter);
    next = listNext(&iter);
    clientReplyBlock *blk2 = (clientReplyBlock *)(listNodeValue(next));
    /* last header in 2nd block */
    payloadHeader *header3 = blk2->last_header;
    ASSERT_EQ(header2->payload_type, PLAIN_REPLY);
    ASSERT_EQ(header3->payload_type, PLAIN_REPLY);
    ASSERT_EQ((header2->payload_len + header3->payload_len) % reply_len, 0u);

    zfree(reply);
    decrRefCount(obj);

    releaseReplyReferences(c);
    freeReplyOffloadClient(c);

    /* Restore modified values */
    server.io_threads_num = io_threads_num;
    server.min_io_threads_copy_avoid = min_io_threads_for_copy_avoid;
}

TEST_F(NetworkingTest, TestAddBufferToReplyIOV) {
    client *c = createTestClient();
    const char *expected_reply = "$5\r\nhello\r\n";
    ssize_t total_len = (ssize_t)(strlen(expected_reply));
    const int iovmax = 16;
    char crlf[2];
    crlf[0] = '\r';
    crlf[1] = '\n';

    robj *obj = createObject(OBJ_STRING, sdscatfmt(sdsempty(), "hello"));
    testOnlyAddBulkStrRefToBufferOrList(c, obj);

    /* Test 1: 1st writevToclient invocation */
    struct iovec iov_arr[iovmax];
    char prefixes[iovmax / 3 + 1][LONG_STR_SIZE + 3];
    bufWriteMetadata metadata[1];

    replyIOV reply;
    testOnlyInitReplyIOV(c, iovmax, iov_arr, prefixes, crlf, &reply);
    testOnlyAddBufferToReplyIOV(c->flag.buf_encoded, c->buf, c->bufpos, &reply, &metadata[0]);

    ASSERT_EQ(reply.iov_len_total, (ssize_t)total_len);
    ASSERT_EQ(reply.iovcnt, 3);
    const char *ptr = expected_reply;
    for (int i = 0; i < reply.iovcnt; ++i) {
        ASSERT_EQ(memcmp(ptr, reply.iov[i].iov_base, reply.iov[i].iov_len), 0);
        ptr += reply.iov[i].iov_len;
    }

    /* Test 2: Last written buf/pos/data_len after 1st invocation */
    testOnlySaveLastWrittenBuf(c, metadata, 1, reply.iov_len_total, 1); /* only 1 byte has been written */
    ASSERT_EQ(c->io_last_written.buf, c->buf);
    ASSERT_EQ(c->io_last_written.bufpos, 0u); /* incomplete write */
    ASSERT_EQ(c->io_last_written.data_len, 1u);

    /* Test 3: 2nd writevToclient invocation */
    struct iovec iov_arr2[iovmax];
    char prefixes2[iovmax / 3 + 1][LONG_STR_SIZE + 3];
    bufWriteMetadata metadata2[1];

    replyIOV reply2;
    testOnlyInitReplyIOV(c, iovmax, iov_arr2, prefixes2, crlf, &reply2);
    testOnlyAddBufferToReplyIOV(c->flag.buf_encoded, c->buf, c->bufpos, &reply2, &metadata2[0]);
    ASSERT_EQ(reply2.iov_len_total, (ssize_t)(total_len - 1));
    ASSERT_EQ(*(char *)reply2.iov[0].iov_base, '5');

    /* Test 4: Last written buf/pos/data_len after 2nd invocation */
    testOnlySaveLastWrittenBuf(c, metadata2, 1, reply2.iov_len_total, 4); /* 4 more bytes has been written */
    ASSERT_EQ(c->io_last_written.buf, c->buf);
    ASSERT_EQ(c->io_last_written.bufpos, 0u);   /* incomplete write */
    ASSERT_EQ(c->io_last_written.data_len, 5u); /* 1 + 4 */

    /* Test 5: 3rd writevToclient invocation */
    struct iovec iov_arr3[iovmax];
    char prefixes3[iovmax / 3 + 1][LONG_STR_SIZE + 3];
    bufWriteMetadata metadata3[1];

    replyIOV reply3;
    testOnlyInitReplyIOV(c, iovmax, iov_arr3, prefixes3, crlf, &reply3);
    testOnlyAddBufferToReplyIOV(c->flag.buf_encoded, c->buf, c->bufpos, &reply3, &metadata3[0]);
    ASSERT_EQ(reply3.iov_len_total, (ssize_t)(total_len - 5));
    ASSERT_EQ(*(char *)reply3.iov[0].iov_base, 'e');

    /* Test 6: Last written buf/pos/data_len after 3rd invocation */
    testOnlySaveLastWrittenBuf(c, metadata3, 1, reply3.iov_len_total, reply3.iov_len_total); /* everything has been written */
    ASSERT_EQ(c->io_last_written.buf, c->buf);
    ASSERT_EQ(c->io_last_written.bufpos, c->bufpos);
    ASSERT_EQ(c->io_last_written.data_len, (size_t)total_len);

    decrRefCount(obj);

    releaseReplyReferences(c);
    freeReplyOffloadClient(c);
}

/* Helper: allocate a plain reply block with the given used/size and fill its
 * used bytes with `fill`. Caller adds it to a reply list owned by a client
 * created via createTestClient (freed by freeReplyOffloadClient). */
static clientReplyBlock *makePlainReplyBlock(size_t size, size_t used, char fill) {
    clientReplyBlock *blk = (clientReplyBlock *)zmalloc(sizeof(clientReplyBlock) + size);
    blk->size = size;
    blk->used = used;
    blk->flag.buf_encoded = 0;
    blk->last_header = NULL;
    memset(blk->buf, fill, used);
    return blk;
}

/* trimReplyUnusedTailSpace must not realloc the tail when the write bookmark
 * (io_last_written.buf) points at it, since freeing/moving it desyncs the
 * bookmark. The guard is pointer-based, so it fires regardless of io_write_state
 * (COMPLETED_IO or IDLE), and it allows the trim when the bookmark points
 * elsewhere. See https://github.com/valkey-io/valkey/pull/4060 */
TEST_F(NetworkingTest, TestTrimReplyGuardsIoLastWritten) {
    size_t alloc_size = PROTO_REPLY_CHUNK_BYTES * 2; /* waste > size/4, used small */

    /* --- Case 1: tail IS the bookmarked block, CLIENT_COMPLETED_IO -> refuse --- */
    {
        client *c = createTestClient();
        clientReplyBlock *blk = makePlainReplyBlock(alloc_size, 32, 'X');
        listAddNodeTail(c->reply, blk);
        c->reply_bytes = alloc_size;
        c->io_last_written.buf = blk->buf; /* bookmark on the tail */
        c->io_last_written.bufpos = blk->used;
        c->io_last_written.data_len = blk->used;
        c->io_write_state = CLIENT_COMPLETED_IO;

        testOnlyTrimReplyUnusedTailSpace(c);

        clientReplyBlock *after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_EQ(after->size, alloc_size);            /* not reallocated */
        ASSERT_EQ(c->io_last_written.buf, after->buf); /* bookmark still valid */
        freeReplyOffloadClient(c);
    }

    /* --- Case 2: tail IS the bookmarked block, CLIENT_IDLE -> still refuse ---
     * A partial main-thread write leaves the bookmark live (bufpos = 0 sentinel)
     * while the state is IDLE; the pointer guard must still protect the block. */
    {
        client *c = createTestClient();
        clientReplyBlock *blk = makePlainReplyBlock(alloc_size, 32, 'X');
        listAddNodeTail(c->reply, blk);
        c->reply_bytes = alloc_size;
        c->io_last_written.buf = blk->buf; /* bookmark on the tail */
        c->io_last_written.bufpos = 0;     /* partial-write sentinel */
        c->io_last_written.data_len = 16;
        c->io_write_state = CLIENT_IDLE;

        testOnlyTrimReplyUnusedTailSpace(c);

        clientReplyBlock *after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_EQ(after->size, alloc_size); /* not reallocated */
        freeReplyOffloadClient(c);
    }

    /* --- Case 3: bookmark points at a DIFFERENT block, CLIENT_COMPLETED_IO ->
     * proceed. The tail is not the bookmarked block, so trimming it is safe even
     * though an IO write just completed. --- */
    {
        client *c = createTestClient();
        clientReplyBlock *head = makePlainReplyBlock(64, 20, 'H'); /* bookmarked */
        clientReplyBlock *tail = makePlainReplyBlock(alloc_size, 32, 'T');
        listAddNodeTail(c->reply, head);
        listAddNodeTail(c->reply, tail);
        c->reply_bytes = head->size + tail->size;
        c->io_last_written.buf = head->buf; /* bookmark on the head, not the tail */
        c->io_last_written.bufpos = head->used;
        c->io_last_written.data_len = head->used;
        c->io_write_state = CLIENT_COMPLETED_IO;

        testOnlyTrimReplyUnusedTailSpace(c);

        clientReplyBlock *after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_LT(after->size, alloc_size); /* tail was trimmed */
        ASSERT_EQ(after->used, 32u);
        for (size_t i = 0; i < 32; i++) ASSERT_EQ(after->buf[i], 'T'); /* content preserved */
        freeReplyOffloadClient(c);
    }

    /* --- Case 4: no bookmark, CLIENT_IDLE -> proceed --- */
    {
        client *c = createTestClient();
        clientReplyBlock *blk = makePlainReplyBlock(alloc_size, 32, 'X');
        listAddNodeTail(c->reply, blk);
        c->reply_bytes = alloc_size;
        c->io_write_state = CLIENT_IDLE;
        resetLastWrittenBuf(c);

        testOnlyTrimReplyUnusedTailSpace(c);

        clientReplyBlock *after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_LT(after->size, alloc_size); /* trimmed */
        ASSERT_EQ(after->used, 32u);
        freeReplyOffloadClient(c);
    }
}

/* Even when the tail is not the bookmarked block, the trim must be refused while
 * CLIENT_PENDING_IO, because an IO thread is concurrently walking the reply list
 * and reallocating any block would race with it. */
TEST_F(NetworkingTest, TestTrimReplyRefusedWhilePendingIO) {
    client *c = createTestClient();
    size_t alloc_size = PROTO_REPLY_CHUNK_BYTES * 2;
    clientReplyBlock *blk = makePlainReplyBlock(alloc_size, 32, 'X');
    listAddNodeTail(c->reply, blk);
    c->reply_bytes = alloc_size;

    resetLastWrittenBuf(c);                /* no bookmark on the tail */
    c->io_write_state = CLIENT_PENDING_IO; /* IO thread actively writing */

    testOnlyTrimReplyUnusedTailSpace(c);

    clientReplyBlock *after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    ASSERT_EQ(after->size, alloc_size); /* not reallocated */
    freeReplyOffloadClient(c);
}

/* setDeferredReply's prev-merge (appending the length header into the node
 * *before* the placeholder) must be skipped when io_last_written points at that
 * prev node, and proceed when it points elsewhere. Guard is pointer-based. */
TEST_F(NetworkingTest, TestSetDeferredReplyPrevMergeGuardsIoLastWritten) {
    const char *hdr = "*2\r\n";
    const size_t hdr_len = 4;

    /* --- Case 1: prev IS the bookmarked block -> merge must be skipped --- */
    {
        client *c = createTestClient();
        /* prev block is bookmarked and has room to append the header. */
        clientReplyBlock *prev = makePlainReplyBlock(64, 10, 'P');
        listAddNodeTail(c->reply, prev);
        listAddNodeTail(c->reply, NULL); /* placeholder is the tail (no next) */
        c->reply_bytes = prev->size;
        listNode *placeholder = listLast(c->reply);

        c->io_last_written.buf = prev->buf; /* bookmark on prev */
        c->io_last_written.bufpos = prev->used;
        c->io_last_written.data_len = prev->used;
        c->io_write_state = CLIENT_COMPLETED_IO;

        setDeferredReply(c, placeholder, hdr, hdr_len);

        /* prev must be untouched: merge was refused, header went to a new node
         * filling the placeholder instead. */
        clientReplyBlock *prev_after = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
        ASSERT_EQ(prev_after, prev);
        ASSERT_EQ(prev_after->used, 10u);
        ASSERT_EQ(listLength(c->reply), 2u); /* placeholder filled, not deleted */
        clientReplyBlock *filled = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_EQ(filled->used, hdr_len);
        ASSERT_EQ(memcmp(filled->buf, hdr, hdr_len), 0);

        freeReplyOffloadClient(c);
    }

    /* --- Case 2: bookmark points elsewhere (none) -> prev-merge proceeds --- */
    {
        client *c = createTestClient();
        clientReplyBlock *prev = makePlainReplyBlock(64, 10, 'P');
        listAddNodeTail(c->reply, prev);
        listAddNodeTail(c->reply, NULL);
        c->reply_bytes = prev->size;
        listNode *placeholder = listLast(c->reply);

        c->io_write_state = CLIENT_COMPLETED_IO; /* non-PENDING; bookmark not on prev */
        resetLastWrittenBuf(c);

        setDeferredReply(c, placeholder, hdr, hdr_len);

        /* Header appended into prev; placeholder removed. */
        clientReplyBlock *prev_after = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
        ASSERT_EQ(prev_after, prev);
        ASSERT_EQ(prev_after->used, 10u + hdr_len);
        ASSERT_EQ(memcmp(prev_after->buf + 10, hdr, hdr_len), 0);
        ASSERT_EQ(listLength(c->reply), 1u);

        freeReplyOffloadClient(c);
    }
}

/* setDeferredReply's next-merge (memmove-ing the node *after* the placeholder to
 * prepend the length header) must be skipped when io_last_written points at that
 * next node, and proceed when it points elsewhere. Guard is pointer-based. */
TEST_F(NetworkingTest, TestSetDeferredReplyNextMergeGuardsIoLastWritten) {
    const char *hdr = "*2\r\n";
    const size_t hdr_len = 4;

    /* --- Case 1: next IS the bookmarked block -> next-merge must be skipped --- */
    {
        client *c = createTestClient();
        listAddNodeTail(c->reply, NULL); /* placeholder is the head (no prev) */
        listNode *placeholder = listFirst(c->reply);
        clientReplyBlock *next = makePlainReplyBlock(64, 10, 'Y');
        listAddNodeTail(c->reply, next);
        c->reply_bytes = next->size;

        c->io_last_written.buf = next->buf; /* bookmark on next */
        c->io_last_written.bufpos = next->used;
        c->io_last_written.data_len = next->used;
        c->io_write_state = CLIENT_COMPLETED_IO;

        setDeferredReply(c, placeholder, hdr, hdr_len);

        /* next must be untouched (no memmove): header went to a new node filling
         * the placeholder. */
        clientReplyBlock *next_after = (clientReplyBlock *)listNodeValue(listLast(c->reply));
        ASSERT_EQ(next_after, next);
        ASSERT_EQ(next_after->used, 10u);
        for (size_t i = 0; i < 10; i++) ASSERT_EQ(next_after->buf[i], 'Y');
        ASSERT_EQ(listLength(c->reply), 2u); /* placeholder filled, not deleted */
        clientReplyBlock *filled = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
        ASSERT_EQ(filled->used, hdr_len);
        ASSERT_EQ(memcmp(filled->buf, hdr, hdr_len), 0);

        freeReplyOffloadClient(c);
    }

    /* --- Case 2: bookmark points elsewhere (none) -> next-merge proceeds --- */
    {
        client *c = createTestClient();
        listAddNodeTail(c->reply, NULL);
        listNode *placeholder = listFirst(c->reply);
        clientReplyBlock *next = makePlainReplyBlock(64, 10, 'Y');
        listAddNodeTail(c->reply, next);
        c->reply_bytes = next->size;

        c->io_write_state = CLIENT_COMPLETED_IO; /* non-PENDING; bookmark not on next */
        resetLastWrittenBuf(c);

        setDeferredReply(c, placeholder, hdr, hdr_len);

        /* Header prepended into next (existing content shifted right); placeholder
         * removed. */
        clientReplyBlock *next_after = (clientReplyBlock *)listNodeValue(listFirst(c->reply));
        ASSERT_EQ(next_after, next);
        ASSERT_EQ(next_after->used, 10u + hdr_len);
        ASSERT_EQ(memcmp(next_after->buf, hdr, hdr_len), 0);
        for (size_t i = 0; i < 10; i++) ASSERT_EQ(next_after->buf[hdr_len + i], 'Y');
        ASSERT_EQ(listLength(c->reply), 1u);

        freeReplyOffloadClient(c);
    }
}

/* An IO thread can still be writing to a client whose read has completed but
 * not yet been processed. Finishing the read must keep the connection's update
 * state postponed for the write, otherwise TLS lets the IO thread's SSL_write
 * path modify the main thread's event loop. */
TEST_F(NetworkingTest, TestReadDoneKeepsPostponeWhileWritePending) {
    fakeConnection *fc = connCreateFake();
    fc->conn.state = CONN_STATE_CONNECTED;
    client *c = (client *)zcalloc(sizeof(client));
    c->conn = &fc->conn;
    c->io_read_state = CLIENT_COMPLETED_IO;
    c->io_write_state = CLIENT_PENDING_IO;
    c->nread = -1; /* EAGAIN on a connected socket: stop after handleReadResult */
    connSetPostponeUpdateState(c->conn, CONN_POSTPONE_READ | CONN_POSTPONE_WRITE);

    processClientIOReadsDone(c);

    ASSERT_EQ(c->io_read_state, CLIENT_IDLE);
    ASSERT_EQ(fc->postpone_state, CONN_POSTPONE_WRITE);
    ASSERT_TRUE(c->conn->flags & CONN_FLAG_POSTPONE_UPDATE_STATE);

    zfree(c);
    connFreeFake(fc);
}
