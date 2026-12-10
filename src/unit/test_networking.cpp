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
size_t testOnlyParseShortBulkLength(const char *header, size_t available, long long *length);
void parseMultibulkBuffer(client *c);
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

/* Exercise the actual parser with just a header, so its decoded length and
 * position are observable while it waits for the payload. */
static void checkBulkHeaderPrefixes(const char *header, size_t len) {
    for (size_t n = 0; n <= len; n++) {
        const char *cr = (const char *)memchr(header, '\r', n);
        int error = 0;
        size_t consumed = 0;
        long long length = -1;
        if (cr && (size_t)(cr - header) + 1 < n) {
            if (header[0] != '$') {
                error = READ_FLAGS_ERROR_MBULK_UNEXPECTED_CHARACTER;
            } else if (cr[1] != '\n') {
                error = READ_FLAGS_ERROR_INVALID_CRLF;
            } else if (!string2ll(header + 1, cr - (header + 1), &length) || length < 0) {
                error = READ_FLAGS_ERROR_MBULK_INVALID_BULK_LEN;
                length = -1;
            } else {
                consumed = cr - header + 2;
            }
        }
        /* A scalar success includes three-digit lengths, which the short decoder declines. */
        size_t digits = consumed && length < 100 ? consumed - 3 : 0;
        long long decoded = LLONG_MIN;
        EXPECT_EQ(digits, testOnlyParseShortBulkLength(header, n, &decoded));
        EXPECT_EQ(digits ? length : LLONG_MIN, decoded);

        client c = {};
        c.querybuf = sdscatlen(sdsnew("*1\r\n"), header, n);
        c.read_flags = READ_FLAGS_REPLICATED;
        parseMultibulkBuffer(&c);
        EXPECT_EQ(c.read_flags, READ_FLAGS_REPLICATED | error);
        EXPECT_EQ(c.bulklen, length);
        EXPECT_EQ(c.qb_pos, 4 + consumed);
        EXPECT_EQ(c.net_input_bytes_curr_cmd, 4 + consumed);
        EXPECT_EQ(c.qb_applied, 0u);
        zfree(c.argv);
        sdsfree(c.querybuf);
    }
}

TEST_F(NetworkingTest, ShortBulkHeadersMatchGeneralScanner) {
    char header[16];
    for (int length = 0; length <= 100; length++) {
        int n = snprintf(header, sizeof(header), "$%d\r\n", length);
        checkBulkHeaderPrefixes(header, n);
    }
    /* Include signs, leading zeros, non-ASCII bytes and malformed terminators. */
    checkBulkHeaderPrefixes("$-1\r\n", 5);
    for (int pos = 0; pos < 5; pos++) {
        for (int byte = 0; byte <= UCHAR_MAX; byte++) {
            memcpy(header, "$13\r\n", 5);
            header[pos] = (char)byte;
            checkBulkHeaderPrefixes(header, 5);
        }
    }
}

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

class ExecutorReplyTest : public NetworkingTest {
  protected:
    client *c;
    int saved_threads;

    void SetUp() override {
        NetworkingTest::SetUp();
        saved_threads = server.io_threads_num;
        server.io_threads_num = 2;
        c = createTestClient();
        c->flag.executor = 1;
        c->buf_usable_size = 4;
        memcpy(c->buf, "....#", 5); /* Guard the first byte outside the executor's arena. */
    }

    void TearDown() override {
        freeReplyOffloadClient(c);
        server.io_threads_num = saved_threads;
    }
};

TEST_F(ExecutorReplyTest, ExactArenaFitUpdatesPeak) {
    payloadHeader marker = {};
    c->last_header = &marker;
    ASSERT_EQ(0u, c->buf_peak);
    _addReplyToBufferOrList(c, "abcd", 4);
    EXPECT_EQ(4u, c->bufpos);
    EXPECT_EQ(4u, c->buf_peak);
    EXPECT_EQ(0, memcmp(c->buf, "abcd#", 5));
    EXPECT_EQ(&marker, c->last_header);
    EXPECT_EQ(0u, listLength(c->reply));
    EXPECT_EQ(0u, c->reply_bytes);
}

TEST_F(ExecutorReplyTest, OneByteSpillAndListPrecedence) {
    _addReplyToBufferOrList(c, "abc", 3);
    _addReplyToBufferOrList(c, "de", 2);
    ASSERT_EQ(1u, listLength(c->reply));
    clientReplyBlock *tail = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    EXPECT_EQ(1u, tail->used);
    EXPECT_EQ('e', tail->buf[0]);
    EXPECT_EQ(tail->size, c->reply_bytes);
    EXPECT_EQ(4u, c->bufpos);
    EXPECT_EQ(4u, c->buf_peak);
    EXPECT_EQ(0, memcmp(c->buf, "abcd#", 5));

    /* Give the arena room again while the plain list tail is still present. */
    c->buf_usable_size = 8;
    payloadHeader marker = {};
    c->last_header = &marker;
    _addReplyToBufferOrList(c, "", 0);
    EXPECT_EQ(&marker, c->last_header);
    EXPECT_EQ(1u, tail->used);
    EXPECT_EQ(5u, c->net_output_bytes_curr_cmd);

    _addReplyToBufferOrList(c, "fg", 2);
    EXPECT_EQ(nullptr, c->last_header);
    EXPECT_EQ(3u, tail->used);
    EXPECT_EQ(0, memcmp(tail->buf, "efg", 3));
    EXPECT_EQ(4u, c->bufpos);
    EXPECT_EQ(4u, c->buf_peak);
    EXPECT_EQ('#', c->buf[4]);
    EXPECT_EQ(1u, listLength(c->reply));
    EXPECT_EQ(tail->size, c->reply_bytes);
}

TEST_F(ExecutorReplyTest, DeferredHeaderAcrossBlockBoundary) {
    _addReplyToBufferOrList(c, "abcde", 5);
    ASSERT_EQ(1u, listLength(c->reply));
    clientReplyBlock *prev = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    prev->used = prev->size - 1;
    void *placeholder = addReplyDeferredLen(c);
    ASSERT_NE(nullptr, placeholder);
    _addReplyToBufferOrList(c, "body", 4);
    ASSERT_EQ(3u, listLength(c->reply));
    clientReplyBlock *next = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    EXPECT_EQ(prev->size + next->size, c->reply_bytes);

    setDeferredReply(c, placeholder, "*1\r\n", 4);
    ASSERT_EQ(2u, listLength(c->reply));
    EXPECT_EQ(prev->size, prev->used);
    EXPECT_EQ('*', prev->buf[prev->size - 1]);
    EXPECT_EQ(7u, next->used);
    EXPECT_EQ(0, memcmp(next->buf, "1\r\nbody", 7));
    EXPECT_EQ(prev->size + next->size, c->reply_bytes);

    /* Exercise the same one-byte remainder on the body side of the header. */
    next->used = next->size - 1;
    next->buf[next->used] = '#';
    _addReplyToBufferOrList(c, "h", 1);
    EXPECT_EQ(next->size, next->used);
    EXPECT_EQ('h', next->buf[next->size - 1]);
    EXPECT_EQ(2u, listLength(c->reply));
    EXPECT_EQ(prev->size + next->size, c->reply_bytes);

    next->used = next->size - 1;
    _addReplyToBufferOrList(c, "ij", 2);
    ASSERT_EQ(3u, listLength(c->reply));
    clientReplyBlock *last = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    EXPECT_EQ(next->size, next->used);
    EXPECT_EQ('i', next->buf[next->size - 1]);
    EXPECT_EQ(1u, last->used);
    EXPECT_EQ('j', last->buf[0]);
    EXPECT_EQ(prev->size + next->size + last->size, c->reply_bytes);
    EXPECT_EQ(16u, c->net_output_bytes_curr_cmd);
}

TEST_F(ExecutorReplyTest, OneFreeByteInBothDeferredNeighbors) {
    _addReplyToBufferOrList(c, "abcde", 5);
    ASSERT_EQ(1u, listLength(c->reply));
    clientReplyBlock *prev = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    prev->used = prev->size - 1;
    listNode *placeholder = (listNode *)addReplyDeferredLen(c);
    ASSERT_NE(nullptr, placeholder);
    _addReplyToBufferOrList(c, "b", 1);
    ASSERT_EQ(3u, listLength(c->reply));
    clientReplyBlock *next = (clientReplyBlock *)listNodeValue(listLast(c->reply));
    next->used = next->size - 1;

    /* The three remaining header bytes need their own block. */
    setDeferredReply(c, placeholder, "*1\r\n", 4);
    ASSERT_EQ(3u, listLength(c->reply));
    clientReplyBlock *header = (clientReplyBlock *)listNodeValue(placeholder);
    ASSERT_NE(nullptr, header);
    EXPECT_EQ(prev->size, prev->used);
    EXPECT_EQ('*', prev->buf[prev->size - 1]);
    EXPECT_EQ(3u, header->used);
    EXPECT_EQ(0, memcmp(header->buf, "1\r\n", 3));
    EXPECT_EQ(next->size - 1, next->used);
    EXPECT_EQ('b', next->buf[0]);
    EXPECT_EQ(prev->size + header->size + next->size, c->reply_bytes);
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

/* addReplyBulk() writes a whole bulk reply in one append when it fits the plain static buffer. These tests
 * hold it to the three-step sequence it replaces (addReplyBulkLen, addReply, addReplyProto) on an identical
 * client: same bytes in the same places, same accounting. Each fused case also counts the appends the reply
 * took, so a test fails if fusion stops, and each routing case fails if its guard is removed. */
extern "C" void createSharedObjects(void);

/* Every reply append records the reply offset first, so counting reqresSaveClientReplyOffset() calls on one
 * client counts its appends. When publish_after_bufpos is set, the append that finds the watched client's
 * buffer grown past it also publishes the completion of an earlier write still with an IO thread: the moment
 * the header of a reply is already in the buffer, which is when an IO thread may finish. */
static client *watched_client = NULL;
static int watched_appends = 0;
static long publish_after_bufpos = -1;

static void countReplyAppend(client *c) {
    if (c == watched_client) {
        watched_appends++;
        if (publish_after_bufpos >= 0 && (long)c->bufpos > publish_after_bufpos &&
            c->io_write_state == CLIENT_PENDING_IO) {
            c->io_write_state = CLIENT_COMPLETED_IO;
            publish_after_bufpos = -1;
        }
    }
    __real_reqresSaveClientReplyOffset(c);
}

class AddReplyBulkTest : public NetworkingTest {
  protected:
    MockValkey mock;
    int saved_copy_avoid_mode, saved_io_threads_num, saved_min_io_threads, saved_min_size, saved_min_size_threaded;
    int saved_engaged, saved_floor, saved_active_io_threads;
    user *saved_default_user;
    user nopass_user;

    void SetUp() override {
        NetworkingTest::SetUp();
        if (shared.ok == NULL) createSharedObjects();
        saved_copy_avoid_mode = server.copy_avoid_mode;
        saved_io_threads_num = server.io_threads_num;
        saved_min_io_threads = server.min_io_threads_copy_avoid;
        saved_min_size = server.min_string_size_copy_avoid;
        saved_min_size_threaded = server.min_string_size_copy_avoid_threaded;
        saved_engaged = server.copy_avoid_engaged;
        saved_floor = server.copy_avoid_current_floor;
        saved_active_io_threads = server.active_io_threads_num;
        server.io_threads_num = 1;
        server.active_io_threads_num = 1; /* a completed write is not handed to an IO thread again */
        server.copy_avoid_mode = COPY_AVOID_MODE_OFF;
        /* The reply list path checks authRequired(), which reads DefaultUser. */
        saved_default_user = DefaultUser;
        memset(&nopass_user, 0, sizeof(nopass_user));
        nopass_user.flags = USER_FLAG_NOPASS;
        DefaultUser = &nopass_user;
        watched_client = NULL;
        publish_after_bufpos = -1;
        EXPECT_CALL(mock, reqresSaveClientReplyOffset(_)).WillRepeatedly(Invoke(countReplyAppend));
    }
    void TearDown() override {
        server.copy_avoid_mode = saved_copy_avoid_mode;
        server.io_threads_num = saved_io_threads_num;
        server.min_io_threads_copy_avoid = saved_min_io_threads;
        server.min_string_size_copy_avoid = saved_min_size;
        server.min_string_size_copy_avoid_threaded = saved_min_size_threaded;
        server.copy_avoid_engaged = saved_engaged;
        server.copy_avoid_current_floor = saved_floor;
        server.active_io_threads_num = saved_active_io_threads;
        server.debug_client_enforce_reply_list = 0;
        DefaultUser = saved_default_user;
        watched_client = NULL;
        publish_after_bufpos = -1;
    }

    static client *newClient(void) {
        client *c = createTestClient();
        c->flag.pending_write = 1; /* keep it off server.clients_pending_write, which these tests lack */
        return c;
    }
    static void releaseClient(client *c) {
        releaseReplyReferences(c);
        if (c->deferred_reply) listRelease(c->deferred_reply);
        freeReplyOffloadClient(c);
    }
    /* addReplyBulk() on c, returning the number of reply appends it made. */
    static int bulk(client *c, robj *obj) {
        watched_client = c;
        watched_appends = 0;
        addReplyBulk(c, obj);
        watched_client = NULL;
        return watched_appends;
    }
    /* The parent's addReplyBulk() for a reply that copy avoidance does not take. */
    static void threeStep(client *c, robj *obj) {
        watched_client = c;
        addReplyBulkLen(c, obj);
        addReply(c, obj);
        addReplyProto(c, "\r\n", 2);
        watched_client = NULL;
    }
    /* All bytes of the blocks of l, in order; NULL placeholders contribute nothing. */
    static sds listBytes(list *l) {
        sds s = sdsempty();
        if (!l) return s;
        listIter li;
        listNode *ln;
        listRewind(l, &li);
        while ((ln = listNext(&li))) {
            clientReplyBlock *b = (clientReplyBlock *)listNodeValue(ln);
            if (b) s = sdscatlen(s, b->buf, b->used);
        }
        return s;
    }
    static void expectSameList(list *x, list *y) {
        sds a = listBytes(x), b = listBytes(y);
        EXPECT_EQ(sdslen(a), sdslen(b));
        if (sdslen(a) == sdslen(b)) {
            EXPECT_EQ(0, memcmp(a, b, sdslen(a)));
        }
        sdsfree(a);
        sdsfree(b);
    }
    static void expectSame(client *a, client *b) {
        ASSERT_EQ(a->bufpos, b->bufpos);
        EXPECT_EQ(0, memcmp(a->buf, b->buf, a->bufpos));
        EXPECT_EQ(a->buf_peak, b->buf_peak);
        EXPECT_EQ(a->net_output_bytes_curr_cmd, b->net_output_bytes_curr_cmd);
        EXPECT_EQ(a->net_output_bytes, b->net_output_bytes);
        EXPECT_EQ(a->flag.buffered_reply, b->flag.buffered_reply);
        EXPECT_EQ(a->flag.buf_encoded, b->flag.buf_encoded);
        EXPECT_EQ(a->flag.close_asap, b->flag.close_asap);
        EXPECT_EQ((int)a->io_write_state, (int)b->io_write_state);
        EXPECT_EQ(listLength(a->reply), listLength(b->reply));
        expectSameList(a->reply, b->reply);
        EXPECT_EQ(a->reply_bytes, b->reply_bytes);
        EXPECT_EQ(a->deferred_reply_bytes, b->deferred_reply_bytes);
        expectSameList(a->deferred_reply, b->deferred_reply);
    }
    /* A string of len bytes 'a'..'z' repeating, with a NUL at every 7th byte so comparisons stay binary. */
    static robj *value(size_t len, int raw) {
        char *v = (char *)zmalloc(len + 1);
        for (size_t i = 0; i < len; i++) v[i] = (i % 7 == 6) ? '\0' : (char)('a' + i % 26);
        robj *o = raw ? createRawStringObject(v, len) : createStringObject(v, len);
        zfree(v);
        return o;
    }
    /* "$<len>\r\n<value>\r\n" for o. */
    static sds frame(robj *o) {
        size_t len = sdslen((sds)objectGetVal(o));
        sds s = sdscatfmt(sdsempty(), "$%U\r\n", (unsigned long long)len);
        s = sdscatlen(s, objectGetVal(o), len);
        return sdscatlen(s, "\r\n", 2);
    }
};

TEST_F(AddReplyBulkTest, AddReplyBulkMatchesThreeStepPath) {
    const size_t lens[] = {0, 1, 9, 10, 31, 32, 99, 100, 128, 1000};
    for (int raw = 0; raw <= 1; raw++) {
        for (size_t i = 0; i < sizeof(lens) / sizeof(lens[0]); i++) {
            size_t len = lens[i];
            client *a = newClient();
            client *b = newClient();
            robj *o = value(len, raw);
            EXPECT_EQ(bulk(a, o), 1);
            threeStep(b, o);
            expectSame(a, b);
            sds expect = frame(o);
            ASSERT_EQ((size_t)a->bufpos, sdslen(expect));
            EXPECT_EQ(0, memcmp(a->buf, expect, sdslen(expect)));
            EXPECT_EQ(listLength(a->reply), 0u);
            /* A second reply goes after the first. */
            EXPECT_EQ(bulk(a, o), 1);
            threeStep(b, o);
            expectSame(a, b);
            sdsfree(expect);
            decrRefCount(o);
            releaseClient(a);
            releaseClient(b);
        }
    }
}

TEST_F(AddReplyBulkTest, AddReplyBulkAtBufferBoundary) {
    robj *o = value(128, 0);
    const size_t reply = 4 + 2 + 128 + 2; /* "$128\r\n" + payload + CRLF */
    /* room == reply: one append fills the buffer. Any less room: the three-step split. */
    const size_t shorts[] = {0, 1, 2, 5, 6, 7, reply - 3, reply - 2, reply - 1};
    for (size_t i = 0; i < sizeof(shorts) / sizeof(shorts[0]); i++) {
        size_t s = shorts[i];
        client *a = newClient();
        client *b = newClient();
        size_t fill = a->buf_usable_size - (reply - s);
        char *pad = (char *)zmalloc(fill);
        memset(pad, '+', fill);
        _addReplyToBufferOrList(a, pad, fill);
        _addReplyToBufferOrList(b, pad, fill);
        zfree(pad);
        int appends = bulk(a, o);
        threeStep(b, o);
        expectSame(a, b);
        if (s == 0) {
            EXPECT_EQ(appends, 1);
            EXPECT_EQ((size_t)a->bufpos, a->buf_usable_size);
            EXPECT_EQ(listLength(a->reply), 0u);
        } else {
            EXPECT_EQ(appends, 3);
            EXPECT_EQ(listLength(a->reply), 1u);
        }
        releaseClient(a);
        releaseClient(b);
    }
    decrRefCount(o);
}

TEST_F(AddReplyBulkTest, AddReplyBulkFallbacks) {
    robj *small = value(128, 0);
    sds small_frame = frame(small);
    /* Reply list already in use, static buffer full. */
    {
        client *a = newClient();
        client *b = newClient();
        size_t big_len = a->buf_usable_size + 10;
        char *big = (char *)zmalloc(big_len);
        memset(big, '-', big_len);
        _addReplyToBufferOrList(a, big, big_len);
        _addReplyToBufferOrList(b, big, big_len);
        zfree(big);
        ASSERT_EQ(listLength(a->reply), 1u);
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        expectSame(a, b);
        releaseClient(a);
        releaseClient(b);
    }
    /* Reply list in use with room left in the static buffer: a pending aggregate length is a NULL node at the
     * list head, and its elements must follow it on the wire, not land in the buffer ahead of it. */
    {
        client *a = newClient();
        client *b = newClient();
        void *na = addReplyDeferredLen(a);
        void *nb = addReplyDeferredLen(b);
        ASSERT_EQ(a->bufpos, 0u);
        ASSERT_EQ(listLength(a->reply), 1u);
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        setDeferredArrayLen(a, na, 1);
        setDeferredArrayLen(b, nb, 1);
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        sds wire = listBytes(a->reply);
        sds expect = sdscatsds(sdsnew("*1\r\n"), small_frame);
        ASSERT_EQ(sdslen(wire), sdslen(expect));
        EXPECT_EQ(0, memcmp(wire, expect, sdslen(expect)));
        sdsfree(wire);
        sdsfree(expect);
        releaseClient(a);
        releaseClient(b);
    }
    /* Debug knob that forces the reply list. */
    {
        server.debug_client_enforce_reply_list = 1;
        client *a = newClient();
        client *b = newClient();
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        EXPECT_EQ(listLength(a->reply), 1u);
        releaseClient(a);
        releaseClient(b);
        server.debug_client_enforce_reply_list = 0;
    }
    /* Integer-encoded value. */
    {
        robj *n = createStringObjectFromLongLong(1234567);
        ASSERT_EQ((int)n->encoding, OBJ_ENCODING_INT);
        client *a = newClient();
        client *b = newClient();
        bulk(a, n);
        threeStep(b, n);
        expectSame(a, b);
        ASSERT_EQ(a->bufpos, 13u);
        EXPECT_EQ(0, memcmp(a->buf, "$7\r\n1234567\r\n", 13));
        decrRefCount(n);
        releaseClient(a);
        releaseClient(b);
    }
    /* Deferred reply buffer active: the reply goes to the deferred list. */
    {
        client *a = newClient();
        client *b = newClient();
        client *both[] = {a, b};
        for (int i = 0; i < 2; i++) {
            client *c = both[i];
            c->deferred_reply = listCreate();
            listSetFreeMethod(c->deferred_reply, freeClientReplyValue);
            c->deferred_reply_bytes = 0;
        }
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        EXPECT_EQ(listLength(a->deferred_reply), 1u);
        releaseClient(a);
        releaseClient(b);
    }
    /* CLIENT REPLY OFF: nothing is written. */
    {
        client *a = newClient();
        client *b = newClient();
        a->flag.reply_off = 1;
        b->flag.reply_off = 1;
        bulk(a, small);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        releaseClient(a);
        releaseClient(b);
    }
    /* close_after_reply: the client may still be prepared, but nothing more is written. */
    {
        client *a = newClient();
        client *b = newClient();
        a->flag.close_after_reply = 1;
        b->flag.close_after_reply = 1;
        bulk(a, small);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        EXPECT_EQ(listLength(a->reply), 0u);
        releaseClient(a);
        releaseClient(b);
    }
    /* A push to the client running the command (publish to self) waits in the pending push list until after
     * the command's reply. */
    {
        list *saved_pending = server.pending_push_messages;
        client *saved_current = ectx->current_client, *saved_executing = ectx->executing_client;
        server.pending_push_messages = listCreate();
        listSetFreeMethod(server.pending_push_messages, freeClientReplyValue);
        client *a = newClient();
        client *b = newClient();
        a->flag.pushing = 1;
        b->flag.pushing = 1;
        ectx->current_client = ectx->executing_client = a;
        EXPECT_EQ(bulk(a, small), 3);
        sds pushed_a = listBytes(server.pending_push_messages);
        listEmpty(server.pending_push_messages);
        ectx->current_client = ectx->executing_client = b;
        threeStep(b, small);
        sds pushed_b = listBytes(server.pending_push_messages);
        listEmpty(server.pending_push_messages);
        ectx->current_client = saved_current;
        ectx->executing_client = saved_executing;
        expectSame(a, b);
        EXPECT_EQ(a->bufpos, 0u);
        ASSERT_EQ(sdslen(pushed_a), sdslen(small_frame));
        EXPECT_EQ(0, memcmp(pushed_a, small_frame, sdslen(small_frame)));
        ASSERT_EQ(sdslen(pushed_b), sdslen(pushed_a));
        EXPECT_EQ(0, memcmp(pushed_a, pushed_b, sdslen(pushed_a)));
        sdsfree(pushed_a);
        sdsfree(pushed_b);
        listRelease(server.pending_push_messages);
        server.pending_push_messages = saved_pending;
        /* Control: a push to another client is written to its buffer at once. */
        a->flag.pushing = 0;
        b->flag.pushing = 0;
        releaseClient(a);
        releaseClient(b);
        a = newClient();
        b = newClient();
        a->flag.pushing = 1;
        b->flag.pushing = 1;
        bulk(a, small);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_EQ((size_t)a->bufpos, sdslen(small_frame));
        releaseClient(a);
        releaseClient(b);
    }
    /* Encoded buffer (a string reference already in it): plain bytes follow under their own header. */
    {
        server.copy_avoid_mode = COPY_AVOID_MODE_STATIC;
        server.io_threads_num = 1;
        server.min_io_threads_copy_avoid = 0;
        server.min_string_size_copy_avoid = 1000;
        robj *large = value(2000, 1);
        client *a = newClient();
        client *b = newClient();
        bulk(a, large); /* copy avoidance takes it: a string reference */
        bulk(b, large);
        ASSERT_TRUE(a->flag.buf_encoded);
        EXPECT_EQ(large->refcount, 3u);
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        expectSame(a, b);
        releaseClient(a);
        releaseClient(b);
        EXPECT_EQ(large->refcount, 1u);
        decrRefCount(large);
    }
    sdsfree(small_frame);
    decrRefCount(small);
}

/* An empty buffer takes its encoding from the header's append, which asks whether plain buffers may carry
 * references (isCopyAvoidPreferred(c, NULL)), a separate question from whether this value goes by reference.
 * The node must choose as the parent does, so that a later value sent by reference lands in the same buffer. */
TEST_F(AddReplyBulkTest, AddReplyBulkEmptyBufferEncoding) {
    robj *later = value(128, 1); /* RAW: goes by reference once copy avoidance applies to it */
    /* Static policy from a thread count: a small EMBSTR value is not sent by reference, but the buffer is
     * encoded. */
    {
        server.copy_avoid_mode = COPY_AVOID_MODE_STATIC;
        server.io_threads_num = 1;
        server.min_io_threads_copy_avoid = 1;
        robj *small = value(1, 0);
        client *a = newClient();
        client *b = newClient();
        EXPECT_EQ(bulk(a, small), 3);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_TRUE(a->flag.buf_encoded);
        bulk(a, later);
        bulk(b, later);
        expectSame(a, b);
        EXPECT_EQ(listLength(a->reply), 0u);
        releaseClient(a);
        releaseClient(b);
        decrRefCount(small);
    }
    /* Adaptive policy engaged: a RAW value below the floor is copied, but the buffer is encoded. */
    {
        server.copy_avoid_mode = COPY_AVOID_MODE_ADAPTIVE;
        server.copy_avoid_engaged = 1;
        server.copy_avoid_current_floor = 100;
        robj *below = value(50, 1);
        client *a = newClient();
        client *b = newClient();
        EXPECT_EQ(bulk(a, below), 3);
        threeStep(b, below);
        expectSame(a, b);
        EXPECT_TRUE(a->flag.buf_encoded);
        bulk(a, later);
        bulk(b, later);
        expectSame(a, b);
        EXPECT_EQ(listLength(a->reply), 0u);
        releaseClient(a);
        releaseClient(b);
        decrRefCount(below);
    }
    /* A buffer already holding plain bytes stays plain when the policy changes: still one append. */
    {
        server.copy_avoid_mode = COPY_AVOID_MODE_OFF;
        robj *small = value(1, 0);
        client *a = newClient();
        client *b = newClient();
        _addReplyToBufferOrList(a, "+OK\r\n", 5);
        _addReplyToBufferOrList(b, "+OK\r\n", 5);
        server.copy_avoid_mode = COPY_AVOID_MODE_STATIC;
        server.io_threads_num = 1;
        server.min_io_threads_copy_avoid = 1;
        EXPECT_EQ(bulk(a, small), 1);
        threeStep(b, small);
        expectSame(a, b);
        EXPECT_FALSE(a->flag.buf_encoded);
        releaseClient(a);
        releaseClient(b);
        decrRefCount(small);
    }
    decrRefCount(later);
}

/* An earlier write of the client's plain buffer is still with an IO thread (a lazy write) when the reply is
 * added. The parent reconciles its completion in whichever of its three preparations first sees it. */
TEST_F(AddReplyBulkTest, AddReplyBulkLazyWriteCompletion) {
    robj *o = value(1, 0);
    /* 0: completed before the call, 1: completes once the header is in the buffer, 2: still pending at return */
    for (int when = 0; when <= 2; when++) {
        client *a = newClient();
        client *b = newClient();
        fakeConnection *fa = connCreateFake();
        fakeConnection *fb = connCreateFake();
        fa->conn.state = CONN_STATE_CONNECTED;
        fb->conn.state = CONN_STATE_CONNECTED;
        a->conn = &fa->conn;
        b->conn = &fb->conn;
        client *both[] = {a, b};
        for (int i = 0; i < 2; i++) {
            client *c = both[i];
            _addReplyToBufferOrList(c, "+OK\r\n", 5);
            c->io_last_bufpos = 5;
            c->write_flags = WRITE_FLAGS_LAZY;
            c->nwritten = 5;
            c->io_last_written.buf = c->buf;
            c->io_last_written.bufpos = 5;
            c->io_last_written.data_len = 5;
            c->io_write_state = when == 0 ? CLIENT_COMPLETED_IO : CLIENT_PENDING_IO;
        }
        publish_after_bufpos = when == 1 ? 5 : -1;
        int appends = bulk(a, o);
        publish_after_bufpos = when == 1 ? 5 : -1;
        threeStep(b, o);
        publish_after_bufpos = -1;
        expectSame(a, b);
        EXPECT_EQ(appends, when == 0 ? 1 : 3);
        EXPECT_EQ(a->net_output_bytes, when == 2 ? 0u : 5u);
        EXPECT_EQ((int)a->io_write_state, when == 2 ? (int)CLIENT_PENDING_IO : (int)CLIENT_IDLE);
        for (int i = 0; i < 2; i++) {
            both[i]->io_write_state = CLIENT_IDLE;
            both[i]->conn = (connection *)both[i];
        }
        releaseClient(a);
        releaseClient(b);
        connFreeFake(fa);
        connFreeFake(fb);
    }
    decrRefCount(o);
}
