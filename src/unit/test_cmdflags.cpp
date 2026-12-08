/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include "fake_connection.hpp"

extern "C" {
#include "server.h"
}
extern hashtableType commandSetType;
extern hashtableType originalCommandSetType;


class CmdFlagsTest : public ::testing::Test {
  protected:
    pthread_t saved_thread = server.main_thread_id;
    int saved_threads = server.io_threads_num;
    int saved_cluster = server.cluster_enabled;
    uint64_t saved_gen = server.commands_gen;
    hashtableType *saved_type = hashtableGetType(server.commands);
    hashtableType counting_type = commandSetType;
    serverCommand module_cmd = {};

    static void SetUpTestSuite() {
        /* Populate once because each call allocates names and subcommand tables on shared static commands. */
        server.commands = hashtableCreate(&commandSetType);
        server.orig_commands = hashtableCreate(&originalCommandSetType);
        populateCommandTable();
    }

    void SetUp() override {
        server.main_thread_id = pthread_self();
        server.io_threads_num = 1;
        server.cluster_enabled = 0;
        server.commands_gen = 17;
    }

    void TearDown() override {
        hashtableSetType(server.commands, saved_type);
        if (module_cmd.current_name) {
            void *entry;
            if (hashtableFind(server.commands, module_cmd.current_name, &entry) && entry == &module_cmd) {
                hashtableDelete(server.commands, module_cmd.current_name);
            }
            sdsfree(module_cmd.current_name);
        }
        server.main_thread_id = saved_thread;
        server.io_threads_num = saved_threads;
        server.cluster_enabled = saved_cluster;
        server.commands_gen = saved_gen;
    }
};


TEST_F(CmdFlagsTest, TestWriteFirstkeyOnly) {
    /* Each command with this flag is explicitly listed here to ensure:
     *   - new commands are not mistakenly detected as write firstkey only
     *   - commands which should be write firstkey only are detected. */
    const char *const writeFirstkeyCommands[] = {
        "bitop", "geosearchstore", "pfmerge", "sdiffstore", "sinterstore",
        "sunionstore", "zdiffstore", "zinterstore", "zrangestore", "zunionstore"};
    int expectedCount = sizeof(writeFirstkeyCommands) / sizeof(char *);

    int count = 0;

    hashtableIterator iter;
    hashtableInitIterator(&iter, server.commands, 0);
    struct serverCommand *c;
    while (hashtableNext(&iter, (void **)&c)) {
        if (c->flags & CMD_WRITE_FIRSTKEY_ONLY) {
            count++;
            bool found = false;
            for (int i = 0; i < expectedCount; i++) {
                if (strcmp(c->declared_name, writeFirstkeyCommands[i]) == 0) {
                    found = true;
                    break;
                }
            }
            EXPECT_TRUE(found);
        }
    }
    hashtableCleanupIterator(&iter);

    EXPECT_EQ(count, expectedCount);
}

TEST_F(CmdFlagsTest, PipelinePreparationMatchesIndividualLookups) {
    const char *args[][3] = {
        {"GET", "a"}, {"TTL", "b"}, {"GET"}, {"TTL", "c"}, {"GET", "d"},
        {"gEt", "e"}, {"GEX", "f"}, {"CONFIG"}, {"CONFIG", "GET", "hz"},
        {"CONFIG", "HELP"}, {"GET"}, /* trailing partial command */
    };
    const int count = sizeof(args) / sizeof(args[0]);
    robj *argv[count][3] = {};
    parsedCommand batch[count] = {};
    parsedCommand individual[count] = {};
    for (int i = 0; i < count; i++) {
        parsedCommand *p = &batch[i];
        p->argv = argv[i];
        while (p->argc < 3 && args[i][p->argc]) {
            const char *arg = args[i][p->argc];
            p->argv[p->argc++] = createStringObject(arg, strlen(arg));
        }
        p->slot = -1;
        if (i < count - 1) p->read_flags = READ_FLAGS_PARSING_COMPLETED;
        individual[i] = *p;
    }

    client c = {};
    c.cmd_queue.cmds = batch;
    c.cmd_queue.len = count;
    consumeCommandQueue(&c);
    prepareCommandQueue(&c);

    for (int i = 0; i < count; i++) {
        SCOPED_TRACE(i);
        prepareParsedCommand(&individual[i]);
        EXPECT_EQ(individual[i].cmd, c.parsed_cmd);
        EXPECT_EQ(individual[i].cmd_gen, c.parsed_cmd_gen);
        EXPECT_EQ(individual[i].slot, c.slot);
        EXPECT_EQ(individual[i].read_flags, c.read_flags);
        c.read_flags = 0;
        consumeCommandQueue(&c);
        for (int j = 0; j < batch[i].argc; j++) decrRefCount(argv[i][j]);
    }
}

static int command_table_probes;

static uint64_t countCommandTableProbe(const void *key) {
    command_table_probes++;
    return commandSetType.hashFunction(key);
}

TEST_F(CmdFlagsTest, CachedGetIsLookedUpAgainAfterCommandRemoval) {
    serverCommand *get = lookupCommandByCString("get");
    ASSERT_NE(get, nullptr);
    module_cmd.flags = CMD_MODULE;
    module_cmd.current_name = sdsnew("test.unload");
    ASSERT_TRUE(hashtableAdd(server.commands, &module_cmd));

    robj *key = createStringObject("k", 1);
    robj *first[] = {createStringObject("GET", 3), key};
    robj *repeat[] = {createStringObject("GET", 3), key};
    parsedCommand queued = {};
    queued.argv = repeat;
    queued.argc = 2;
    queued.read_flags = READ_FLAGS_PARSING_COMPLETED;
    client c = {};
    c.argv = first;
    c.argc = 2;
    c.read_flags = READ_FLAGS_PARSING_COMPLETED;
    c.cmd_queue.cmds = &queued;
    c.cmd_queue.len = 1;

    /* GET keeps the same command pointer across unload. Count table probes to
     * distinguish a cache hit during preparation from a fresh lookup at dispatch. */
    counting_type.hashFunction = countCommandTableProbe;
    hashtableSetType(server.commands, &counting_type);
    command_table_probes = 0;
    prepareCommandQueue(&c);
    EXPECT_EQ(resolvePreparedCommand(&c), get);
    EXPECT_EQ(command_table_probes, 1);
    EXPECT_EQ(queued.cmd, get);
    EXPECT_EQ(queued.cmd_gen, commandsGeneration());

    EXPECT_TRUE(hashtableDelete(server.commands, module_cmd.current_name));
    commandTableEntriesRemoved();
    EXPECT_TRUE(consumeCommandQueue(&c));
    EXPECT_NE(c.parsed_cmd_gen, commandsGeneration());
    command_table_probes = 0;
    EXPECT_EQ(resolvePreparedCommand(&c), get);
    EXPECT_EQ(command_table_probes, 1);
    EXPECT_EQ(c.parsed_cmd_gen, commandsGeneration());

    decrRefCount(first[0]);
    decrRefCount(repeat[0]);
    decrRefCount(key);
}

/* Command execution is stubbed, so the only successful keyspace finds during
 * processInputBuffer are the queue's incremental finds. */
static int prefetch_hits;

static bool countPrefetchHit(hashtable *, void *) {
    prefetch_hits++;
    return true;
}

static void checkPingLookahead(client *c) {
    EXPECT_EQ(c->parsed_cmd->proc, pingCommand);
    ASSERT_EQ(c->cmd_queue.len - c->cmd_queue.off, 3);
    parsedCommand *queued = c->cmd_queue.cmds + c->cmd_queue.off;
    EXPECT_EQ(queued[0].cmd->proc, syncCommand);
    EXPECT_EQ(queued[1].cmd->proc, msetCommand);
    EXPECT_EQ(queued[2].cmd->proc, mgetCommand);
    EXPECT_TRUE(queued[0].read_flags & READ_FLAGS_PREFETCHED);
    EXPECT_FALSE(queued[1].read_flags & READ_FLAGS_PREFETCHED);
    EXPECT_FALSE(queued[2].read_flags & READ_FLAGS_PREFETCHED);
}

static void refuseSyncWithPendingOutput(client *c) {
    EXPECT_EQ(prefetch_hits, 0);
    /* SYNC and PSYNC initialize replication data before refusing pending output. */
    initClientReplicationData(c);
}

static void checkMsetLookahead(client *c) {
    EXPECT_EQ(c->parsed_cmd->proc, msetCommand);
    ASSERT_EQ(c->cmd_queue.len - c->cmd_queue.off, 1);
    EXPECT_TRUE(c->cmd_queue.cmds[c->cmd_queue.off].read_flags & READ_FLAGS_PREFETCHED);
    EXPECT_EQ(prefetch_hits, 4); /* Both keys for MSET and both keys for MGET. */
}

static void checkSyncPrefetchBoundary(const char *handshake) {
    user default_user = {};
    user *saved_user = DefaultUser;
    list empty_modules = {};
    list *saved_modules = modules;
    int saved_bits = server.keyspace_shard_bits;
    int saved_batch = server.prefetch_batch_max_size;
    long long saved_bulk_len = server.proto_max_bulk_len;
    default_user.flags = USER_FLAG_NOPASS;
    DefaultUser = &default_user;
    modules = &empty_modules;
    server.keyspace_shard_bits = 1;
    server.prefetch_batch_max_size = 16;
    server.proto_max_bulk_len = 1024;

    hashtableType type = kvstoreKeysHashtableType;
    type.validateEntry = countPrefetchHit;
    serverDb db = {};
    db.keys = kvstoreCreate(&type, server.keyspace_shard_bits, KVSTORE_ALLOCATE_HASHTABLES_ON_DEMAND);
    const char *names[] = {"a", "b"};
    for (int i = 0; i < 2; i++) {
        sds key = sdsnew(names[i]);
        robj *value = createStringObjectWithKeyAndExpire("old", 3, key, -1);
        EXPECT_TRUE(kvstoreHashtableAdd(db.keys, getKVStoreIndexForKey(key), value));
        sdsfree(key);
    }

    fakeConnection *conn = connCreateFake();
    client c = {};
    c.conn = &conn->conn;
    c.db = &db;
    c.bulklen = -1;
    c.deferred_reply_bytes = ULLONG_MAX;
    c.querybuf = sdscatprintf(sdsempty(), "*1\r\n$4\r\nPING\r\n%s"
                                         "*5\r\n$4\r\nMSET\r\n$1\r\na\r\n$1\r\nx\r\n$1\r\nb\r\n$1\r\ny\r\n"
                                         "*3\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n", handshake);
    EXPECT_TRUE(canRouteMultiKeyCommand(&c));
    prefetch_hits = 0;
    MockValkey mock;
    EXPECT_CALL(mock, processCommand(&c))
        .WillOnce(DoAll(Invoke(checkPingLookahead), Return(C_OK)))
        .WillOnce(DoAll(Invoke(refuseSyncWithPendingOutput), Return(C_OK)))
        .WillOnce(DoAll(Invoke(checkMsetLookahead), Return(C_OK)))
        .WillOnce(Return(C_OK));
    EXPECT_EQ(processInputBuffer(&c), C_OK);

    freeClientReplicationData(&c);
    discardCommandQueue(&c);
    sdsfree(c.querybuf);
    connFreeFake(conn);
    kvstoreRelease(db.keys);
    server.proto_max_bulk_len = saved_bulk_len;
    server.prefetch_batch_max_size = saved_batch;
    server.keyspace_shard_bits = saved_bits;
    modules = saved_modules;
    DefaultUser = saved_user;
}

TEST_F(CmdFlagsTest, QueuePrefetchStopsAtSync) {
    checkSyncPrefetchBoundary("*1\r\n$4\r\nSYNC\r\n");
}

TEST_F(CmdFlagsTest, QueuePrefetchStopsAtPsync) {
    checkSyncPrefetchBoundary("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n");
}
