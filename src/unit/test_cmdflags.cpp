/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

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


TEST_F(CmdFlagsTest, CommandTableComparesTheWholeName) {
    sds name = sdsnewlen("A\0b", 3);
    sds same = sdsnewlen("a\0B", 3);
    sds other = sdsnewlen("a\0c", 3);
    sds shorter = sdsnew("a");
    EXPECT_TRUE(commandSetType.keyCompare(name, same));
    EXPECT_FALSE(commandSetType.keyCompare(name, other));
    EXPECT_FALSE(commandSetType.keyCompare(name, shorter));
    EXPECT_FALSE(originalCommandSetType.keyCompare(name, other));
    sdsfree(shorter);
    sdsfree(other);
    sdsfree(same);
    sdsfree(name);
}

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
