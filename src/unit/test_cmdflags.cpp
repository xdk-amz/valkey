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
    static void SetUpTestSuite() {
        server.commands = hashtableCreate(&commandSetType);
        server.orig_commands = hashtableCreate(&originalCommandSetType);
        populateCommandTable();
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

    pthread_t saved_thread = server.main_thread_id;
    int saved_threads = server.io_threads_num;
    int saved_cluster = server.cluster_enabled;
    uint64_t saved_gen = server.commands_gen;
    server.main_thread_id = pthread_self();
    server.io_threads_num = 1;
    server.cluster_enabled = 0;
    server.commands_gen = 17;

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
    server.main_thread_id = saved_thread;
    server.io_threads_num = saved_threads;
    server.cluster_enabled = saved_cluster;
    server.commands_gen = saved_gen;
}
