/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* Standalone keyspace shards (keyspace-shard-bits): every bit of a key must reach its table. */

#include "generated_wrappers.hpp"

#include <cstdlib>
#include <cstring>

extern "C" {
#include "server.h"
}

class KeyspaceShardTest : public ::testing::Test {
  protected:
    int saved_cluster_enabled;
    int saved_shard_bits;

    void SetUp() override {
        saved_cluster_enabled = server.cluster_enabled;
        saved_shard_bits = server.keyspace_shard_bits;
        server.cluster_enabled = 0;
        server.keyspace_shard_bits = 8;
    }

    void TearDown() override {
        server.cluster_enabled = saved_cluster_enabled;
        server.keyspace_shard_bits = saved_shard_bits;
    }
};

static int shardOf(const char *buf, size_t len) {
    sds key = sdsnewlen(buf, len);
    int shard = getKVStoreIndexForKey(key);
    sdsfree(key);
    return shard;
}

TEST_F(KeyspaceShardTest, ShortKeysDifferingInOneCharacterSpread) {
    int a = shardOf("key:A", 5);
    int b = shardOf("key:a", 5);
    int c = shardOf("key:!", 5);
    ASSERT_FALSE(a == b && b == c);
}

/* For every key length up to three words and every bit of the key, flipping that bit moves some keys
 * to another table. */
TEST_F(KeyspaceShardTest, EveryKeyBitReachesTheTable) {
    srand(12345);
    char buf[24];
    for (size_t len = 1; len <= sizeof(buf); len++) {
        for (size_t bit = 0; bit < len * 8; bit++) {
            int moved = 0;
            for (int k = 0; k < 64 && !moved; k++) {
                for (size_t i = 0; i < len; i++) buf[i] = (char)(rand() & 0xff);
                int before = shardOf(buf, len);
                buf[bit / 8] ^= (char)(1 << (bit % 8));
                if (shardOf(buf, len) != before) moved = 1;
            }
            ASSERT_TRUE(moved) << "key length " << len << ", bit " << bit << " never changes the table";
        }
    }
}

class MultiKeyRouteTest : public KeyspaceShardTest {
  protected:
    pthread_t saved_main_thread;
    int saved_threads;
    list *saved_modules;
    list empty_modules = {};
    connection conn = {};
    client c = {};

    void SetUp() override {
        KeyspaceShardTest::SetUp();
        saved_main_thread = server.main_thread_id;
        saved_threads = server.io_threads_num;
        saved_modules = modules;
        server.main_thread_id = pthread_self();
        server.io_threads_num = 1;
        modules = &empty_modules;
        c.conn = &conn;
    }

    void TearDown() override {
        modules = saved_modules;
        server.io_threads_num = saved_threads;
        server.main_thread_id = saved_main_thread;
        KeyspaceShardTest::TearDown();
    }
};

static void *checkWorkerRoute(void *arg) {
    EXPECT_FALSE(canRouteMultiKeyCommand((client *)arg));
    return NULL;
}

TEST_F(MultiKeyRouteTest, OnlyMainCanRouteAtOneThread) {
    ASSERT_TRUE(canRouteMultiKeyCommand(&c));
    pthread_t worker;
    ASSERT_EQ(0, pthread_create(&worker, NULL, checkWorkerRoute, &c));
    ASSERT_EQ(0, pthread_join(worker, NULL));
}

TEST_F(MultiKeyRouteTest, SpecialConnectionsUseOrdinaryLookup) {
    c.flag.tracking = 1;
    c.flag.no_touch = 1;
    multiState watched = {};
    listNode key = {};
    listLinkNodeTail(&watched.watched_keys, &key);
    c.mstate = &watched;
    ASSERT_TRUE(canRouteMultiKeyCommand(&c));

    c.flag.import_source = 1;
    EXPECT_FALSE(canRouteMultiKeyCommand(&c));
    c.flag.import_source = 0;
    EXPECT_TRUE(canRouteMultiKeyCommand(&c));

    c.flag.lua_debug = 1;
    EXPECT_FALSE(canRouteMultiKeyCommand(&c));
    c.flag.lua_debug = 0;
    EXPECT_TRUE(canRouteMultiKeyCommand(&c));

    c.flag.repl_rdb_channel = 1;
    EXPECT_FALSE(canRouteMultiKeyCommand(&c));
    c.flag.repl_rdb_channel = 0;
    ClientReplicationData repl = {};
    c.repl_data = &repl;
    EXPECT_FALSE(canRouteMultiKeyCommand(&c));
}
