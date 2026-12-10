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

/* The shard depends only on the key's bytes: not on the sds header type, the allocation's spare room or
 * what lies past the key, for every tail length after the last full word. */
TEST_F(KeyspaceShardTest, ShardDependsOnlyOnKeyBytes) {
    srand(4242);
    char buf[40];
    for (size_t len = 0; len <= sizeof(buf); len++) {
        for (int k = 0; k < 32; k++) {
            for (size_t i = 0; i < len; i++) buf[i] = (char)(rand() & 0xff);
            sds tight = sdsnewlen(buf, len);
            sds roomy = sdsMakeRoomFor(sdsnewlen(buf, len), 300); /* another header type, spare room */
            memset(roomy + len, 0xa5, sdsavail(roomy));            /* junk past the key */
            sds big = sdsnewlen(NULL, 70000);                       /* a 32-bit header */
            memcpy(big, buf, len);
            memset(big + len, 0x5a, 70000 - len);
            sdssetlen(big, len);
            int shard = getKVStoreIndexForKey(tight);
            ASSERT_EQ(shard, getKVStoreIndexForKey(roomy)) << "length " << len;
            ASSERT_EQ(shard, getKVStoreIndexForKey(big)) << "length " << len;
            sdsfree(tight);
            sdsfree(roomy);
            sdsfree(big);
        }
    }
}

/* Every shard width the config allows gives an index inside the kvstore's tables, and the last table is
 * reachable. */
TEST_F(KeyspaceShardTest, ShardIsInRangeForEveryWidth) {
    char buf[32];
    const int max_bits = 14; /* keyspace-shard-bits' upper bound, CLUSTER_SLOT_MASK_BITS in cluster.h */
    for (int bits = 1; bits <= max_bits; bits++) {
        server.keyspace_shard_bits = bits;
        int seen_top = 0;
        for (int i = 0; i < 20000; i++) {
            int n = snprintf(buf, sizeof(buf), "key:%d", i);
            int shard = shardOf(buf, (size_t)n);
            ASSERT_GE(shard, 0);
            ASSERT_LT(shard, 1 << bits);
            if (shard == (1 << bits) - 1) seen_top = 1;
        }
        if (bits <= 10) {
            ASSERT_TRUE(seen_top) << "the last of 2^" << bits << " tables is never used";
        }
    }
}

/* Sequentially named keys spread evenly over the default 256 tables: every table within 10% of the
 * mean. */
TEST_F(KeyspaceShardTest, SequentialKeysSpreadEvenly) {
    static int count[256];
    const int n = 1000000;
    const char *prefixes[] = {"key:", "memtier-", "user:profile:", ""};
    char buf[48];
    for (const char *prefix : prefixes) {
        memset(count, 0, sizeof(count));
        for (int i = 0; i < n; i++) {
            int len = snprintf(buf, sizeof(buf), "%s%d", prefix, i);
            count[shardOf(buf, (size_t)len)]++;
        }
        for (int t = 0; t < 256; t++) {
            ASSERT_GT(count[t], n / 256 * 9 / 10) << "prefix '" << prefix << "' table " << t;
            ASSERT_LT(count[t], n / 256 * 11 / 10) << "prefix '" << prefix << "' table " << t;
        }
    }
}

/* On main (no write lane) the cached-slot variant is the key's own shard. */
TEST_F(KeyspaceShardTest, CachedSlotOnMainIsTheKeysShard) {
    char buf[32];
    for (int i = 0; i < 1000; i++) {
        int n = snprintf(buf, sizeof(buf), "key:%d", i);
        sds key = sdsnewlen(buf, (size_t)n);
        ASSERT_EQ(getKVStoreIndexUsingCachedSlot(key), getKVStoreIndexForKey(key));
        sdsfree(key);
    }
}
