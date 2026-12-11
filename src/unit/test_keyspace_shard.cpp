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

/* Every shard width the config allows (1..14) gives an index inside the kvstore's tables. For widths up
 * to 10 these 20000 keys also reach the last table; wider widths have more tables than the sample
 * covers reliably, so only the range is checked there. */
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

/* The key-to-table mapping is observable (write lane grouping and so MULTI/EXEC framing of split
 * writes, active expiry order, multi-key read splits), so it must stay the byte-loop mapping below. */
static int referenceShard(const unsigned char *s, size_t len, int bits) {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ len;
    while (len >= 8) {
        uint64_t w;
        memcpy(&w, s, 8);
        h = (h ^ w) * 0xff51afd7ed558ccdULL;
        h ^= h >> 32;
        s += 8;
        len -= 8;
    }
    uint64_t w = 0;
    for (size_t i = 0; i < len; i++) w |= (uint64_t)s[i] << (8 * i);
    h ^= w;
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return (int)(h & ((1u << bits) - 1));
}

/* Every key length up to five words, every tail length, every width: the shard is the reference
 * mapping's, whatever the sds header type. */
TEST_F(KeyspaceShardTest, ShardMatchesTheReferenceMapping) {
    srand(777);
    unsigned char buf[40];
    for (int bits = 1; bits <= 14; bits++) {
        server.keyspace_shard_bits = bits;
        for (size_t len = 0; len <= sizeof(buf); len++) {
            for (int k = 0; k < 64; k++) {
                for (size_t i = 0; i < len; i++) buf[i] = (unsigned char)(rand() & 0xff);
                int want = referenceShard(buf, len, bits);
                sds tight = sdsnewlen(buf, len);
                sds roomy = sdsMakeRoomFor(sdsnewlen(buf, len), 300);
                ASSERT_EQ(want, getKVStoreIndexForKey(tight)) << "width " << bits << ", length " << len;
                ASSERT_EQ(want, getKVStoreIndexForKey(roomy)) << "width " << bits << ", length " << len;
                sdsfree(tight);
                sdsfree(roomy);
            }
        }
    }
}

/* Fixed tables at the default width, among them the keys of the lane framing and expiry order
 * regression tests in keyspace-shard-bits.tcl (key:6 and key:7 share a lane at two lanes; key:0..7
 * expire in table order 2, 6, 4, 5, 0, 1, 3, 7). Keys shorter than a word map the same on every host.
 * A full word is loaded in host byte order, so a key with one (a word, a word and a tail, two words)
 * has a table per byte order. */
TEST_F(KeyspaceShardTest, KnownKeysKeepTheirTables) {
#if (BYTE_ORDER == BIG_ENDIAN)
    const int word = 162, word_tail = 228, two_words = 234;
#else
    const int word = 252, word_tail = 123, two_words = 183;
#endif
    const struct {
        const char *key;
        int table;
    } known[] = {{"key:0", 74},       {"key:1", 109},          {"key:2", 5},
                 {"key:3", 136},      {"key:4", 37},           {"key:5", 44},
                 {"key:6", 6},        {"key:7", 234},          {"key:40", 118},
                 {"key:41", 72},      {"", 234},               {"a", 154},
                 {"abcdefgh", word},  {"abcdefghijk", word_tail}, {"memtier-12345678", two_words}};
    for (size_t i = 0; i < sizeof(known) / sizeof(known[0]); i++) {
        ASSERT_EQ(known[i].table, shardOf(known[i].key, strlen(known[i].key))) << "key '" << known[i].key << "'";
    }
}

/* The cached slot is used only by a write lane executing a command: main with an executing client
 * carrying another slot computes the key's shard, a lane executing a command takes the client's slot,
 * and a lane with no executing command computes the shard. */
TEST_F(KeyspaceShardTest, CachedSlotOnlyOnAnExecutingLane) {
    sds key = sdsnew("key:6");
    int own = getKVStoreIndexForKey(key);
    int other = (own + 1) & 255;
    client c;
    memset(&c, 0, sizeof(c));
    c.slot = other;
    c.flag.executing_command = 1;
    client *saved_client = ectx->current_client;
    int saved_lane = exec_lane;
    ectx->current_client = &c;

    exec_lane = 0;
    EXPECT_EQ(own, getKVStoreIndexUsingCachedSlot(key));
    exec_lane = 1;
    EXPECT_EQ(other, getKVStoreIndexUsingCachedSlot(key));
    c.flag.executing_command = 0;
    EXPECT_EQ(own, getKVStoreIndexUsingCachedSlot(key));
    c.flag.executing_command = 1;
    c.slot = -1;
    EXPECT_EQ(own, getKVStoreIndexUsingCachedSlot(key));
    ectx->current_client = NULL;
    EXPECT_EQ(own, getKVStoreIndexUsingCachedSlot(key));

    exec_lane = saved_lane;
    ectx->current_client = saved_client;
    sdsfree(key);
}
