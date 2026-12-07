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
#include "cluster.h"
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

/* The original hash uses native byte order for full words and little-endian
 * byte order for its tail, including on big-endian hosts. */
static uint64_t scalarShardHash(const unsigned char *key, size_t len) {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ len;
    size_t i = 0;
    while (len - i >= 8) {
        uint64_t word = 0;
        for (size_t j = 0; j < 8; j++) {
#if (BYTE_ORDER == LITTLE_ENDIAN)
            word |= (uint64_t)key[i + j] << (8 * j);
#else
            word = (word << 8) | key[i + j];
#endif
        }
        h = (h ^ word) * 0xff51afd7ed558ccdULL;
        h ^= h >> 32;
        i += 8;
    }
    for (size_t j = 0; j < len - i; j++) h ^= (uint64_t)key[i + j] << (8 * j);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    return h ^ (h >> 33);
}

TEST_F(KeyspaceShardTest, MatchesScalarAtEveryWidthAndAlignment) {
    unsigned char bytes[64];
    char storage[7 + sizeof(struct sdshdr8) + sizeof(bytes) + 1];
    for (size_t len = 0; len <= sizeof(bytes); len++) {
        for (size_t i = 0; i < len; i++) bytes[i] = (unsigned char)(i * 197);
        for (int variant = 0; variant < 2; variant++) {
            /* Change the prefix while keeping the tail of each multiword key. */
            if (variant && len) bytes[0] ^= 0xff;
            uint64_t hash = scalarShardHash(bytes, len);
            for (size_t offset = 0; offset < 8; offset++) {
                sds key = sdswrite(storage + offset, sdsReqSize(len, SDS_TYPE_8), SDS_TYPE_8, (const char *)bytes, len);
                for (int bits = 0; bits <= CLUSTER_SLOT_MASK_BITS; bits++) {
                    server.keyspace_shard_bits = bits;
                    ASSERT_EQ((int)(hash & ((1u << bits) - 1)), getKVStoreIndexForKey(key))
                        << "len=" << len << " offset=" << offset << " bits=" << bits;
                }
            }
        }
    }
}

TEST_F(KeyspaceShardTest, TailAtAllocationBoundary) {
    for (size_t len = 0; len < 32; len++) {
        /* Expose only the one-byte SDS5 length header and the counted payload
         * to the memory checker: even the trailing NUL must not be read. */
        char *buf = (char *)malloc(1 + len);
        ASSERT_NE(nullptr, buf);
        buf[0] = (char)((len << SDS_TYPE_BITS) | SDS_TYPE_5);
        sds key = buf + 1;
        for (size_t i = 0; i < len; i++) key[i] = (char)(0xf3 - i);
        int expected = (int)(scalarShardHash((const unsigned char *)key, len) & 0xff);
        int actual = getKVStoreIndexForKey(key);
        free(buf);
        ASSERT_EQ(expected, actual) << "len=" << len;
    }
}
