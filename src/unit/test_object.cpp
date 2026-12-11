/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <climits>
#include <cmath>
#include <cstdio>
#include <cstring>

extern "C" {
#include "server.h"
#include "io_threads.h"
}

/* Metadata test helpers */
typedef struct objMetadata {
    uint32_t meta_int;
} objMetadata;

class ObjectTest : public ::testing::Test {
  protected:
    robj *createKeyValueObject(const char *k, const char *v) {
        sds key = sdsnew(k);
        robj *obj = createStringObject(v, strlen(v));
        robj *obj_with_key = objectSetKeyAndExpire(obj, key, -1);
        sdsfree(key);
        return obj_with_key;
    }

    void objectSetMetaInt(robj *o, uint32_t metadata_int) {
        objMetadata *meta = (objMetadata *)objectGetMetadata(o);
        meta->meta_int = metadata_int;
    }

    uint32_t objectGetMetaInt(const robj *o) {
        objMetadata *meta = (objMetadata *)objectGetMetadata(o);
        return meta->meta_int;
    }

    /* Find the largest value length that still embeds with the given key and expire. */
    int findMaxEmbeddableValueLen(const char *key, long long expire) {
        sds k = key ? sdsnew(key) : NULL;

        int len;
        for (len = 1; len <= 256; len++) {
            robj *obj = createStringObject(NULL, len);
            if (k) obj = objectSetKeyAndExpire(obj, k, expire);
            bool isEmbedded = (obj->encoding == OBJ_ENCODING_EMBSTR);
            decrRefCount(obj);
            if (!isEmbedded) break;
        }
        EXPECT_LE(len, 256) << "no embedding limit found within the search range";

        sdsfree(k);
        return len - 1;
    }

    /* objectAllocSize must equal the allocator's usable size for every shape the creators make:
     * values across the embed limit, INT and aggregate headers, with no key, a short key, a key past
     * the threshold that reserves an expire field, and a key that needs an SDS_TYPE_16 header, each
     * with and without an expire. */
    void checkAllocSizeShapes() {
        sds keys[4] = {NULL, sdsnew("k"), sdsnewlen(NULL, 130), sdsnewlen(NULL, 300)};
        long long expires[2] = {-1, 1234567};
        for (int k = 0; k < 4; k++) {
            for (int e = 0; e < 2; e++) {
                if (!keys[k] && expires[e] != -1) continue; /* an expire needs a key */
                for (size_t len = 0; len <= 200; len++) {
                    robj *o = createStringObject(NULL, len);
                    if (keys[k]) o = objectSetKeyAndExpire(o, keys[k], expires[e]);
                    ASSERT_EQ(objectAllocSize(o), zmalloc_size(o))
                        << "len " << len << " key " << k << " expire " << e << " enc " << o->encoding;
                    decrRefCount(o);
                }
                robj *i = createStringObjectFromLongLongForValue(123456789);
                ASSERT_EQ(i->encoding, (unsigned)OBJ_ENCODING_INT);
                if (keys[k]) i = objectSetKeyAndExpire(i, keys[k], expires[e]);
                ASSERT_EQ(objectAllocSize(i), zmalloc_size(i)) << "int key " << k << " expire " << e;
                decrRefCount(i);
                robj *l = createQuicklistObject(-2, 0);
                if (keys[k]) l = objectSetKeyAndExpire(l, keys[k], expires[e]);
                ASSERT_EQ(objectAllocSize(l), zmalloc_size(l)) << "list key " << k << " expire " << e;
                decrRefCount(l);
            }
        }
        for (int k = 0; k < 4; k++) sdsfree(keys[k]);
    }
};

TEST_F(ObjectTest, object_with_key) {
    sds key = sdsnew("foo");
    robj *val = createStringObject("bar", strlen("bar"));
    ASSERT_EQ(val->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    ASSERT_EQ(sdslen((sds)objectGetVal(val)), 3u);

    /* Prevent objectSetKeyAndExpire from freeing the old val when reallocating it. */
    incrRefCount(val);

    robj *o = objectSetKeyAndExpire(val, key, -1);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    ASSERT_NE(objectGetKey(o), nullptr);

    /* Check embedded key "foo" */
    ASSERT_EQ(sdslen(objectGetKey(o)), 3u);
    ASSERT_EQ(sdslen(key), 3u);
    ASSERT_EQ(sdscmp(objectGetKey(o), key), 0);
    ASSERT_EQ(strcmp(objectGetKey(o), "foo"), 0);

    /* Check embedded value "bar" (EMBSTR content) */
    ASSERT_EQ(sdscmp((sds)objectGetVal(o), (sds)objectGetVal(val)), 0);
    ASSERT_EQ(strcmp((const char *)objectGetVal(o), "bar"), 0);
    ASSERT_EQ(sdslen((sds)objectGetVal(o)), 3u);

    /* Either they're two separate objects, or one object with refcount == 2. */
    if (o == val) {
        ASSERT_EQ((unsigned)o->refcount, 2u);
    } else {
        ASSERT_EQ((unsigned)o->refcount, 1u);
        ASSERT_EQ((unsigned)val->refcount, 1u);
    }

    /* Free them. */
    sdsfree(key);
    decrRefCount(val);
    decrRefCount(o);
}

TEST_F(ObjectTest, embedded_string_with_key) {
    const char *key = "k:123456789012345678901234567890";
    int max_len = findMaxEmbeddableValueLen(key, -1);
    ASSERT_GT(max_len, 0);

    /* Value at max length should embed. */
    sds k1 = sdsnew(key);
    robj *embstr_obj = createStringObject(NULL, max_len);
    embstr_obj = objectSetKeyAndExpire(embstr_obj, k1, -1);
    ASSERT_EQ(embstr_obj->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    ASSERT_EQ(sdslen((sds)objectGetVal(embstr_obj)), (size_t)max_len);

    /* One byte more should not embed. */
    sds k2 = sdsnew(key);
    robj *raw_obj = createStringObject(NULL, max_len + 1);
    raw_obj = objectSetKeyAndExpire(raw_obj, k2, -1);
    ASSERT_EQ(raw_obj->encoding, (unsigned)OBJ_ENCODING_RAW);
    ASSERT_EQ(sdslen((sds)objectGetVal(raw_obj)), (size_t)(max_len + 1));

    sdsfree(k1);
    sdsfree(k2);
    decrRefCount(embstr_obj);
    decrRefCount(raw_obj);
}

TEST_F(ObjectTest, embedded_string_with_key_and_expire) {
    const char *key = "k:123456789012345678901234567890";
    int max_len = findMaxEmbeddableValueLen(key, 128);
    ASSERT_GT(max_len, 0);

    /* Adding an expire reduces the available space for the value. */
    int max_len_no_expire = findMaxEmbeddableValueLen(key, -1);
    ASSERT_LT(max_len, max_len_no_expire);

    /* Value at max length should embed. */
    sds k1 = sdsnew(key);
    robj *embstr_obj = createStringObject(NULL, max_len);
    embstr_obj = objectSetKeyAndExpire(embstr_obj, k1, 128);
    ASSERT_EQ(embstr_obj->encoding, (unsigned)OBJ_ENCODING_EMBSTR);

    /* One byte more should not embed. */
    sds k2 = sdsnew(key);
    robj *raw_obj = createStringObject(NULL, max_len + 1);
    raw_obj = objectSetKeyAndExpire(raw_obj, k2, 128);
    ASSERT_EQ(raw_obj->encoding, (unsigned)OBJ_ENCODING_RAW);

    sdsfree(k1);
    sdsfree(k2);
    decrRefCount(embstr_obj);
    decrRefCount(raw_obj);
}

TEST_F(ObjectTest, embedded_value) {
    /* Value-only object (no key): find the largest value that embeds. */
    int max_len = findMaxEmbeddableValueLen(NULL, -1);
    ASSERT_GT(max_len, 0);

    robj *embstr_obj = createStringObject(NULL, max_len);
    ASSERT_EQ(embstr_obj->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    ASSERT_EQ(sdslen((sds)objectGetVal(embstr_obj)), (size_t)max_len);

    robj *raw_obj = createStringObject(NULL, max_len + 1);
    ASSERT_EQ(raw_obj->encoding, (unsigned)OBJ_ENCODING_RAW);

    decrRefCount(embstr_obj);
    decrRefCount(raw_obj);
}

TEST_F(ObjectTest, unembed_value) {
    const char *short_value = "embedded value";
    robj *short_val_obj = createStringObject(short_value, strlen(short_value));
    sds key = sdsnew("embedded key");
    long long expire = 155;

    robj *obj = objectSetKeyAndExpire(short_val_obj, key, expire);
    ASSERT_EQ(obj->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    ASSERT_EQ(strcmp((const char *)objectGetVal(obj), short_value), 0);
    ASSERT_EQ(sdscmp(objectGetKey(obj), key), 0);
    ASSERT_EQ(objectGetExpire(obj), expire);
    ASSERT_NE(objectGetVal(obj), short_value);

    /* Unembed the value - it uses a separate allocation now.
     * the other embedded data gets shifted, so check them too */
    objectUnembedVal(obj);
    ASSERT_EQ(obj->encoding, (unsigned)OBJ_ENCODING_RAW);
    ASSERT_EQ(strcmp((const char *)objectGetVal(obj), short_value), 0);
    ASSERT_EQ(sdscmp(objectGetKey(obj), key), 0);
    ASSERT_EQ(objectGetExpire(obj), expire);
    ASSERT_NE(objectGetVal(obj), short_value); /* different allocation, different copy */

    sdsfree(key);
    decrRefCount(obj);
}


TEST_F(ObjectTest, alloc_size_matches_allocator) {
    checkAllocSizeShapes();
}

/* After objectUnembedVal the object keeps its old, larger buffer: the size may read lower, never higher. */
TEST_F(ObjectTest, alloc_size_after_unembed) {
    sds key = sdsnew("embedded key");
    robj *o = objectSetKeyAndExpire(createStringObject("embedded value", 14), key, 155);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    size_t before = zmalloc_size(o);
    ASSERT_EQ(objectAllocSize(o), before);
    objectUnembedVal(o);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_RAW);
    ASSERT_EQ(zmalloc_size(o), before);
    ASSERT_LE(objectAllocSize(o), zmalloc_size(o));
    sdsfree(key);
    decrRefCount(o);
}

TEST_F(ObjectTest, metadata_disabled) {
    robj *obj_with_key = createKeyValueObject("testkey", "value");

    ASSERT_EQ(objectGetMetadata(obj_with_key), nullptr);
    ASSERT_EQ(objectGetMetadataSize(obj_with_key), 0u);

    decrRefCount(obj_with_key);
}

TEST_F(ObjectTest, metadata_without_key) {
    objectSetMetadataSize(sizeof(objMetadata));

    robj *obj_no_key = createStringObject("value_without_key", 17);

    ASSERT_EQ(objectGetMetadata(obj_no_key), nullptr);
    ASSERT_EQ(objectGetMetadataSize(obj_no_key), 0u);

    decrRefCount(obj_no_key);
}

TEST_F(ObjectTest, metadata_with_key) {
    objectSetMetadataSize(sizeof(objMetadata));

    robj *obj_with_key = createKeyValueObject("testkey", "value");

    ASSERT_EQ(objectGetMetadataSize(obj_with_key), sizeof(objMetadata));

    objMetadata *meta = (objMetadata *)objectGetMetadata(obj_with_key);
    ASSERT_NE(meta, nullptr);
    EXPECT_EQ(meta->meta_int, 0u);

    decrRefCount(obj_with_key);
}

TEST_F(ObjectTest, metadata_read_write) {
    objectSetMetadataSize(sizeof(objMetadata));

    robj *obj_with_key = createKeyValueObject("mykey", "myvalue");

    ASSERT_EQ(objectGetMetadataSize(obj_with_key), sizeof(objMetadata));

    objectSetMetaInt(obj_with_key, 12345);
    EXPECT_EQ(objectGetMetaInt(obj_with_key), 12345u);

    objectSetMetaInt(obj_with_key, 67890);
    EXPECT_EQ(objectGetMetaInt(obj_with_key), 67890u);

    decrRefCount(obj_with_key);
}

TEST_F(ObjectTest, metadata_multiple_objects) {
    objectSetMetadataSize(sizeof(objMetadata));

    robj *obj_with_key1 = createKeyValueObject("key1", "val1");
    robj *obj_with_key2 = createKeyValueObject("key2", "val2");
    robj *obj_with_key3 = createKeyValueObject("key3", "val3");

    ASSERT_EQ(objectGetMetadataSize(obj_with_key1), sizeof(objMetadata));
    ASSERT_EQ(objectGetMetadataSize(obj_with_key2), sizeof(objMetadata));
    ASSERT_EQ(objectGetMetadataSize(obj_with_key3), sizeof(objMetadata));

    objectSetMetaInt(obj_with_key1, 100);
    objectSetMetaInt(obj_with_key2, 200);
    objectSetMetaInt(obj_with_key3, 300);

    EXPECT_EQ(objectGetMetaInt(obj_with_key1), 100u);
    EXPECT_EQ(objectGetMetaInt(obj_with_key2), 200u);
    EXPECT_EQ(objectGetMetaInt(obj_with_key3), 300u);

    objectSetMetaInt(obj_with_key2, 999);
    EXPECT_EQ(objectGetMetaInt(obj_with_key1), 100u);
    EXPECT_EQ(objectGetMetaInt(obj_with_key2), 999u);
    EXPECT_EQ(objectGetMetaInt(obj_with_key3), 300u);

    decrRefCount(obj_with_key1);
    decrRefCount(obj_with_key2);
    decrRefCount(obj_with_key3);
}

TEST_F(ObjectTest, metadata_changes_embed_threshold) {
    /* Find the max embeddable value length without metadata, then verify
     * that enabling metadata reduces it (some previously-embeddable objects
     * become RAW). */
    const char *key = "k:123456789012345678901234567890";
    int max_without = findMaxEmbeddableValueLen(key, -1);
    ASSERT_GT(max_without, 0);

    objectSetMetadataSize(sizeof(objMetadata));
    int max_with = findMaxEmbeddableValueLen(key, -1);

    /* Metadata takes space, so the threshold must shrink. */
    ASSERT_LT(max_with, max_without);

    /* An object that just fit before should now be RAW. */
    sds k = sdsnew(key);
    robj *obj = createStringObject(NULL, max_without);
    obj = objectSetKeyAndExpire(obj, k, -1);
    ASSERT_EQ(obj->encoding, (unsigned)OBJ_ENCODING_RAW);

    sdsfree(k);
    decrRefCount(obj);
}

/* The forkless save runs rdbSaveKeyValuePair off main while main may change
 * the refcount, which shares a memory location with lru. Saving must therefore
 * read the decayed LFU counter without storing it into the object. */
TEST_F(ObjectTest, rdb_save_lfu_does_not_write_object_header) {
    int saved_policy = server.maxmemory_policy;
    int saved_decay = lfu_config_decay_time;
    long long t0 = 1000LL * 60 * 60 * 24 * 365;

    server.maxmemory_policy = MAXMEMORY_ALLKEYS_LFU;
    lfu_config_decay_time = 1;
    lrulfu_updateClockAndPolicy(t0, true);

    robj *o = createKeyValueObject("lfukey", "value");
    objectSetLRU(o, lfu_import(10));

    /* Five minutes later the counter should read 5 after decay. */
    lrulfu_updateClockAndPolicy(t0 + 5 * 60 * 1000, true);

    unsigned char before[sizeof(robj)];
    memcpy(before, o, sizeof(robj));

    robj key;
    initStaticStringObject(key, objectGetKey(o));
    rio r;
    rioInitWithBuffer(&r, sdsempty());
    ASSERT_EQ(rdbSaveKeyValuePair(&r, &key, o, -1, 0, RDB_VERSION), 1);

    /* The FREQ opcode and its byte come first. */
    const unsigned char *buf = (const unsigned char *)r.io.buffer.ptr;
    ASSERT_GE(sdslen(r.io.buffer.ptr), 2u);
    EXPECT_EQ(buf[0], RDB_OPCODE_FREQ);
    EXPECT_EQ(buf[1], 5);

    EXPECT_EQ(memcmp(before, o, sizeof(robj)), 0) << "save wrote the object header";

    sdsfree(r.io.buffer.ptr);
    decrRefCount(o);
    server.maxmemory_policy = saved_policy;
    lfu_config_decay_time = saved_decay;
}

/* Reading the LFU counter (OBJECT FREQ, an eviction sample, a save) stores the
 * decayed value back. Reads more frequent than lfu-decay-time must not hold
 * back the decay. */
TEST_F(ObjectTest, lfu_reads_do_not_reset_decay_clock) {
    int saved_policy = server.maxmemory_policy;
    int saved_decay = lfu_config_decay_time;
    long long t0 = 1000LL * 60 * 60 * 24 * 365;
    const long long minute = 60 * 1000;

    server.maxmemory_policy = MAXMEMORY_ALLKEYS_LFU;
    lfu_config_decay_time = 2;
    lrulfu_updateClockAndPolicy(t0, true);

    robj *a = createKeyValueObject("lfu-a", "value");
    robj *b = createKeyValueObject("lfu-b", "value");
    objectSetLRU(a, lfu_import(100));
    objectSetLRU(b, lfu_import(100));

    /* A read every minute, for four minutes: two decay periods. */
    for (int m = 1; m <= 4; m++) {
        lrulfu_updateClockAndPolicy(t0 + m * minute, true);
        objectGetLFUFrequency(a);
        objectGetIdleness(b);
    }
    EXPECT_EQ(objectGetLFUFrequency(a), 98);
    EXPECT_EQ(objectGetIdleness(b), (uint32_t)(UINT8_MAX - 98));

    /* An access still restarts the period. */
    objectSetLRU(a, lrulfu_touchWithRandom(objectGetLRU(a), 1.0));
    lrulfu_updateClockAndPolicy(t0 + 5 * minute, true);
    EXPECT_EQ(objectGetLFUFrequency(a), 98);
    lrulfu_updateClockAndPolicy(t0 + 6 * minute, true);
    EXPECT_EQ(objectGetLFUFrequency(a), 97);

    decrRefCount(a);
    decrRefCount(b);
    server.maxmemory_policy = saved_policy;
    lfu_config_decay_time = saved_decay;
}

/* LFU touches run on lane threads as well as main, so they must not draw from the process-wide rand()
 * (a lock under glibc, a data race under musl): touching leaves rand()'s sequence untouched. */
TEST_F(ObjectTest, lfu_touch_does_not_use_process_rand) {
    int saved_factor = lfu_config_log_factor;
    lfu_config_log_factor = 10;
    lrulfu_updateClockAndPolicy(1000LL * 60 * 60 * 24 * 365, true);

    srand(12345);
    int expected[4];
    for (int i = 0; i < 4; i++) expected[i] = rand();

    srand(12345);
    uint32_t lfu = lfu_import(100);
    for (int i = 0; i < 1000; i++) lfu = lrulfu_touch(lfu);
    for (int i = 0; i < 4; i++) EXPECT_EQ(rand(), expected[i]);

    lfu_config_log_factor = saved_factor;
}

/* The per-thread generator still gives the logarithmic increment its expected rate. */
TEST_F(ObjectTest, lfu_touch_increment_rate) {
    int saved_factor = lfu_config_log_factor;
    int saved_decay = lfu_config_decay_time;
    lfu_config_log_factor = 10;
    lfu_config_decay_time = 0;
    lrulfu_updateClockAndPolicy(1000LL * 60 * 60 * 24 * 365, true);

    /* From 15 (baseval 10) each touch increments with p = 1/101; reset after each hit. */
    int hits = 0;
    const int n = 200000;
    for (int i = 0; i < n; i++) {
        uint8_t freq;
        lfu_getFrequency(lrulfu_touch(lfu_import(15)), &freq);
        hits += freq == 16;
    }
    EXPECT_NEAR((double)hits / n, 1.0 / 101, 0.0015);

    lfu_config_log_factor = saved_factor;
    lfu_config_decay_time = saved_decay;
}

/* The same shapes with object metadata on, which sits between the expire and the embedded key. */
TEST_F(ObjectTest, alloc_size_matches_allocator_with_metadata) {
    objectSetMetadataSize(sizeof(objMetadata));
    checkAllocSizeShapes();
}

/* A former EMBSTR keeps its whole embedded allocation after objectUnembedVal, more than a new header
 * with the same fields needs, and freeing it returns all of it: the size must be the allocator's. */
TEST_F(ObjectTest, alloc_size_unembedded_keeps_embedded_allocation) {
    sds key = sdsnew("k");
    for (int keyed = 0; keyed < 2; keyed++) {
        robj *o = createStringObject(NULL, 100);
        if (keyed) o = objectSetKeyAndExpire(o, key, -1);
        ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
        size_t embedded = zmalloc_size(o);
        objectUnembedVal(o);
        ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_RAW);
        ASSERT_EQ(zmalloc_size(o), embedded);

        /* The same fields in a newly created header take a smaller allocation. */
        robj *other = createRawStringObject("x", 1);
        if (keyed) other = objectSetKeyAndExpire(other, key, -1);
        ASSERT_LT(zmalloc_size(other), embedded);
        decrRefCount(other);

        EXPECT_EQ(objectAllocSize(o), zmalloc_size(o)) << "keyed " << keyed;
        decrRefCount(o);
    }
    sdsfree(key);
}

/* The same retained allocation after the unembedded string is shortened and re-encoded as an integer
 * in place. A 100-byte EMBSTR retains far more than any INT header requests, and 123456 fits a 32-bit
 * long, so the conversion happens on every build. The check is equality with the allocator whatever
 * size class a fresh INT header lands in. */
TEST_F(ObjectTest, alloc_size_unembedded_then_int_keeps_embedded_allocation) {
    robj *o = createStringObject(NULL, 100);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
    size_t embedded = zmalloc_size(o);
    objectUnembedVal(o);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_RAW);
    objectSetVal(o, sdscpylen((sds)objectGetVal(o), "123456", 6));
    o = tryObjectEncoding(o);
    ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_INT);
    ASSERT_EQ((long)o->val_ptr, 123456L);
    ASSERT_EQ(zmalloc_size(o), embedded);

    robj *fresh = createStringObjectFromLongLongForValue(123456);
    ASSERT_EQ(fresh->encoding, (unsigned)OBJ_ENCODING_INT);
    size_t fresh_size = zmalloc_size(fresh);
    decrRefCount(fresh);

    EXPECT_EQ(objectAllocSize(o), embedded) << "fresh INT header " << fresh_size << ", retained " << embedded;
    decrRefCount(o);
}

/* An offloaded free stays credited to maxmemory as pending until its slab is freed. A former EMBSTR
 * credits its whole retained header plus its external SDS, the SDS once; a still-embedded string
 * credits its one allocation. Draining the slab returns the credit to where it started. */
TEST_F(ObjectTest, offloaded_free_credits_retained_header_and_raw_sds) {
    ASSERT_EQ(pendingMainFreesLen(), 0u) << "another test left offloaded frees queued";
    size_t base = offloadPendingFreeBytes();
    unsigned long long saved_maxmemory = server.maxmemory;
    int saved_threads = server.active_io_threads_num;
    int saved_on_bio = server.io_threads_free_on_bio;
    mstime_t saved_mstime = server.mstime;
    server.maxmemory = 1ULL << 30; /* main sizes offloaded frees only when maxmemory is set */
    server.active_io_threads_num = 2;
    server.io_threads_free_on_bio = 0;

    sds key = sdsnew("embedded key");
    robj *held[4];
    size_t credited = 0;
    int n = 0;
    for (int keyed = 0; keyed < 2; keyed++) {
        int len = keyed ? findMaxEmbeddableValueLen(key, 155) : findMaxEmbeddableValueLen(NULL, -1);
        for (int unembed = 0; unembed < 2; unembed++) {
            SCOPED_TRACE(testing::Message() << "keyed " << keyed << " unembedded " << unembed << " len " << len);
            robj *o = createStringObject(NULL, len);
            if (keyed) o = objectSetKeyAndExpire(o, key, 155);
            ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_EMBSTR);
            size_t header = zmalloc_size(o);
            size_t expected = header;
            if (unembed) {
                objectUnembedVal(o);
                ASSERT_EQ(o->encoding, (unsigned)OBJ_ENCODING_RAW);
                ASSERT_EQ(zmalloc_size(o), header);
                /* The retained header is far larger than a new one with the same fields. */
                robj *fresh = createRawStringObject("x", 1);
                if (keyed) fresh = objectSetKeyAndExpire(fresh, key, 155);
                ASSERT_EQ(fresh->encoding, (unsigned)OBJ_ENCODING_RAW);
                ASSERT_LT(zmalloc_size(fresh), header);
                decrRefCount(fresh);
                expected += zmalloc_size(sdsAllocPtr((sds)objectGetVal(o)));
            }

            size_t before = offloadPendingFreeBytes();
            ASSERT_EQ(tryOffloadFreeObjToIOThreads(o), C_OK);
            /* Keep it alive past the drain so the drain releases a reference instead of handing it to bio. */
            incrRefCount(o);
            held[n++] = o;
            EXPECT_EQ(offloadPendingFreeBytes() - before, expected);
            credited += expected;
        }
    }
    sdsfree(key);
    EXPECT_EQ(pendingMainFreesLen(), 4u);
    EXPECT_EQ(offloadPendingFreeBytes() - base, credited);

    /* With no IO thread to take it, the slab drains on main and its credit is subtracted. */
    server.active_io_threads_num = 1;
    server.mstime++;
    drainPendingMainFrees();
    EXPECT_EQ(pendingMainFreesLen(), 0u);
    EXPECT_EQ(offloadPendingFreeBytes(), base);
    for (int i = 0; i < n; i++) {
        EXPECT_EQ(objectGetRefcount(held[i]), 1);
        decrRefCount(held[i]);
    }

    server.maxmemory = saved_maxmemory;
    server.active_io_threads_num = saved_threads;
    server.io_threads_free_on_bio = saved_on_bio;
    server.mstime = saved_mstime;
}
