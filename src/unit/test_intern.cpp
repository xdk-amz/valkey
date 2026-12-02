/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cctype>
#include <climits>
#include <cstdint>
#include <cstring>
#include <strings.h>

extern "C" {
#include "intern.h"
#include "server.h"
}

/* Mirror of the private internHdr prefix in intern.c. The header sits
 * immediately before the sds header, so a shared sds is reached as
 * [ internHdr ][ sdshdrN ][ bytes ]. The test reconstructs the prefix address
 * from the public sds helpers to read and poke the refcount without touching
 * production code. */
typedef struct testInternHdr {
    uint32_t refcount;
    uint32_t size : 24;
    uint32_t where : 8;
} testInternHdr;

static testInternHdr *testHdrOf(const_sds s) {
    char *p = (char *)s - sdsHdrSize(sdsType(s)) - sizeof(testInternHdr);
    return (testInternHdr *)p;
}

class InternTest : public ::testing::Test {
  protected:
    void SetUp() override {
        if (!intern_state.index) {
            intern_state.config_enabled = 1;
            internInit();
        } else {
            internSetEnabled(1);
        }
    }

    void TearDown() override {
        internSetEnabled(0);
    }

    /* Produces an indexed shared string equal to `val` with refcount 2.
     * The first admission makes a probation singleton; the second promotes it
     * to the index and takes a reference, so the result is shared. */
    sds makeShared(const char *val) {
        size_t len = strlen(val);
        sds a = sdsnewlen(val, len);
        a = internAdmitSlow(a);
        sds b = sdsnewlen(val, len);
        b = internAdmitSlow(b);
        EXPECT_TRUE(sdsIsShared(b));
        sdsfree(a);
        return b;
    }
};

/* A string already at INTERN_REFS_MAX references is not shared further: a new
 * holder gets a private copy and the capped count does not move. */
TEST_F(InternTest, RefcountCapHandsBackPrivateCopy) {
    const char *val = "intern-refcount-cap-boundary-value";
    sds shared = makeShared(val);
    ASSERT_TRUE(sdsIsShared(shared));

    testInternHdr *h = testHdrOf(shared);
    uint32_t capped = UINT32_MAX - 1; /* INTERN_REFS_MAX */
    h->refcount = capped;

    /* internDupSds() of a capped shared string must not take another reference;
     * it returns an unshared private copy instead. */
    sds dup = internDupSds(shared);
    EXPECT_NE(dup, shared);
    EXPECT_FALSE(sdsIsShared(dup));
    EXPECT_EQ(h->refcount, capped);
    EXPECT_EQ(internSharedRefcount(shared), capped);
    sdsfree(dup);

    /* A fresh admission of the same bytes must also decline to share with the
     * capped string and hand back its own copy. */
    sds fresh = sdsnewlen(val, strlen(val));
    sds out = internAdmitSlow(fresh);
    EXPECT_FALSE(sdsIsShared(out));
    EXPECT_EQ(h->refcount, capped);
    sdsfree(out);

    /* Restore a releasable count before freeing. */
    h->refcount = 1;
    sdsfree(shared);
}

/* A fork child owns a copy-on-write image whose keys other dumped keys may
 * still reference, so it never releases a shared string: dismissing a dumped
 * value there leaves the string and its count as they are. */
TEST_F(InternTest, ForkChildReleaseIsIgnored) {
    sds shared = makeShared("intern-fork-child-release-guard-value");
    ASSERT_TRUE(sdsIsShared(shared));
    testInternHdr *h = testHdrOf(shared);
    uint32_t refs = h->refcount;

    int saved = server.in_fork_child;
    server.in_fork_child = 1;
    dismissSds(shared);
    server.in_fork_child = saved;
    ASSERT_EQ(h->refcount, refs);
    ASSERT_TRUE(sdsIsShared(shared));

    sdsfree(shared);
}

static int defrag_calls;

static void *countDefragCall(void *ptr) {
    UNUSED(ptr);
    defrag_calls++;
    return NULL;
}

TEST_F(InternTest, DefragWaitsForReadCollection) {
    sds shared = makeShared("intern-indexed-string-with-one-holder");
    uint32_t epoch = 0;
    defrag_calls = 0;
    internReadDispatched(&epoch);
    internDefragShared(shared, countDefragCall);
    EXPECT_EQ(0, defrag_calls);
    internReadCollected(NULL, &epoch);
    internDefragShared(shared, countDefragCall);
    EXPECT_EQ(1, defrag_calls);
    sdsfree(shared);
}

/* A shareable string outside the index that gains a holder is indexed, so both
 * holders are counted and later writes find it. */
TEST_F(InternTest, DupOfSingletonIsIndexed) {
    const char *val = "intern-dup-of-a-probation-singleton";
    internInfo before, after;
    internGetInfo(&before);
    sds a = internAdmitSlow(sdsnew(val));
    ASSERT_TRUE(sdsIsShared(a));
    sds d = internDupSds(a);
    EXPECT_EQ(d, a);
    internGetInfo(&after);
    EXPECT_EQ(after.shared, before.shared + 1);
    EXPECT_EQ(after.refs, before.refs + 2);

    sds b = internAdmitSlow(sdsnew(val));
    EXPECT_EQ(b, a);
    EXPECT_EQ(internSharedRefcount(a), 3u);
    sdsfree(a);
    sdsfree(d);
    robj *o = createObject(OBJ_STRING, b);
    EXPECT_EQ(getStringObjectSdsUsedMemory(o), internSharedAllocSize(b));
    decrRefCount(o);
}

static void resizeValue(char *buf, size_t size, int i) {
    snprintf(buf, size, "filter-resize-value-%08d-xxxxxxxxxxxxxxxx", i);
}

/* The filter is rebuilt as the index grows and shrinks, a few buckets per epoch
 * tick, while strings are added and released. No indexed string is missed. */
TEST_F(InternTest, FilterResizeKeepsStringsFindable) {
    const int n = 20000;
    char buf[64];
    sds *s = (sds *)zmalloc(sizeof(sds) * n);
    internInfo base, grown, shrunk;
    internGetInfo(&base);
    for (int i = 0; i < n; i++) {
        resizeValue(buf, sizeof(buf), i);
        s[i] = makeShared(buf);
        if (i % 50 == 0) internEpochTick();
    }
    for (int i = 0; i < 10000; i++) internEpochTick();
    internGetInfo(&grown);
    EXPECT_EQ(grown.shared, base.shared + n);
    for (int i = 0; i < n; i++) {
        resizeValue(buf, sizeof(buf), i);
        sds again = internAdmitSlow(sdsnew(buf));
        ASSERT_EQ(again, s[i]) << "value " << i;
        sdsfree(again);
    }

    /* Release most of them, ticking while they go, and check the rest. */
    for (int i = 0; i < n; i++) {
        if (i % 10 != 0) {
            sdsfree(s[i]);
            s[i] = NULL;
        }
        if (i % 50 == 0) internEpochTick();
    }
    for (int i = 0; i < 10000; i++) internEpochTick();
    internGetInfo(&shrunk);
    EXPECT_LT(shrunk.table_bytes, grown.table_bytes);
    for (int i = 0; i < n; i += 10) {
        resizeValue(buf, sizeof(buf), i);
        sds again = internAdmitSlow(sdsnew(buf));
        ASSERT_EQ(again, s[i]) << "value " << i;
        sdsfree(again);
        sdsfree(s[i]);
    }
    zfree(s);
}

/* Exercise a private SDS with room for the shared prefix on every allocator. */
static sds loadValue(char *buf, int i) {
    snprintf(buf, 96, "load-value-%010d-padding-padding-padding-padding-padding-padding-padding", i);
    return internAdmitSlow(sdsMakeRoomFor(sdsnewlen(buf, 80), 8));
}

/* While loading, a value is shared with its first copy however many other
 * values came between them, and removing singletons from the load map keeps
 * the rest findable. */
TEST_F(InternTest, LoadSharesAcrossTheWholeLoad) {
    const int n = 50000;
    char buf[96] = {};
    sds *first = (sds *)zmalloc(sizeof(sds) * n);
    internLoadBegin();
    for (int i = 0; i < n; i++) {
        first[i] = loadValue(buf, i);
        ASSERT_TRUE(sdsIsShared(first[i]));
    }
    for (int i = 0; i < n; i += 2) sdsfree(first[i]);
    internInfo before, after;
    internGetInfo(&before);
    for (int i = 1; i < n; i += 2) {
        sds again = loadValue(buf, i);
        ASSERT_EQ(again, first[i]);
        sdsfree(again);
    }
    internGetInfo(&after);
    EXPECT_EQ(after.promotions, before.promotions + n / 2);
    EXPECT_EQ(before.singletons, after.singletons + n / 2);
    internLoadEnd();
    for (int i = 1; i < n; i += 2) sdsfree(first[i]);
    zfree(first);
}

/* A value whose shared copy needs a bigger allocation stays private for its
 * first holder while loading, and is shared from the second holder on. */
TEST_F(InternTest, LoadMisfitSharesFromSecondHolder) {
    /* Fill the private allocation so a prefixed copy needs more space. */
    sds val = sdsnew("load-misfit-value-forty-bytes-long-xxxxx");
    val = sdsgrowzero(val, sdsalloc(val));
    internLoadBegin();
    sds a = internNewFrom(val, sdslen(val));
    sds b = internNewFrom(val, sdslen(val));
    sds c = internNewFrom(val, sdslen(val));
    internLoadEnd();
    sdsfree(val);
    EXPECT_FALSE(sdsIsShared(a));
    EXPECT_TRUE(sdsIsShared(b));
    EXPECT_EQ(b, c);
    EXPECT_EQ(internSharedRefcount(b), 2u);
    sdsfree(a);
    sdsfree(b);
    sdsfree(c);
}

/* With interning off, admission hands back its input, and bytes that would be
 * shared with interning on are neither shared nor sampled. */
TEST_F(InternTest, DisabledSharesNothing) {
    const char *val = "intern-disabled-shares-nothing-value";
    internSetEnabled(0);
    internInfo before, after;
    internGetInfo(&before);
    sds s[4];
    for (int i = 0; i < 4; i++) {
        sds p = sdsnew(val);
        s[i] = internAdmit(p);
        EXPECT_EQ(s[i], p);
        EXPECT_FALSE(sdsIsShared(s[i]));
    }
    sds n = internNewFrom(val, strlen(val));
    EXPECT_FALSE(sdsIsShared(n));
    sds d = internDupSds(n);
    EXPECT_NE(d, n);
    EXPECT_FALSE(sdsIsShared(d));
    internGetInfo(&after);
    EXPECT_EQ(after.shared, before.shared);
    EXPECT_EQ(after.singletons, before.singletons);
    EXPECT_EQ(after.sampled, before.sampled);
    for (int i = 0; i < 4; i++) sdsfree(s[i]);
    sdsfree(n);
    sdsfree(d);
    internSetEnabled(1);
}

/* A string shared before interning is turned off keeps working: a new holder
 * gets a private copy instead of a reference, and the last release frees the
 * string and removes it from the index. Turning interning on shares again. */
TEST_F(InternTest, DisablingKeepsSharedStrings) {
    const char *val = "intern-disabling-keeps-shared-value";
    sds shared = makeShared(val);
    ASSERT_TRUE(sdsIsShared(shared));
    internInfo before, after;
    internGetInfo(&before);
    internSetEnabled(0);
    EXPECT_TRUE(intern_state.active);
    sds d = internDupSds(shared);
    EXPECT_NE(d, shared);
    EXPECT_FALSE(sdsIsShared(d));
    sds a = internAdmit(sdsnew(val));
    EXPECT_FALSE(sdsIsShared(a));
    EXPECT_EQ(internSharedRefcount(shared), 1u);
    sdsfree(a);
    sdsfree(d);
    sdsfree(shared);
    EXPECT_FALSE(intern_state.active);
    internGetInfo(&after);
    EXPECT_EQ(after.shared, before.shared - 1);
    EXPECT_EQ(after.refs, before.refs - 1);

    internSetEnabled(1);
    sds again = makeShared(val);
    EXPECT_TRUE(sdsIsShared(again));
    sdsfree(again);
}

/* internIOShares() compares words; check it against a plain case-insensitive
 * lookup for every case variant of each name and every one-byte change. */
static const char *const share_names[] = {"set", "setex", "psetex", "setnx", "getset", "mset",
                                          "msetnx", "hset", "hsetnx", "hmset", "sadd"};

static int referenceShareName(const char *s, size_t len) {
    for (size_t i = 0; i < sizeof(share_names) / sizeof(share_names[0]); i++) {
        if (strlen(share_names[i]) == len && strncasecmp(share_names[i], s, len) == 0) return 1;
    }
    return 0;
}

TEST(InternIOSharesTest, MatchesCaseInsensitiveNames) {
    for (size_t j = 0; j < sizeof(share_names) / sizeof(share_names[0]); j++) {
        const char *n = share_names[j];
        size_t len = strlen(n);
        char buf[8];
        for (unsigned mask = 0; mask < (1u << len); mask++) {
            for (size_t i = 0; i < len; i++) buf[i] = (mask >> i) & 1 ? (char)toupper(n[i]) : n[i];
            ASSERT_EQ(1, internIOShares(buf, len)) << n << " " << mask;
        }
        for (size_t i = 0; i < len; i++) {
            for (int c = 0; c < 256; c++) {
                memcpy(buf, n, len);
                buf[i] = (char)c;
                ASSERT_EQ(referenceShareName(buf, len), internIOShares(buf, len)) << i << " " << c << " " << n;
            }
        }
    }
    EXPECT_EQ(0, internIOShares("get", 3));
    EXPECT_EQ(0, internIOShares("hget", 4));
    EXPECT_EQ(0, internIOShares("se", 2));
    EXPECT_EQ(0, internIOShares("setrange", 8));
}

/* stringObjectWouldEmbed() repeats the test object.c makes, so check it against
 * what createStringObject() does for every length around the limit. */
TEST(InternEmbedTest, MatchesCreateStringObject) {
    char buf[300];
    memset(buf, 'x', sizeof(buf));
    for (size_t len = 0; len <= sizeof(buf); len++) {
        robj *o = createStringObject(buf, len);
        EXPECT_EQ(o->encoding == OBJ_ENCODING_EMBSTR, stringObjectWouldEmbed(len)) << len;
        decrRefCount(o);
    }
}

/* Fill one bucket with distinct binary names that collide on its directory
 * bits. A full bucket must leave the seventeenth name private. The first id
 * becomes usable again only after its final reference is released. */
TEST_F(InternTest, ShortSymbolCollisionAndExhaustion) {
    uint32_t names[17];
    uint16_t ids[16];
    unsigned found = 0;
    for (uint32_t n = 0; found < 17; n++) {
        if ((hashtableGenHashFunction((const char *)&n, sizeof(n)) & 255) == 0) names[found++] = n;
    }
    for (unsigned i = 0; i < 16; i++) {
        const char *name = (const char *)&names[i];
        EXPECT_EQ(0, internSymbolAcquire(name, sizeof(names[i]), true));
        ids[i] = internSymbolAcquire(name, sizeof(names[i]), true);
        ASSERT_NE(0, ids[i]);
        EXPECT_EQ(0, memcmp(internSymbolString(ids[i]), name, sizeof(names[i])));
    }
    const char *extra = (const char *)&names[16];
    EXPECT_EQ(0, internSymbolAcquire(extra, sizeof(names[16]), true));
    uint16_t another = internSymbolAcquire((const char *)&names[0], sizeof(names[0]), true);
    ASSERT_EQ(ids[0], another);
    sdsfree(internSymbolString(another));
    EXPECT_EQ(0, internSymbolAcquire(extra, sizeof(names[16]), true));
    sdsfree(internSymbolString(ids[0]));
    EXPECT_EQ(0, internSymbolAcquire(extra, sizeof(names[16]), true));
    uint16_t reused = internSymbolAcquire(extra, sizeof(names[16]), true);
    ASSERT_EQ(ids[0], reused);
    EXPECT_EQ(0, memcmp(internSymbolString(reused), extra, sizeof(names[16])));
    for (unsigned i = 0; i < 16; i++) sdsfree(internSymbolString(ids[i]));
}

TEST_F(InternTest, BlockPreservesBinaryLiteralsAndOverwrites) {
    robj *hash = createHashObject();
    hash->encoding = OBJ_ENCODING_INTERNPACK;
    const char field[] = {'\0', (char)0x80};
    const char bytes[] = {(char)0xff, '\0', '9'};
    sds value = sdsnewlen(bytes, sizeof(bytes));
    EXPECT_FALSE(internPackSet(hash, field, sizeof(field), value));
    EXPECT_TRUE(internPackSet(hash, field, sizeof(field), value));
    EXPECT_EQ(1u, internPackLength(hash));
    unsigned char *plain = internPackPlain(hash);
    unsigned char *p = lpFirst(plain);
    ASSERT_TRUE(lpCompare(p, (unsigned char *)field, sizeof(field)));
    p = lpNext(plain, p);
    ASSERT_TRUE(lpCompare(p, (unsigned char *)bytes, sizeof(bytes)));
    EXPECT_EQ(nullptr, lpNext(plain, p));
    lpFree(plain);
    EXPECT_TRUE(internPackDelete(hash, field, sizeof(field)));
    EXPECT_FALSE(internPackDelete(hash, field, sizeof(field)));
    sdsfree(value);
    decrRefCount(hash);
}

TEST_F(InternTest, AdmissionFingerprintCollisionCreatesCurrentBytes) {
    /* Pin the admission slot. The pigeonhole bound guarantees a collision
     * between two distinct names in its 14-bit fingerprint. */
    uint32_t first[16384] = {0};
    uint32_t a = 0, b = 0;
    for (uint32_t n = 1; !a; n++) {
        uint64_t h = hashtableGenHashFunction((const char *)&n, sizeof(n));
        if (h % 1024 != 0) continue;
        unsigned fp = h >> 50;
        a = first[fp];
        first[fp] = n;
        b = n;
    }
    EXPECT_EQ(0, internSymbolAcquire((const char *)&a, sizeof(a), true));
    uint16_t id = internSymbolAcquire((const char *)&b, sizeof(b), true);
    ASSERT_NE(0, id);
    EXPECT_EQ(0, memcmp(internSymbolString(id), &b, sizeof(b)));
    uint16_t other = internSymbolAcquire((const char *)&a, sizeof(a), true);
    ASSERT_NE(0, other);
    EXPECT_NE(id, other);
    EXPECT_EQ(0, memcmp(internSymbolString(other), &a, sizeof(a)));
    sdsfree(internSymbolString(id));
    sdsfree(internSymbolString(other));
}

TEST_F(InternTest, NativeTailCanBeDetachedAndRejoined) {
    unsigned char *left = lpNew(128), *right = lpNew(32);
    unsigned char field[] = {0, 0xff, 0x80};
    left = lpAppendInteger(left, -32);
    left = lpAppend(left, field, sizeof(field));
    unsigned char *original = lpDup(left);
    right = lpAppend(right, field, sizeof(field));
    EXPECT_EQ(lpEntryBytes(field, sizeof(field)), lpPayloadBytes(right));
    lpTruncateTail(left, lpLast(left), 1);
    EXPECT_EQ(1u, lpCachedLength(left));
    lpAppendPayload(left, right);
    ASSERT_EQ(lpBytes(original), lpBytes(left));
    EXPECT_EQ(0, memcmp(original, left, lpBytes(left)));
    lpFree(original);
    lpFree(left);
    lpFree(right);
}

#if SIZE_MAX > UINT32_MAX
TEST_F(InternTest, OversizedLookupCannotAliasNativePrefix) {
    unsigned char filler[8192] = {0};
    robj *set = createSetListpackObject();
    unsigned char *lp = (unsigned char *)objectGetVal(set);
    lp = lpAppend(lp, (unsigned char *)"a", 1);
    objectSetVal(set, lpAppend(lp, filler, sizeof(filler)));
    internPartsTryStart(set);
    ASSERT_EQ((unsigned int)OBJ_ENCODING_INTERNPARTS, set->encoding);
    EXPECT_NE(nullptr, internPartsFind(set, "a", 1));
    EXPECT_EQ(nullptr, internPartsFind(set, "a", (size_t)UINT32_MAX + 2));
    EXPECT_EQ(1, setTypeRemoveAux(set, (char *)filler, sizeof(filler), 0, 0));
    decrRefCount(set);
}
#endif

TEST_F(InternTest, LargeSetIdsSurviveSplitsAndSlotReuse) {
    robj *a = createSetObject();
    robj *b = createSetObject();
    char buf[24];
    for (unsigned i = 0; i < 4096; i++) {
        int len = snprintf(buf, sizeof(buf), "member-%u", i);
        ASSERT_EQ(1, setTypeAddAux(a, buf, len, 0, 0));
    }
    EXPECT_EQ((unsigned)OBJ_ENCODING_INTERNSET, a->encoding);
    for (unsigned i = 0; i < 4096; i++) {
        int len = snprintf(buf, sizeof(buf), "member-%u", i);
        ASSERT_EQ(1, setTypeAddAux(b, buf, len, 0, 0));
        ASSERT_EQ(0, setTypeAddAux(a, buf, len, 0, 0));
        ASSERT_EQ(1, setTypeRemoveAux(a, buf, len, 0, 0));
        ASSERT_EQ(1, setTypeIsMemberAux(b, buf, len, 0, 0));
    }
    /* Recycle freed slots while their neighbours in the same pages are live. */
    for (unsigned i = 0; i < 4096; i += 2) {
        int len = snprintf(buf, sizeof(buf), "member-%u", i);
        ASSERT_EQ(1, setTypeRemoveAux(b, buf, len, 0, 0));
        buf[0] = 'M';
        ASSERT_EQ(1, setTypeAddAux(a, buf, len, 0, 0));
    }
    for (unsigned i = 0; i < 4096; i++) {
        int len = snprintf(buf, sizeof(buf), "member-%u", i);
        EXPECT_EQ((int)(i & 1), setTypeIsMemberAux(b, buf, len, 0, 0));
        buf[0] = 'M';
        EXPECT_EQ((int)!(i & 1), setTypeIsMemberAux(a, buf, len, 0, 0));
    }
    decrRefCount(a);
    decrRefCount(b);
    while (internDrainPending()) internBeforeSleep();
    internInfo stats;
    internGetInfo(&stats);
    EXPECT_EQ(0u, stats.refs);
}

TEST_F(InternTest, LargeSetSaturatedRecordUsesPrivateMember) {
    robj *a = createSetObject();
    robj *b = createSetObject();
    char value[] = "saturate-me";
    ASSERT_EQ(1, setTypeAddAux(a, value, sizeof(value) - 1, 0, 0));
    char *str;
    size_t len;
    int64_t num;
    ASSERT_EQ(OBJ_ENCODING_INTERNSET, setTypeRandomElement(a, &str, &len, &num));
    ASSERT_NE(nullptr, str);
    /* Text slots store a 32-bit reference count immediately before the bytes. */
    uint32_t *refs = (uint32_t *)(void *)str - 1;
    ASSERT_EQ(1u, *refs);
    *refs = UINT32_MAX;
    EXPECT_EQ(0, setTypeAddAux(a, value, len, 0, 0));
    EXPECT_EQ(1, setTypeAddAux(b, value, len, 0, 0));
    EXPECT_EQ(1, setTypeRemoveAux(b, value, len, 0, 0));
    EXPECT_EQ(UINT32_MAX, *refs);
    *refs = 1;
    decrRefCount(b);
    decrRefCount(a);
}

TEST_F(InternTest, LoadLinksDoNotCrossGenerations) {
    char buf[96] = {};
    internLoadBegin();
    sds old = loadValue(buf, 1234);
    EXPECT_EQ(internSharedRefcount(old), 1u);
    internLoadEnd();
    internLoadBegin();
    sds current = loadValue(buf, 1234);
    ASSERT_NE(current, old);
    sdsfree(old);
    sds dup = internDupSds(current);
    ASSERT_EQ(dup, current);
    sds again = loadValue(buf, 1234);
    EXPECT_EQ(again, current);
    EXPECT_EQ(internSharedRefcount(current), 3u);
    sdsfree(again);
    internLoadEnd();
    sdsfree(current);
    sdsfree(dup);
}

TEST_F(InternTest, RampCreditRetainsFractionsAndChargesDebt) {
    int64_t credit = 0;
    for (int i = 0; i < 250; i++) credit = internWalkCredit(credit, 1, 4);
    EXPECT_EQ(credit, 1000);
    EXPECT_EQ(internWalkCredit(-1000, 25, 40), 0);
    EXPECT_EQ(internWalkCredit(1000, 25, 200), 6000);
    EXPECT_EQ(internWalkCredit(6000, 0, 40), 6000);
    EXPECT_EQ(internWalkCredit(0, UINT64_MAX, 40), 200000);
    EXPECT_EQ(internWalkCredit(0, UINT64_MAX, 400), 800000);
}

static uint64_t internTestBucket(const void *key) {
    UNUSED(key);
    return 1;
}

static size_t internTestRehashCalls;
static uint64_t internTestRehashHash(const void *key) {
    internTestRehashCalls++;
    return internTestBucket(key);
}

TEST_F(InternTest, IndexRehashMovesOneEntryFromAChain) {
    hashtableType type = {};
    type.hashFunction = internTestRehashHash;
    type.rehash_one_entry = 1;
    hashtable *ht = hashtableCreate(&type);
    ASSERT_TRUE(hashtableExpand(ht, 100));
    for (uintptr_t i = 1; i <= 40; i++) ASSERT_TRUE(hashtableAdd(ht, (void *)i));
    ASSERT_TRUE(hashtableExpand(ht, 300));
    size_t hashes = 0;
    while (hashtableIsRehashing(ht)) {
        internTestRehashCalls = 0;
        hashtableRehashOneBucket(ht);
        ASSERT_LE(internTestRehashCalls, 1u);
        hashes += internTestRehashCalls;
    }
    EXPECT_EQ(hashes, 40u);
    for (uintptr_t i = 1; i <= 40; i++) EXPECT_TRUE(hashtableFind(ht, (void *)i, NULL));
    hashtableRelease(ht);
}

TEST_F(InternTest, ReleasesAnEmptySourceOneFragmentAtATime) {
    hashtableType type = {};
    type.hashFunction = internTestBucket;
    type.instant_rehashing = 1;
    hashtable *ht = hashtableCreate(&type);
    for (uintptr_t i = 1; i <= 80; i++) ASSERT_TRUE(hashtableAdd(ht, (void *)i));
    size_t children = hashtableChainedBuckets(ht, 0);
    ASSERT_GT(children, 1u);
    size_t roots = hashtableBuckets(ht);
    hashtableWalk walk = {};
    hashtablePosition pos;
    void **ref;
    while (hashtableWalkStep(ht, &walk, &ref, &pos)) {
        if (ref) hashtableWalkPop(ht, &pos);
    }
    ASSERT_EQ(hashtableSize(ht), 0u);
    size_t cursor = 0, units = 0, remaining = children;
    while (hashtablePruneEmptyStep(ht, &cursor)) {
        size_t next = hashtableChainedBuckets(ht, 0);
        ASSERT_LE(remaining - next, 1u);
        remaining = next;
        units++;
    }
    EXPECT_EQ(remaining, 0u);
    EXPECT_LE(units, roots + children);
    hashtableRelease(ht);
}
