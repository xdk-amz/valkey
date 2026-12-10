/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

/* freeClientArgv with no active IO thread: every reference the client owns is released exactly once
 * (a live outside reference survives with one count less, terminal values and the vector go back to the
 * allocator), shared arguments are left alone, and a rewritten argv's borrowed original stays with its
 * owner while an owned original is freed. Allocator balance is read from zmalloc_used_memory(). */

#include "generated_wrappers.hpp"

#include <cstring>

extern "C" {
#include "server.h"
}

class FreeClientArgvTest : public ::testing::Test {
  protected:
    client *c = nullptr;
    int saved_active = 0;

    void SetUp() override {
        saved_active = server.active_io_threads_num;
        server.active_io_threads_num = 1;
        c = (client *)zcalloc(sizeof(client));
    }

    void TearDown() override {
        zfree(c);
        server.active_io_threads_num = saved_active;
    }

    static robj *rawString(size_t len, char fill) {
        sds s = sdsnewlen(SDS_NOINIT, len);
        memset(s, fill, len);
        return createObject(OBJ_STRING, s);
    }

    static robj **vector(int n) { return (robj **)zmalloc(sizeof(robj *) * n); }
};

TEST_F(FreeClientArgvTest, ReleasesEachOwnedReferenceOnce) {
    size_t start = zmalloc_used_memory();
    robj *held = createStringObject("held", 4);
    incrRefCount(held); /* the test's own live reference */
    robj *shared_arg = makeObjectShared(createStringObject("shared", 6));
    size_t before = zmalloc_used_memory();

    robj **argv = vector(5);
    argv[0] = createStringObject("SET", 3); /* terminal, embedded */
    argv[1] = held;                         /* the client's reference to a live object */
    argv[2] = rawString(300, 'r');          /* terminal, raw */
    argv[3] = shared_arg;                   /* shared: never released */
    argv[4] = createIntsetObject();         /* terminal, not a string */
    c->argv = argv;
    c->argc = 5;
    c->argv_len = 5;
    c->argv_len_sum = 3 + 4 + 300 + 6;

    freeClientArgv(c);

    EXPECT_EQ(zmalloc_used_memory(), before);
    EXPECT_EQ(held->refcount, 1u);
    EXPECT_EQ(shared_arg->refcount, (unsigned)OBJ_SHARED_REFCOUNT);
    EXPECT_EQ(c->argv, nullptr);
    EXPECT_EQ(c->argc, 0);
    EXPECT_EQ(c->argv_len, 0);
    EXPECT_EQ(c->argv_len_sum, 0u);
    decrRefCount(held);
    /* The shared argument outlived freeClientArgv as it must; a shared object is never freed by
     * decrRefCount, so the test returns it to a sole reference to reclaim it. */
    shared_arg->refcount = 1;
    decrRefCount(shared_arg);
    EXPECT_EQ(zmalloc_used_memory(), start);
}

TEST_F(FreeClientArgvTest, ZeroArgumentsFreeTheVectorOnly) {
    size_t before = zmalloc_used_memory();
    c->argv = vector(4);
    c->argc = 0;
    freeClientArgv(c);
    EXPECT_EQ(zmalloc_used_memory(), before);
    EXPECT_EQ(c->argv, nullptr);

    c->argv = nullptr;
    c->argc = 0;
    freeClientArgv(c);
    EXPECT_EQ(zmalloc_used_memory(), before);
}

TEST_F(FreeClientArgvTest, OwnedRewriteFreedBorrowedOriginalKept) {
    robj **orig = vector(3);
    orig[0] = createStringObject("SET", 3);
    orig[1] = createStringObject("k", 1);
    orig[2] = rawString(200, 'v');
    size_t before = zmalloc_used_memory();

    /* A rewrite (as SET EX -> PXAT is propagated) owns its vector and a reference to each kept
     * argument; the original is borrowed (a script or module call owns it). */
    robj **rw = vector(5);
    rw[0] = orig[0];
    incrRefCount(rw[0]);
    rw[1] = orig[1];
    incrRefCount(rw[1]);
    rw[2] = orig[2];
    incrRefCount(rw[2]);
    rw[3] = createStringObject("PXAT", 4);
    rw[4] = rawString(64, '9');
    c->flag.argv_borrowed = 1;
    c->original_argv = orig;
    c->original_argc = 3;
    c->argv = rw;
    c->argc = 5;

    freeClientArgv(c);
    EXPECT_EQ(c->argv, nullptr);
    EXPECT_EQ(c->original_argv, orig); /* the original is released separately */
    freeClientOriginalArgv(c);
    EXPECT_EQ(c->original_argv, nullptr);
    EXPECT_EQ(c->original_argc, 0);

    EXPECT_EQ(zmalloc_used_memory(), before);
    for (int i = 0; i < 3; i++) EXPECT_EQ(orig[i]->refcount, 1u);
    for (int i = 0; i < 3; i++) decrRefCount(orig[i]);
    zfree(orig);
}

TEST_F(FreeClientArgvTest, OwnedRewriteAndOwnedOriginalBothFreed) {
    size_t before = zmalloc_used_memory();
    robj **orig = vector(2);
    orig[0] = createStringObject("GETEX", 5);
    orig[1] = rawString(100, 'k');
    robj **rw = vector(2);
    rw[0] = createStringObject("GET", 3);
    rw[1] = orig[1];
    incrRefCount(rw[1]);
    c->original_argv = orig;
    c->original_argc = 2;
    c->argv = rw;
    c->argc = 2;

    freeClientArgv(c);
    EXPECT_EQ(orig[1]->refcount, 1u); /* the original's reference is still there */
    freeClientOriginalArgv(c);

    EXPECT_EQ(zmalloc_used_memory(), before);
    EXPECT_EQ(c->argv, nullptr);
    EXPECT_EQ(c->original_argv, nullptr);
}

TEST_F(FreeClientArgvTest, BorrowedUnrewrittenArgvIsNotReleased) {
    robj **argv = vector(2);
    argv[0] = createStringObject("GET", 3);
    argv[1] = createStringObject("k", 1);
    size_t before = zmalloc_used_memory();
    c->flag.argv_borrowed = 1;
    c->argv = argv;
    c->argc = 2;

    freeClientArgv(c);
    EXPECT_EQ(zmalloc_used_memory(), before);
    EXPECT_EQ(c->argv, nullptr);
    EXPECT_EQ(argv[0]->refcount, 1u);
    EXPECT_EQ(argv[1]->refcount, 1u);
    decrRefCount(argv[0]);
    decrRefCount(argv[1]);
    zfree(argv);
}
