/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <pthread.h>

extern "C" {
#include "zmalloc.h"
}

class ZmallocTest : public ::testing::Test {};

static void *checkSmallUsableSizes(void *) {
    size_t before = zmalloc_used_memory();
    for (int pass = 0; pass < 2; pass++) {
        for (size_t req = 0; req <= 257; req++) {
            size_t usable;
            void *ptr = zmalloc_usable(req, &usable);
#ifdef USE_JEMALLOC
            EXPECT_EQ(usable, je_nallocx(req ? req : sizeof(long), 0)) << req;
#endif
            EXPECT_EQ(usable, zmalloc_usable_size(ptr)) << req;
            EXPECT_EQ(zmalloc_used_memory(), before + zmalloc_size(ptr)) << req;
            zfree(ptr);
        }
    }
    EXPECT_EQ(zmalloc_used_memory(), before);
    return NULL;
}

TEST_F(ZmallocTest, SmallUsableSizesColdAndWarm) {
    /* The test runner may have already allocated some of these sizes. */
    pthread_t worker;
    ASSERT_EQ(pthread_create(&worker, NULL, checkSmallUsableSizes, NULL), 0);
    ASSERT_EQ(pthread_join(worker, NULL), 0);
}

TEST_F(ZmallocTest, CallocAndReallocUsableSizes) {
    const size_t requests[] = {0, 15, 16, 17, 255, 256, 257, 513};
    size_t before = zmalloc_used_memory();
    for (size_t from : requests) {
        for (size_t to : requests) {
            size_t usable;
            unsigned char *ptr = (unsigned char *)zcalloc_usable(from, &usable);
            EXPECT_EQ(usable, zmalloc_usable_size(ptr));
            EXPECT_EQ(zmalloc_used_memory(), before + zmalloc_size(ptr));
            for (size_t i = 0; i < from; i++) EXPECT_EQ(ptr[i], 0);
            memset(ptr, 0xa5, from);

            ptr = (unsigned char *)zrealloc_usable(ptr, to, &usable);
            if (to == 0) {
                EXPECT_EQ(ptr, nullptr);
                EXPECT_EQ(usable, 0u);
            } else {
                EXPECT_EQ(usable, zmalloc_usable_size(ptr));
                EXPECT_EQ(zmalloc_used_memory(), before + zmalloc_size(ptr));
                for (size_t i = 0; i < from && i < to; i++) EXPECT_EQ(ptr[i], 0xa5);
                zfree(ptr);
            }
            EXPECT_EQ(zmalloc_used_memory(), before);
        }
    }
}

typedef struct {
    void *blocks[8];
} workerAllocations;

static void *allocateSmallBlocks(void *arg) {
    workerAllocations *allocs = (workerAllocations *)arg;
    const size_t requests[] = {1, 17, 256, 257, 1, 17, 256, 257};
    for (size_t i = 0; i < sizeof(requests) / sizeof(requests[0]); i++) {
        size_t usable;
        allocs->blocks[i] = zmalloc_usable(requests[i], &usable);
        EXPECT_EQ(usable, zmalloc_usable_size(allocs->blocks[i]));
    }
    return NULL;
}

TEST_F(ZmallocTest, FreeAfterAllocatingWorkersRetire) {
    size_t before = zmalloc_used_memory();
    for (int round = 0; round < 2; round++) {
        pthread_t workers[3];
        workerAllocations allocs[3];
        size_t started = 0;
        for (; started < 3; started++) {
            if (pthread_create(&workers[started], NULL, allocateSmallBlocks, &allocs[started]) != 0) break;
        }
        EXPECT_EQ(started, 3u);
        for (size_t i = 0; i < started; i++) ASSERT_EQ(pthread_join(workers[i], NULL), 0);
        size_t live = 0;
        for (size_t i = 0; i < started; i++) {
            for (void *ptr : allocs[i].blocks) live += zmalloc_size(ptr);
        }
        EXPECT_EQ(zmalloc_used_memory(), before + live);
        for (size_t i = 0; i < started; i++) {
            for (void *ptr : allocs[i].blocks) zfree(ptr);
        }
        EXPECT_EQ(zmalloc_used_memory(), before);
    }
}

TEST_F(ZmallocTest, TestZmallocAllocReallocCallocAndFree) {
    size_t used_memory_before = zmalloc_used_memory();
    void *ptr, *ptr2;

    ptr = zmalloc(123);
    printf("Allocated 123 bytes; used: %lld\n",
           (long long)zmalloc_used_memory() - used_memory_before);

    ptr = zrealloc(ptr, 456);
    printf("Reallocated to 456 bytes; used: %lld\n",
           (long long)zmalloc_used_memory() - used_memory_before);

    ptr2 = zcalloc(123);
    printf("Callocated 123 bytes; used: %lld\n",
           (long long)zmalloc_used_memory() - used_memory_before);

    zfree(ptr);
    zfree(ptr2);
    printf("Freed pointers; used: %lld\n",
           (long long)zmalloc_used_memory() - used_memory_before);

    ASSERT_EQ(zmalloc_used_memory(), used_memory_before);
}

TEST_F(ZmallocTest, TestZmallocAllocZeroByteAndFree) {
    size_t used_memory_before = zmalloc_used_memory();
    void *ptr;

    ptr = zmalloc(0);
    printf("Allocated 0 bytes; used: %zu\n", zmalloc_used_memory());
    zfree(ptr);

    ASSERT_EQ(zmalloc_used_memory(), used_memory_before);
}

TEST_F(ZmallocTest, TestZmallocCacheAlignedAllocAndFree) {
    size_t used_memory_before = zmalloc_used_memory();
    void *ptr = zmalloc_cache_aligned(123);
    uintptr_t alignment;
    size_t usable_size;

    ASSERT_NE(ptr, nullptr);
    alignment = (uintptr_t)ptr % CACHE_LINE_SIZE;
    usable_size = zmalloc_usable_size(ptr);

    zfree(ptr);

    ASSERT_EQ(alignment, 0u);
    ASSERT_GE(usable_size, 123u);
    ASSERT_EQ(zmalloc_used_memory(), used_memory_before);
}

TEST_F(ZmallocTest, TestZmallocExternalUsedMemory) {
    size_t used_memory_before = zmalloc_used_memory();
    size_t external_memory_before = zmalloc_used_external_memory();

    ASSERT_EQ(zmalloc_increase_used_memory_external(123), 0);
    ASSERT_EQ(zmalloc_used_external_memory(), external_memory_before + 123);
    ASSERT_EQ(zmalloc_used_memory(), used_memory_before + 123);

    ASSERT_EQ(zmalloc_decrease_used_memory_external(123), 0);
    ASSERT_EQ(zmalloc_used_external_memory(), external_memory_before);
    ASSERT_EQ(zmalloc_used_memory(), used_memory_before);
}

TEST_F(ZmallocTest, TestZmallocExternalUsedMemoryBounds) {
    size_t external_memory_before = zmalloc_used_external_memory();

    ASSERT_EQ(zmalloc_decrease_used_memory_external(external_memory_before + 1), -1);
    if (external_memory_before == 0) {
        ASSERT_EQ(zmalloc_increase_used_memory_external(1), 0);
        ASSERT_EQ(zmalloc_increase_used_memory_external(SIZE_MAX), -1);
        ASSERT_EQ(zmalloc_decrease_used_memory_external(1), 0);
    } else {
        ASSERT_EQ(zmalloc_increase_used_memory_external(SIZE_MAX - external_memory_before + 1), -1);
    }
    ASSERT_EQ(zmalloc_used_external_memory(), external_memory_before);
}
