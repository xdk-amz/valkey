/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include <gtest/gtest.h>
#include <inttypes.h>
#include <string.h>

extern "C" {
#include "cronstats.h"
}

/* The public order of the lines in INFO cronstats. */
static const char *const names[] = {
    "sl_before_sleep", "sl_poll", "sl_read", "sl_write", "sl_aof_always", "sl_reply", "sl_crons",
    "before_sleep", "expire_fast", "evict_batch", "blocked", "tracking_bcast", "aof_flush", "async_free",
    "evict_clients", "server_cron", "expire_slow", "resize", "rehash", "maint", "maint_reconcile",
    "maint_rehash", "maint_resize", "maint_expire", "maint_replay", "maint_feed", "maint_fields",
    "defrag_monitor", "mem_stats", "replication_cron", "cluster_cron", "modules_cron", "persistence",
    "server_cron_rest", "clients_timeproc", "defrag_timeproc", "eviction_timeproc", "bgiteration_feed",
    "module_timers", "other_timers"};
static_assert(sizeof(names) / sizeof(names[0]) == CRON_JOB_COUNT, "missing cron job name");

struct expectedStats {
    uint64_t calls, usec, max_usec;
    uint64_t cpu_calls, cpu_usec, cpu_max_usec;
    uint64_t hist[CRON_STATS_HIST_BUCKETS];
};

static void recordWall(expectedStats *stats, int job, uint64_t us) {
    cronStatsRecord(job, us);
    expectedStats *s = &stats[job];
    s->calls++;
    s->usec += us;
    if (us > s->max_usec) s->max_usec = us;
    int b = 0;
    while (us >= 2 && b < CRON_STATS_HIST_BUCKETS - 1) {
        us /= 2;
        b++;
    }
    s->hist[b]++;
}

static void expectSection(const expectedStats *stats) {
    sds expected = sdsnew("# Cronstats\r\n");
    uint64_t total = 0;
    for (int j = 0; j < CRON_JOB_COUNT; j++) {
        const expectedStats *s = &stats[j];
        total += s->usec;
        expected = sdscatprintf(expected, "cron_%s:calls=%" PRIu64 ",usec=%" PRIu64 ",max_usec=%" PRIu64,
                                names[j], s->calls, s->usec, s->max_usec);
        if (s->cpu_calls) {
            expected = sdscatprintf(expected, ",cpu_calls=%" PRIu64 ",cpu_usec=%" PRIu64 ",cpu_max_usec=%" PRIu64,
                                    s->cpu_calls, s->cpu_usec, s->cpu_max_usec);
        }
        expected = sdscat(expected, ",hist=");
        for (int b = 0; b < CRON_STATS_HIST_BUCKETS; b++) {
            expected = sdscatprintf(expected, "%s%" PRIu64, b ? "/" : "", s->hist[b]);
        }
        expected = sdscat(expected, "\r\n");
    }
    sds actual = cronStatsInfoString(sdsempty());
    EXPECT_EQ(0, sdscmp(expected, actual));
    EXPECT_EQ(total, cronStatsUsecRange(0, CRON_JOB_COUNT - 1));
    sdsfree(actual);
    sdsfree(expected);
}

TEST(CronStatsTest, WallSamplesMatchAllHistogramBuckets) {
    expectedStats stats[CRON_JOB_COUNT] = {};
    cronStatsReset();
    recordWall(stats, CRON_JOB_BS_BLOCKED, 0);
    expectSection(stats);
    recordWall(stats, CRON_JOB_BS_BLOCKED, 1);
    expectSection(stats); /* One microsecond can set the maximum. */
    for (int b = 1; b < CRON_STATS_HIST_BUCKETS; b++) {
        uint64_t edge = UINT64_C(1) << b;
        for (int i = 0; i < b; i++) recordWall(stats, CRON_JOB_BS_BLOCKED, edge);
        recordWall(stats, CRON_JOB_BS_BLOCKED, 2 * edge - 1);
    }
    recordWall(stats, CRON_JOB_BS_BLOCKED, UINT64_MAX);
    cronStatsRecord(-1, 0);
    cronStatsRecord(CRON_JOB_COUNT, 2);
    expectSection(stats);
    cronStatsReset();
}

TEST(CronStatsTest, InterleavedWallAndCpuSamplesAcrossReset) {
    expectedStats stats[CRON_JOB_COUNT] = {};
    cronStatsReset();
    recordWall(stats, CRON_JOB_SL_POLL, 1);
    cronStatsRecordCpu(CRON_JOB_MAINT_REHASH, 7);
    recordWall(stats, CRON_JOB_MAINT_REHASH, 4);
    cronStatsRecordCpu(CRON_JOB_MAINT_REHASH, 3);
    cronStatsRecordCpu(CRON_JOB_OTHER_TIMERS, 0);
    recordWall(stats, CRON_JOB_SL_POLL, 0);
    stats[CRON_JOB_MAINT_REHASH].cpu_calls = 2;
    stats[CRON_JOB_MAINT_REHASH].cpu_usec = 10;
    stats[CRON_JOB_MAINT_REHASH].cpu_max_usec = 7;
    stats[CRON_JOB_OTHER_TIMERS].cpu_calls = 1;
    expectSection(stats);

    cronStatsReset();
    memset(stats, 0, sizeof(stats));
    expectSection(stats);
    recordWall(stats, CRON_JOB_OTHER_TIMERS, 1);
    recordWall(stats, CRON_JOB_MAINT_REHASH, 0);
    expectSection(stats);
    cronStatsReset();
}
