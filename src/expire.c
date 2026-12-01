/* Implementation of EXPIRE (keys with fixed time to live).
 *
 * ----------------------------------------------------------------------------
 *
 * Copyright (c) 2009-2016, Redis Ltd.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "cluster.h"
#include "cluster_migrateslots.h"
#include "util.h"
#include "bgiteration.h"
#include "maint.h"
#include "module.h"
#include "staged_loop.h"
#include "io_threads.h"

#include <stdatomic.h>

/*-----------------------------------------------------------------------------
 * Incremental collection of expired keys.
 *
 * When keys are accessed they are expired on-access. However we need a
 * mechanism in order to ensure keys are eventually removed when expired even
 * if no access is performed on them.
 *----------------------------------------------------------------------------*/

/* Constants table from pow(0.98, 1) to pow(0.98, 16).
 * Help calculating the db->avg_ttl. */
static double avg_ttl_factor[16] = {0.98, 0.9604, 0.941192, 0.922368, 0.903921, 0.885842, 0.868126, 0.850763,
                                    0.833748, 0.817073, 0.800731, 0.784717, 0.769022, 0.753642, 0.738569, 0.723798};

/* Helper function for the activeExpireCycle() function.
 * This function will try to expire the key-value entry 'val'.
 *
 * If the key is found to be expired, it is removed from the database and
 * 1 is returned. Otherwise, no operation is performed and 0 is returned.
 *
 * When a key is expired, ectx->stat_expiredkeys is incremented.
 *
 * The parameter 'now' is the current time in milliseconds as is passed
 * to the function to avoid too many gettimeofday() syscalls. */
int activeExpireCycleTryExpire(serverDb *db, robj *val, mstime_t now, int didx) {
    mstime_t t = objectGetExpire(val);
    serverAssert(t >= 0);
    if (now > t) {
        enterExecutionUnit(1, 0);
        sds key = objectGetKey(val);
        robj *keyobj = createStringObject(key, sdslen(key));
        deleteExpiredKeyAndPropagateWithDictIndex(db, keyobj, didx);
        decrRefCount(keyobj);
        ectx->dirty++;
        exitExecutionUnit();
        return 1;
    } else {
        return 0;
    }
}

/* Try to expire a few timed out keys. The algorithm used is adaptive and
 * will use few CPU cycles if there are few expiring keys; otherwise,
 * it will get more aggressive to avoid that too much memory is used by
 * keys that can be removed from the keyspace.
 *
 * Every expire cycle tests multiple databases: the next call will start
 * again from the next db. No more than CRON_DBS_PER_CALL databases are
 * tested at every iteration.
 *
 * The function can perform more or less work, depending on the "type"
 * argument. It can execute a "fast cycle" or a "slow cycle". The slow
 * cycle is the main way we collect expired cycles: this happens with
 * the "server.hz" frequency (usually 10 hertz).
 *
 * However the slow cycle can exit for timeout, since it used too much time.
 * For this reason the function is also invoked to perform a fast cycle
 * at every event loop cycle, in the beforeSleep() function. The fast cycle
 * will try to perform less work, but will do it much more often.
 *
 * The following are the details of the two expire cycles and their stop
 * conditions:
 *
 * If type is ACTIVE_EXPIRE_CYCLE_FAST the function will try to run a
 * "fast" expire cycle that takes no longer than ACTIVE_EXPIRE_CYCLE_FAST_DURATION
 * microseconds, and is not repeated again before the same amount of time.
 * The cycle will also refuse to run at all if the latest slow cycle did not
 * terminate because of a time limit condition.
 *
 * If type is ACTIVE_EXPIRE_CYCLE_SLOW, that normal expire cycle is
 * executed, where the time limit is a percentage of the REDIS_HZ period
 * as specified by the ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC define. In the
 * fast cycle, the check of every database is interrupted once the number
 * of already expired keys in the database is estimated to be lower than
 * a given percentage, in order to avoid doing too much work to gain too
 * little memory.
 *
 * The configured expire "effort" will modify the baseline parameters in
 * order to do more work in both the fast and slow expire cycles.
 */

#define ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP 20    /* Keys for each DB loop. */
#define ACTIVE_EXPIRE_CYCLE_FAST_DURATION 1000  /* Microseconds. */
#define ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC 25   /* Max % of CPU to use. */
#define ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE 10 /* % of stale keys after which */

/* Data used by the key expire kvstore scan callback. */
typedef struct {
    serverDb *db;
    mstime_t now;
    unsigned long sampled; /* num keys checked */
    unsigned long expired; /* num keys expired */
    mstime_t ttl_sum;      /* sum of ttl for key with ttl not yet expired */
    int ttl_samples;       /* num keys with ttl not yet expired */

    /* Entry-specific fields */
    unsigned long max_entries;     /* Max number of entries (e.g. fields) to expire during this scan */
    bool has_more_expired_entries; /* True if the hash likely has more fields to expire */
} expireScanData;

typedef struct activeExpireFieldIterator {
    int current_db;
    unsigned long cursor; /* Cursor for keys with volatile items (field-level TTL) */
} activeExpireFieldIterator;

void expireScanCallback(void *privdata, void *entry, int didx) {
    robj *val = entry;
    expireScanData *data = privdata;
    mstime_t ttl = objectGetExpire(val) - data->now;
    if (activeExpireCycleTryExpire(data->db, val, data->now, didx)) {
        data->expired++;
        /* Propagate the DEL command */
        postExecutionUnitOperations();
    }
    if (ttl > 0) {
        /* We want the average TTL of keys yet not expired. */
        data->ttl_sum += ttl;
        data->ttl_samples++;
    }
    data->sampled++;
}

/* Expires up to `max_entries` fields from a hash with volatile fields.
 * Sets `has_more_expired_entries` if more remain. Updates stats. */
void fieldExpireScanCallback(void *privdata, void *volaKey, int didx) {
    expireScanData *data = privdata;
    robj *o = volaKey;
    serverAssert(o);
    serverAssert(hashTypeHasVolatileFields(o));

    data->has_more_expired_entries = false;
    data->sampled++;

    if (bgIteration_isEntryInuse(o)) return;

    mstime_t now = server.mstime;
    size_t expired_fields = dbReclaimExpiredFields(o, data->db, now, data->max_entries, didx);
    if (expired_fields) {
        data->has_more_expired_entries = (expired_fields == data->max_entries);
        data->expired++;
    }
}

static int expireShouldSkipTableForSamplingCb(hashtable *ht) {
    long long numkeys = hashtableSize(ht);
    unsigned long buckets = hashtableBuckets(ht);
    /* When there are less than 1% filled buckets, sampling the key
     * space is expensive, so stop here waiting for better times...
     * The dictionary will be resized asap. */
    if (buckets > 0 && (numkeys * 100 / buckets < 1)) {
        return 1;
    }
    return 0;
}

/* Returns the zero-based active expire effort level.
 *
 * Internally we use a 0-based effort level (0–9), while the server config
 * exposes it as 1–10. This helper normalizes it for internal use. */
static int activeExpireEffort(void) {
    return server.active_expire_effort - 1;
}

static ustime_t activeExpireCycleJob(enum activeExpiryType jobType, int cycleType, ustime_t timelimit_us) {
    if (timelimit_us <= 0) return 0;

    unsigned long config_cycle_acceptable_stale = ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE - activeExpireEffort();
    unsigned long keys_per_loop =
        ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP + ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP / 4 * activeExpireEffort();

    /* This function has some global state in order to continue the work
     * incrementally across calls. */
    typedef struct {
        unsigned int current_db; /* Index into server.created_db_ids of the next DB to test. */
        bool timelimit_exit;     /* Time limit hit in previous call? */
    } expireState;
    static expireState _expire_state[ACTIVE_EXPIRY_TYPE_COUNT] = {0}; // [KEYS, FIELDS]
    expireState *state = &_expire_state[jobType];
    double *expired_stale_perc[ACTIVE_EXPIRY_TYPE_COUNT] = {
        &server.stat_expired_keys_stale_perc,
        &server.stat_expired_keys_with_vola_stale_perc,
    };

    int j, iteration = 0;
    int dbs_per_call = CRON_DBS_PER_CALL;
    int dbs_performed = 0;
    int time_check_mask; /* Check time limit when (i & mask) == 0, i.e. every (X+1)th of the loop. */
    monotime start = getMonotonicUs();

    if (cycleType == ACTIVE_EXPIRE_CYCLE_FAST) {
        /* Don't start a fast cycle if the previous cycle did not exit
         * for time limit, unless the percentage of estimated stale keys is
         * too high. */
        if (!state->timelimit_exit && *expired_stale_perc[jobType] < config_cycle_acceptable_stale) return 0;
    }

    /* We usually should test CRON_DBS_PER_CALL per iteration, with
     * two exceptions:
     *
     * 1) Don't test more DBs than we have.
     * 2) If last time we hit the time limit, we want to scan all DBs
     * in this iteration, as there is work to do in some DB and we don't want
     * expired keys to use memory for too much time.
     * Only created databases are visited. */
    if (dbs_per_call > server.created_db_count || state->timelimit_exit) dbs_per_call = server.created_db_count;

    state->timelimit_exit = false;

    /* Accumulate some global stats as we expire keys, to have some idea
     * about the number of keys that are already logically expired, but still
     * existing inside the database. */
    long total_sampled = 0;
    long total_expired = 0;

    /* Stop iteration when one of the following conditions is met:
     *
     * 1) We have checked a sufficient number of databases with expiration time.
     * 2) The time limit has been exceeded.
     * 3) All databases have been traversed. */
    for (j = 0; dbs_performed < dbs_per_call && state->timelimit_exit == 0 && j < server.created_db_count; j++) {
        /* Scan callback data including expired and checked count per iteration. */
        expireScanData data = {0};
        /* Increment the DB now so we are sure if we run out of time
         * in the current DB we'll restart from the next. This allows to
         * distribute the time evenly across DBs. server.created_db_ids is
         * read on every iteration, so a database created while keys are
         * expired (for example by a module) is safe. */
        serverDb *db = server.db[server.created_db_ids[state->current_db++ % server.created_db_count]];

        data.ttl_sum = 0;
        data.ttl_samples = 0;
        data.max_entries = keys_per_loop * 4;
        data.db = db;

        int db_done = 0; /* The scan of the current DB is done? */
        int update_avg_ttl_times = 0, repeat = 0;

        kvstoreScanFunction scan_cb;

        kvstore *kvs = NULL;
        if (db) {
            switch (jobType) {
            case KEYS:
                kvs = db->expires;
                scan_cb = expireScanCallback;
                time_check_mask = 0xf; /* For regular keys we can check the time condition every 16 loop iterations */
                break;
            case FIELDS:
                kvs = db->keys_with_volatile_items;
                scan_cb = fieldExpireScanCallback;
                /* For field-level keys we check the time condition every loop iteration.
                 * This is required since we might perform much more operation per single key with many fields.
                 * Limiting the number of fields we scan in each field makes the overall process less efficient.
                 * So we just perform more clock checks after each iteration. */
                time_check_mask = 0x0;
                break;
            default:
                serverPanic("Unknown active expiry job type %d.", jobType);
            }
        }

        if (db && kvstoreSize(kvs)) dbs_performed++;

        /* Continue to expire if at the end of the cycle there are still
         * a big percentage of keys to expire, compared to the number of keys
         * we scanned. The percentage, stored in config_cycle_acceptable_stale
         * is not fixed, but depends on the configured "expire effort". */
        do {
            if (db == NULL) {
                break; /* DB not allocated since it was never used */
            }

            unsigned long num;
            iteration++;

            /* If there is nothing to expire try next DB ASAP. */
            if ((num = kvstoreSize(kvs)) == 0) {
                db->expiry[jobType].avg_ttl = 0;
                break;
            }
            data.now = server.mstime;

            /* The main collection cycle. Scan through keys among keys
             * with an expire set, checking for expired ones. */
            data.sampled = 0;
            data.expired = 0;

            if (num > keys_per_loop) num = keys_per_loop;

            /* Here we access the low level representation of the hash table
             * for speed concerns: this makes this code coupled with dict.c,
             * but it hardly changed in ten years.
             *
             * Note that certain places of the hash table may be empty,
             * so we want also a stop condition about the number of
             * buckets that we scanned. However scanning for free buckets
             * is very fast: we are in the cache line scanning a sequential
             * array of NULL pointers, so we can scan a lot more buckets
             * than keys in the same time. */
            long max_buckets = num * 10;
            long checked_buckets = 0;

            int origin_ttl_samples = data.ttl_samples;

            while (data.sampled < num && checked_buckets < max_buckets) {
                unsigned long cursor = db->expiry[jobType].cursor;
                cursor = kvstoreScan(kvs, cursor, -1, -1, scan_cb,
                                     expireShouldSkipTableForSamplingCb, &data);
                if (!data.has_more_expired_entries) db->expiry[jobType].cursor = cursor;
                if (db->expiry[jobType].cursor == 0 && !data.has_more_expired_entries) {
                    db_done = 1;
                    break;
                }
                checked_buckets++;
            }
            total_expired += data.expired;
            total_sampled += data.sampled;

            /* If find keys with ttl not yet expired, we need to update the average TTL stats once. */
            if (data.ttl_samples - origin_ttl_samples > 0) update_avg_ttl_times++;

            /* We don't repeat the cycle for the current database if the db is done
             * for scanning or an acceptable number of stale keys (logically expired
             * but yet not reclaimed). */
            repeat = db_done
                         ? 0
                         : (data.sampled == 0 || (data.expired * 100 / data.sampled) > config_cycle_acceptable_stale);

            /* We can't block forever here even if there are many keys to
             * expire. So after a given amount of microseconds return to the
             * caller waiting for the other active expire cycle. */
            if ((iteration & 0xf) == 0 ||
                !repeat) { /* Update the average TTL stats every 16 iterations or about to exit. */
                /* Update the average TTL stats for this database,
                 * because this may reach the time limit. */
                if (data.ttl_samples && jobType == KEYS) {
                    /* Average TTL is calculated only for keys, as there's currently
                     * no reliable way to compute it for fields. */

                    mstime_t avg_ttl = data.ttl_sum / data.ttl_samples;

                    /* Do a simple running average with a few samples.
                     * We just use the current estimate with a weight of 2%
                     * and the previous estimate with a weight of 98%. */
                    if (db->expiry[jobType].avg_ttl == 0) {
                        db->expiry[jobType].avg_ttl = avg_ttl;
                    } else {
                        /* The origin code is as follow.
                         * for (int i = 0; i < update_avg_ttl_times; i++) {
                         *   db->avg_ttl = (db->avg_ttl/50)*49 + (avg_ttl/50);
                         * }
                         * We can convert the loop into a sum of a geometric progression.
                         * db->avg_ttl = db->avg_ttl * pow(0.98, update_avg_ttl_times) +
                         *                  avg_ttl / 50 * (pow(0.98, update_avg_ttl_times - 1) + ... + 1)
                         *             = db->avg_ttl * pow(0.98, update_avg_ttl_times) +
                         *                  avg_ttl * (1 - pow(0.98, update_avg_ttl_times))
                         *             = avg_ttl +  (db->avg_ttl - avg_ttl) * pow(0.98, update_avg_ttl_times)
                         * Notice that update_avg_ttl_times is between 1 and 16, we use a constant table
                         * to accelerate the calculation of pow(0.98, update_avg_ttl_times).*/
                        db->expiry[jobType].avg_ttl = avg_ttl + (db->expiry[jobType].avg_ttl - avg_ttl) * avg_ttl_factor[update_avg_ttl_times - 1];
                    }
                    update_avg_ttl_times = 0;
                    data.ttl_sum = 0;
                    data.ttl_samples = 0;
                }
            }
            /* check time limit for every FIELDS job iteration or every 16 iterations for KEYS. */
            if ((iteration & time_check_mask) == 0) {
                if (elapsedUs(start) > (uint64_t)timelimit_us) {
                    state->timelimit_exit = 1;
                    server.stat_expired_time_cap_reached_count++;
                    break;
                }
            }
        } while (repeat);
    }

    ustime_t elapsed = (ustime_t)elapsedUs(start);
    if (jobType == KEYS) {
        latencyTraceIfNeeded(db, expire_cycle_keys, elapsed);
    } else if (jobType == FIELDS) {
        latencyTraceIfNeeded(db, expire_cycle_fields, elapsed);
    }

    /* Update our estimate of keys existing but yet to be expired.
     * Running average with this sample accounting for 5%. */
    double current_perc;
    if (total_sampled) {
        current_perc = (double)total_expired / total_sampled;
    } else
        current_perc = 0;
    *expired_stale_perc[jobType] = (current_perc * 0.05) + (*expired_stale_perc[jobType] * 0.95);

    return elapsed;
}

/* ---------------------------------------------------------------------------
 * Active expire of keys in MAINT lanes
 *
 * Each lane expires keys table by table in the tables it claimed, unlinking expired values without
 * their per-delete effects; main replays those effects after the phase (maint.c). Hash fields stay on
 * main. Per-table cursors replace the per-db cursor; per-thread results are merged on main.
 * ------------------------------------------------------------------------- */

typedef struct {
    unsigned long sampled;
    unsigned long expired;
    unsigned long freed;    /* expired keys the lane freed itself (no observer, no propagation) */
    unsigned long fields;   /* expired hash fields this lane deleted; main bulk-adds to stat_expiredfields */
    unsigned long fsampled; /* hashes with volatile fields this lane sampled */
    unsigned long fexpired; /* sampled hashes that had expired fields */
    long long dirty;        /* dirty increments this lane made (free-inline field path); main bulk-adds */
    int hit_limit;
} laneExpireStats;

/* When no observer and no propagation watch an expired key, a lane frees the value itself instead of
 * logging it for main's per-key replay. Decided once on main before the phase opens (maintExpireReplayNeeded),
 * from state that cannot change during the exclusive MAINT phase. */
static int lane_expire_free_inline = 0;

/* Propagate-only mode: the only observer is propagation (AOF/replica, no exporting slot). A lane records
 * each key's DEL/UNLINK for main to feed to the stream after the phase and frees the value itself (cheap
 * ones in the lane, expensive ones through main), skipping the per-key replay observers. */
static int lane_expire_propagate_only = 0;

/* Replay-bounded phase budget. Instead of pre-dividing the cycle budget per thread, every lane shares
 * one ceiling: a lane stops once the phase's elapsed time plus the keys logged so far across all lanes
 * times the measured per-key replay cost reaches the budget. The replay is serial on main, so bounding
 * it by the real logged-key count (not a moving-average ratio) holds the stall without the overshoot the
 * pre-divided estimate caused in dense expiry. In free-inline mode no key is logged, so lanes run to the
 * full budget. */
static uint64_t lane_expire_budget_us = 0;           /* whole-phase budget */
static monotime lane_expire_phase_start = 0;         /* phase open time, shared by all lanes */
static double lane_expire_replay_us = 0.0;           /* measured per-key replay cost, 0 when freeing inline */
static _Atomic unsigned long lane_expire_logged = 0; /* keys logged for replay so far, all lanes */
/* Hash fields drive their own, larger per-unit main cost (one HDEL carries every expired field, and an
 * emptied hash adds a DEL), so the budget charges them separately: fields logged this phase times the
 * measured per-field feed-or-replay cost. */
static double lane_expire_field_us = 0.0;                   /* measured per-field feed/replay cost, 0 when freeing inline */
static _Atomic unsigned long lane_expire_fields_logged = 0; /* expired fields logged for main, all lanes */

static unsigned long long *lane_expire_cursor = NULL; /* [dbid * tables + didx] */
static unsigned long long *lane_field_cursor = NULL;  /* [dbid * tables + didx], hash-field expiry */
/* [dbid * tables + didx]: the table's last visit stopped while it was still above the acceptable stale
 * level (keys, and hash fields). Such a table starts its next visit with a full sampling loop; any other
 * table starts with one probe sample, so a phase with nothing due samples each table once. */
static unsigned char *lane_expire_stale = NULL;
static unsigned char *lane_field_stale = NULL;
static int lane_expire_tables = 0;
static int lane_expire_hit_limit = 0; /* the last lane run cut a thread off at its budget */
static int lane_expire_behind = 0;    /* the last phase stopped on its budget or found too much expired */
static int lane_expire_posted_type = -1; /* cycle type posted for the next phase; slow wins over fast */
static ustime_t activeExpireCycleOnMain(int type, ustime_t timelimit_us);
static laneExpireStats lane_expire_stats[IO_THREADS_MAX_NUM];
static long long *lane_ttl_sum = NULL;     /* [tid * dbnum + dbid] */
static long long *lane_ttl_samples = NULL; /* [tid * dbnum + dbid] */

static unsigned long activeExpireAcceptableStale(void) {
    return ACTIVE_EXPIRE_CYCLE_ACCEPTABLE_STALE - activeExpireEffort();
}

int activeExpireInLanes(void) {
    if (!server.active_expire_enabled || !iAmPrimary() || server.import_mode) return 0;
    if (!maintParallelReady()) return 0;
    if (isPausedActions(PAUSE_ACTION_EXPIRE)) return 0;
    if (bgIteration_iterationActive() || moduleObservesWrites()) return 0;
    return 1;
}

/* Main, before the MAINT phase opens: does an expired key need main's per-key replay, or can a lane free
 * the value itself? Replay is needed when any observer or propagation would see the delete. All of this
 * state is global or db-wide and cannot change inside the exclusive phase, so one decision covers every
 * key this phase expires. Returns 1 (replay) when any of these hold, 0 (free inline) otherwise:
 *   - keyspace `expired` notifications reach a subscriber (notifyKeyspaceEvent) or a module keyspace sub;
 *   - WATCH is active in any db (signalModifiedKey -> touchWatchedKey);
 *   - tracked keys or BCAST prefixes exist, even with no tracking client left (signalModifiedKey ->
 *     trackingInvalidateKey removes the expired key's entry from the tracking table);
 *   - a client is blocked on keys (signalDeletedKeyAsReady);
 *   - the delete would propagate to AOF, replicas/backlog or an exporting slot (propagateDeletion).
 * Anything it cannot reproduce exactly keeps the replay path: module data-type/key-event listeners and
 * bgIteration already force expire fully onto main (activeExpireInLanes), so they are not re-tested here. */
int maintExpireReplayNeeded(void) {
    /* keyspace `expired` events to pub/sub clients, or any module keyspace subscriber. */
    if ((server.notify_keyspace_events & NOTIFY_EXPIRED) &&
        (server.notify_keyspace_events & (NOTIFY_KEYSPACE | NOTIFY_KEYEVENT)) && serverPubsubSubscriptionCount() > 0)
        return 1;
    if (moduleNotifyKeyspaceSubscribersCnt() > 0) return 1;
    /* tracking: default (per-key RESP3 invalidation) or BCAST (prefix). */
    if (trackingGetTotalKeys() > 0 || trackingHasActivePrefixes()) return 1;
    /* propagation: AOF on, a replica or backlog present, or a slot exporting. */
    if (shouldPropagateExpire()) return 1;
    /* WATCH or a blocked client in any db. */
    for (int dbid = 0; dbid < server.dbnum; dbid++) {
        serverDb *db = server.db[dbid];
        if (!db) continue;
        if (dictSize(db->watched_keys) > 0) return 1;
        if (dictSize(db->blocking_keys) > 0) return 1;
    }
    return 0;
}

void activeExpireSetFreeInline(int free_inline) {
    lane_expire_free_inline = free_inline;
}

/* Main, before the MAINT phase opens: would replay be needed ONLY because the delete propagates (AOF or a
 * replica/backlog), with no other observer and no slot exporting? Then a lane can record each key's
 * DEL/UNLINK for main to feed to the stream after the phase and free the value itself, instead of the full
 * per-key replay. An exporting slot keeps the per-key replay (propagateDeletion feeds the slot-migration
 * job, which this path does not reproduce). Call only when maintExpireReplayNeeded() is already true. */
int maintExpirePropagateOnly(void) {
    if ((server.notify_keyspace_events & NOTIFY_EXPIRED) &&
        (server.notify_keyspace_events & (NOTIFY_KEYSPACE | NOTIFY_KEYEVENT)) && serverPubsubSubscriptionCount() > 0)
        return 0;
    if (moduleNotifyKeyspaceSubscribersCnt() > 0) return 0;
    if (trackingGetTotalKeys() > 0 || trackingHasActivePrefixes()) return 0;
    for (int dbid = 0; dbid < server.dbnum; dbid++) {
        serverDb *db = server.db[dbid];
        if (!db) continue;
        if (dictSize(db->watched_keys) > 0) return 0;
        if (dictSize(db->blocking_keys) > 0) return 0;
    }
    if (clusterIsAnySlotExporting()) return 0;
    /* The only remaining reason replay was needed is AOF or replica/backlog propagation. */
    return shouldPropagateExpire();
}

void activeExpireSetPropagateOnly(int propagate_only) {
    lane_expire_propagate_only = propagate_only;
}

/* Main, before opening the phase: arm the shared replay-bounded budget. budget_us is the whole-phase
 * budget; replay_us is the measured per-key replay cost (pass 0 in free-inline mode, where no key is
 * replayed). Lanes read these and the shared logged-key counter to decide when to stop. */
void activeExpireBudgetBegin(uint64_t budget_us, double replay_us, double field_us) {
    lane_expire_budget_us = budget_us;
    lane_expire_replay_us = lane_expire_free_inline ? 0.0 : replay_us;
    lane_expire_field_us = lane_expire_free_inline ? 0.0 : field_us;
    lane_expire_phase_start = getMonotonicUs();
    atomic_store_explicit(&lane_expire_logged, 0, memory_order_relaxed);
    atomic_store_explicit(&lane_expire_fields_logged, 0, memory_order_relaxed);
}

void activeExpireLaneBegin(void) {
    lane_expire_posted_type = -1;
    int tables = server.cluster_enabled ? CLUSTER_SLOTS : 1 << server.keyspace_shard_bits;
    if (lane_expire_tables != tables) {
        zfree(lane_expire_cursor);
        zfree(lane_field_cursor);
        zfree(lane_expire_stale);
        zfree(lane_field_stale);
        lane_expire_cursor = zcalloc(sizeof(unsigned long long) * server.dbnum * tables);
        lane_field_cursor = zcalloc(sizeof(unsigned long long) * server.dbnum * tables);
        lane_expire_stale = zcalloc((size_t)server.dbnum * tables);
        lane_field_stale = zcalloc((size_t)server.dbnum * tables);
        lane_expire_tables = tables;
    }
    if (!lane_ttl_sum) {
        lane_ttl_sum = zcalloc(sizeof(long long) * IO_THREADS_MAX_NUM * server.dbnum);
        lane_ttl_samples = zcalloc(sizeof(long long) * IO_THREADS_MAX_NUM * server.dbnum);
    }
    int nthreads = stagedWorkerCount() + 1;
    memset(lane_expire_stats, 0, sizeof(laneExpireStats) * nthreads);
    memset(lane_ttl_sum, 0, sizeof(long long) * nthreads * server.dbnum);
    memset(lane_ttl_samples, 0, sizeof(long long) * nthreads * server.dbnum);
}

typedef struct {
    serverDb *db;
    mstime_t now;
    int tid;
    unsigned long sampled;
    unsigned long expired;
    unsigned long freed;
    mstime_t ttl_sum;
    long long ttl_samples;
} laneExpireScanData;

static void laneExpireScanCallback(void *privdata, void *entry, int didx) {
    laneExpireScanData *d = privdata;
    robj *val = entry;
    mstime_t ttl = objectGetExpire(val) - d->now;
    if (ttl < 0) {
        robj *unlinked = dbUnlinkExpiredInLane(d->db, val, didx);
        if (unlinked) {
            int cheap = unlinked->refcount > 1 ||
                        lazyfreeGetFreeEffort(NULL, unlinked, d->db->id) <= LAZYFREE_THRESHOLD;
            if (lane_expire_propagate_only) {
                /* Only propagation observes the delete: record the key's DEL/UNLINK for main to feed to
                 * the stream after the phase, then free the value the way free-inline mode does: cheap
                 * ones (or a reply-pinned one, dropping its reference) here, expensive ones through main. */
                sds key = objectGetKey(unlinked);
                maintLogPropagate(d->tid, sdsdup(key), d->db->id, server.lazyfree_lazy_expire);
                if (cheap) {
                    freeValueNeverOnMain(NULL, unlinked, d->db->id);
                    d->freed++;
                } else {
                    maintLogExpiredFreeOnly(d->tid, unlinked, d->db->id, didx);
                }
            } else if (lane_expire_free_inline && cheap) {
                /* No observer and no propagation: the lane frees a cheap value itself, or drops its
                 * reference when an in-flight reply still pins it; main does no per-key work for this key.
                 * A value that is expensive to free goes to main's replay, which frees it off the phase. */
                freeValueNeverOnMain(NULL, unlinked, d->db->id);
                d->freed++;
            } else {
                maintLogExpired(d->tid, unlinked, d->db->id, didx);
            }
            d->expired++;
        }
    } else if (ttl > 0) {
        d->ttl_sum += ttl;
        d->ttl_samples++;
    }
    d->sampled++;
}

/* Lane stop test: the phase has used its budget once the elapsed phase time plus the estimated replay of
 * every key logged so far (serial on main) reaches the whole-phase budget. table_start is this table
 * call's start, used only as a per-thread safety ceiling so one lane cannot monopolize the phase when the
 * shared bound is loose (e.g. a stale replay estimate). */
static int maintExpireBudgetSpent(uint64_t per_thread_ceiling_us, monotime table_start) {
    if (lane_expire_budget_us == 0) return elapsedUs(table_start) >= per_thread_ceiling_us;
    unsigned long logged = atomic_load_explicit(&lane_expire_logged, memory_order_relaxed);
    unsigned long flogged = atomic_load_explicit(&lane_expire_fields_logged, memory_order_relaxed);
    double projected = (double)elapsedUs(lane_expire_phase_start) + (double)logged * lane_expire_replay_us +
                       (double)flogged * lane_expire_field_us;
    if (projected >= (double)lane_expire_budget_us) return 1;
    /* Safety ceiling: no single lane runs past the whole-phase budget on one table. */
    return elapsedUs(table_start) >= lane_expire_budget_us;
}

uint64_t activeExpireTableInLane(int tid, serverDb *db, int didx, mstime_t now, uint64_t budget_us, int *hit_limit) {
    kvstore *kvs = db->expires;
    if (kvstoreHashtableSize(kvs, didx) == 0) return 0;
    unsigned long keys_per_loop =
        ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP + ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP / 4 * activeExpireEffort();
    unsigned long acceptable = activeExpireAcceptableStale();
    unsigned long long *cursor = &lane_expire_cursor[db->id * lane_expire_tables + didx];
    unsigned char *stale = &lane_expire_stale[db->id * lane_expire_tables + didx];
    int probe = !*stale;
    laneExpireScanData d = {.db = db, .now = now, .tid = tid};
    monotime start = getMonotonicUs();
    if (lane_expire_free_inline || lane_expire_propagate_only) beginMaintLaneFree();
    int repeat = 0;
    unsigned long logged_batch = 0; /* keys logged for replay since the last publish */
    /* As one db iteration of activeExpireCycleJob, confined to this table. */
    do {
        unsigned long num = kvstoreHashtableSize(kvs, didx);
        if (num == 0) break;
        if (num > keys_per_loop) num = keys_per_loop;
        if (probe) {
            num = 1;
            probe = 0;
        }
        unsigned long sampled = d.sampled, expired = d.expired;
        long max_buckets = num * 10, checked = 0;
        int done = 0;
        while (d.sampled - sampled < num && checked < max_buckets) {
            *cursor = kvstoreScan(kvs, *cursor, didx, didx, laneExpireScanCallback, expireShouldSkipTableForSamplingCb, &d);
            checked++;
            if (*cursor == 0) {
                done = 1;
                break;
            }
        }
        sampled = d.sampled - sampled;
        expired = d.expired - expired;
        /* Publish this batch's logged keys so other lanes see them in the shared replay bound. In
         * free-inline mode nothing is logged, so the bound reduces to elapsed time against the budget. */
        if (!lane_expire_free_inline) {
            unsigned long now_logged = d.expired - logged_batch;
            if (now_logged) {
                atomic_fetch_add_explicit(&lane_expire_logged, now_logged, memory_order_relaxed);
                logged_batch = d.expired;
            }
        }
        repeat = !done && (sampled == 0 || expired * 100 / sampled > acceptable);
        if (repeat && maintExpireBudgetSpent(budget_us, start)) {
            *hit_limit = 1;
            break;
        }
    } while (repeat);
    *stale = repeat;
    if (lane_expire_free_inline || lane_expire_propagate_only) endMaintLaneFree();

    laneExpireStats *st = &lane_expire_stats[tid];
    st->sampled += d.sampled;
    st->expired += d.expired;
    st->freed += d.freed;
    if (*hit_limit) st->hit_limit = 1;
    if (d.ttl_samples) {
        lane_ttl_sum[tid * server.dbnum + db->id] += d.ttl_sum;
        lane_ttl_samples[tid * server.dbnum + db->id] += d.ttl_samples;
    }
    return elapsedUs(start);
}

/* Field expiry in a lane: one table of keys_with_volatile_items. Each hash's expired fields are deleted
 * in batches with hashTypeDeleteExpiredFields (counted per lane, added to stat_expiredfields on main),
 * then handled by the phase's mode: freed in the lane with no main work, recorded for main to feed
 * (propagate-only), or logged for main's full replay. An emptied hash is unlinked in the lane; its value
 * is freed in the lane (cheap) or handed to main. A forkless save keeps the whole lanes path off. */

typedef struct {
    serverDb *db;
    mstime_t now;
    int tid;
    unsigned long sampled;
    unsigned long hashes;
    int budget_spent;
} laneFieldScanData;

static void laneFieldExpireOneHash(laneFieldScanData *d, robj *o, int didx) {
    serverDb *db = d->db;
    int any = 0;
    for (;;) {
        robj *entries[EXPIRE_BULK_LIMIT];
        size_t expired = hashTypeDeleteExpiredFields(o, d->now, EXPIRE_BULK_LIMIT, entries);
        if (expired == 0) break;
        any = 1;
        /* Count per lane; main bulk-adds to stat_expiredfields after the phase (the global write
         * is removed from hashTypeDeleteExpiredFields so concurrent lanes do not race on it). */
        lane_expire_stats[d->tid].fields += expired;
        int empty = hashTypeLength(o) == 0;
        if (!hashTypeHasVolatileFields(o))
            kvstoreHashtableDelete(db->keys_with_volatile_items, didx, objectGetKey(o));
        robj *emptied_val = NULL;
        if (empty) emptied_val = dbUnlinkExpiredHashInLane(db, o, didx);
        if (lane_expire_free_inline) {
            for (size_t i = 0; i < expired; i++) decrRefCount(entries[i]);
            if (empty && emptied_val) freeValueNeverOnMain(NULL, emptied_val, db->id);
            lane_expire_stats[d->tid].dirty += empty ? 1 : (long long)expired;
        } else {
            robj **fields = zmalloc(sizeof(robj *) * expired);
            for (size_t i = 0; i < expired; i++) fields[i] = entries[i];
            /* The key name lives in the hash object, which may be freed below once it empties. */
            sds key = sdsdup(objectGetKey(o));
            robj *for_main = NULL;
            if (empty && emptied_val) {
                if (emptied_val->refcount > 1 ||
                    lazyfreeGetFreeEffort(NULL, emptied_val, db->id) <= LAZYFREE_THRESHOLD)
                    freeValueNeverOnMain(NULL, emptied_val, db->id);
                else
                    for_main = emptied_val;
            }
            maintLogFields(d->tid, key, fields, (int)expired, db->id, didx, empty, for_main);
            atomic_fetch_add_explicit(&lane_expire_fields_logged, expired, memory_order_relaxed);
        }
        if (empty) break;
        if (expired < EXPIRE_BULK_LIMIT) break;
        /* A very large hash can exceed one batch; stop it on the shared bound so one hash does not blow
         * the phase budget (the surviving fields are reclaimed next tick from the per-table cursor). */
        if (lane_expire_budget_us) {
            unsigned long logged = atomic_load_explicit(&lane_expire_logged, memory_order_relaxed);
            unsigned long flogged = atomic_load_explicit(&lane_expire_fields_logged, memory_order_relaxed);
            double projected = (double)elapsedUs(lane_expire_phase_start) +
                               (double)logged * lane_expire_replay_us + (double)flogged * lane_expire_field_us;
            if (projected >= (double)lane_expire_budget_us) break;
        }
    }
    if (any) d->hashes++;
}

static void laneFieldScanCallback(void *privdata, void *entry, int didx) {
    laneFieldScanData *d = privdata;
    robj *o = entry;
    d->sampled++;
    if (!hashTypeHasVolatileFields(o)) return;
    /* Stop touching more hashes once the shared bound is spent; the scan callback cannot break the walk,
     * but skipping work makes the remaining callbacks cheap and the outer loop ends on its next check. */
    if (lane_expire_budget_us && d->budget_spent) return;
    /* A forkless save keeps the whole lanes path off (activeExpireInLanes gates on bgIteration), so no
     * per-hash in-use check is needed or safe here: bgIteration_isEntryInuse requires main exclusivity. */
    laneFieldExpireOneHash(d, o, didx);
    if (lane_expire_budget_us) {
        unsigned long logged = atomic_load_explicit(&lane_expire_logged, memory_order_relaxed);
        unsigned long flogged = atomic_load_explicit(&lane_expire_fields_logged, memory_order_relaxed);
        double projected = (double)elapsedUs(lane_expire_phase_start) +
                           (double)logged * lane_expire_replay_us + (double)flogged * lane_expire_field_us;
        if (projected >= (double)lane_expire_budget_us) d->budget_spent = 1;
    }
}

uint64_t activeExpireFieldsTableInLane(int tid, serverDb *db, int didx, mstime_t now, uint64_t budget_us, int *hit_limit) {
    kvstore *kvs = db->keys_with_volatile_items;
    if (kvstoreHashtableSize(kvs, didx) == 0) return 0;
    unsigned long keys_per_loop =
        ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP + ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP / 4 * activeExpireEffort();
    unsigned long acceptable = activeExpireAcceptableStale();
    unsigned long long *cursor = &lane_field_cursor[db->id * lane_expire_tables + didx];
    unsigned char *stale = &lane_field_stale[db->id * lane_expire_tables + didx];
    int probe = !*stale;
    laneFieldScanData d = {.db = db, .now = now, .tid = tid};
    monotime start = getMonotonicUs();
    /* Every mode can free an emptied hash in the lane, and the offload free slab is main's alone. */
    beginMaintLaneFree();
    int repeat = 0;
    do {
        unsigned long num = kvstoreHashtableSize(kvs, didx);
        if (num == 0) break;
        if (num > keys_per_loop) num = keys_per_loop;
        if (probe) {
            num = 1;
            probe = 0;
        }
        unsigned long sampled = d.sampled, hashes = d.hashes;
        long max_buckets = num * 10, checked = 0;
        int done = 0;
        while (d.sampled - sampled < num && checked < max_buckets) {
            *cursor = kvstoreScan(kvs, *cursor, didx, didx, laneFieldScanCallback,
                                  expireShouldSkipTableForSamplingCb, &d);
            checked++;
            if (*cursor == 0) {
                done = 1;
                break;
            }
            if (d.budget_spent) break;
        }
        if (d.budget_spent) {
            *hit_limit = 1;
            repeat = 1;
            break;
        }
        sampled = d.sampled - sampled;
        hashes = d.hashes - hashes;
        repeat = !done && (sampled == 0 || hashes * 100 / sampled > acceptable);
        if (repeat && maintExpireBudgetSpent(budget_us, start)) {
            *hit_limit = 1;
            break;
        }
    } while (repeat);
    *stale = repeat;
    endMaintLaneFree();
    lane_expire_stats[tid].fsampled += d.sampled;
    lane_expire_stats[tid].fexpired += d.hashes;
    return elapsedUs(start);
}

void activeExpireLaneEnd(uint64_t lanes_us, uint64_t phase_us, uint64_t expire_us) {
    UNUSED(lanes_us);
    int nthreads = stagedWorkerCount() + 1;
    unsigned long sampled = 0, expired = 0, freed = 0, fields = 0;
    long long lane_dirty = 0;
    int hit = 0;
    for (int t = 0; t < nthreads; t++) {
        sampled += lane_expire_stats[t].sampled;
        expired += lane_expire_stats[t].expired;
        freed += lane_expire_stats[t].freed;
        fields += lane_expire_stats[t].fields;
        lane_dirty += lane_expire_stats[t].dirty;
        hit |= lane_expire_stats[t].hit_limit;
    }
    /* The lanes deleted hash fields without touching the global counter (that write races across lanes),
     * so main adds the total here. Field dirty increments the free-inline lane made are also added here;
     * the feed/replay paths account dirty on main themselves. */
    if (fields) ectx->stat_expiredfields += fields;
    if (lane_dirty) ectx->dirty += lane_dirty;
    /* Keys the lanes freed themselves (free-inline mode) get no replay, so main bulk-adds their expired
     * and dirty counts here. In propagate-only mode the feed owns the count for every key (freed or not),
     * so the lane does not add it again. */
    if (freed && !lane_expire_propagate_only) {
        ectx->stat_expiredkeys += freed;
        ectx->dirty += freed;
    }
    lane_expire_hit_limit = hit;
    if (hit) server.stat_expired_time_cap_reached_count++;
    /* Estimates of logically expired keys and hashes still present: 5% per phase, as the serial jobs
     * update them per cycle, with 0 when nothing was sampled. */
    unsigned long fsampled = 0, fexpired = 0;
    for (int t = 0; t < nthreads; t++) {
        fsampled += lane_expire_stats[t].fsampled;
        fexpired += lane_expire_stats[t].fexpired;
    }
    double perc = sampled ? (double)expired / sampled : 0;
    server.stat_expired_keys_stale_perc = (perc * 0.05) + (server.stat_expired_keys_stale_perc * 0.95);
    double fperc = fsampled ? (double)fexpired / fsampled : 0;
    server.stat_expired_keys_with_vola_stale_perc =
        (fperc * 0.05) + (server.stat_expired_keys_with_vola_stale_perc * 0.95);
    /* Expiry is behind when this phase stopped on its budget or found more than the acceptable share of
     * its sampled keys or hashes expired; fast cycles open phases only then. */
    unsigned long acceptable = activeExpireAcceptableStale();
    lane_expire_behind = hit || (sampled && expired * 100 / sampled > acceptable) ||
                         (fsampled && fexpired * 100 / fsampled > acceptable);
    for (int dbid = 0; dbid < server.dbnum; dbid++) {
        serverDb *db = server.db[dbid];
        if (!db) continue;
        long long sum = 0, samples = 0;
        for (int t = 0; t < nthreads; t++) {
            sum += lane_ttl_sum[t * server.dbnum + dbid];
            samples += lane_ttl_samples[t * server.dbnum + dbid];
        }
        if (!samples) continue;
        mstime_t avg = sum / samples;
        long long *cur = &db->expiry[KEYS].avg_ttl;
        *cur = *cur == 0 ? avg : avg + (*cur - avg) * avg_ttl_factor[0];
    }
    server.stat_expire_cycle_time_used += expire_us;
    /* One expire-cycle sample covers the whole MAINT phase (keys and fields). */
    latencyAddSampleIfNeeded("expire-cycle", (ustime_t)phase_us);
}

/* activeExpireCycle
 *
 * This function performs active expiration of both normal keys (with TTL)
 * and hash fields (with field-level TTL via volatile sets). Its purpose is to
 * reclaim memory from logically expired entries.
 *
 * The expiry is performed incrementally over multiple databases, respecting
 * a CPU time budget derived from the configured active-expire-effort.
 *
 * There are two separate expiry mechanisms for keys and for hash fields
 * because their iteration models are fundamentally different:
 * - key expiry operates on db->key entries, scanning random keys
 *   with attached TTL entries.
 * - field expiry operates on db->key->volatile_set entries, scanning
 *   fields within a hash that each have their own TTL.
 * This hierarchy and lookup pattern are entirely different, requiring
 * separate cursors, iteration logic, and data structure handling.
 *
 * The function uses an alternating scheme across event loop cycles: on one
 * cycle it will prioritize key expiry first, then hash field expiry if time
 * permits; on the next cycle, it will prioritize hash field expiry first,
 * then key expiry if time permits. This ensures fairness and prevents
 * starvation of either mechanism. Since the memory reclaim pace and iteration
 * model of keys versus hash fields are different and unpredictable,
 * alternating naturally balances the overall expiry effort when both are
 * fully consuming their available time budget.
 *
 * Returns the time spend on active expiration in microseconds. */
ustime_t activeExpireCycle(int type) {
    /* If 'expire' action is paused, for whatever reason, then don't expire any key.
     * Typically, at the end of the pause we will properly expire the key OR we
     * will have failed over and the new primary will send us the expire. */
    if (isPausedActionsWithUpdate(PAUSE_ACTION_EXPIRE)) return 0;

    /* Adjust the running parameters according to the configured expire
     * effort. The default effort is 1, and the maximum configurable effort
     * is 10. Also make sure not to run fast cycles back to back. */
    ustime_t timelimit_us;
    if (type == ACTIVE_EXPIRE_CYCLE_FAST) {
        ustime_t config_cycle_fast_duration = ACTIVE_EXPIRE_CYCLE_FAST_DURATION + ACTIVE_EXPIRE_CYCLE_FAST_DURATION / 4 * activeExpireEffort();

        /* Never repeat a fast cycle for the same period
         * as the fast cycle total duration itself. */
        static monotime last_fast_cycle_start_time; /* When last fast cycle ran. */
        monotime start = getMonotonicUs();
        if (start < last_fast_cycle_start_time + config_cycle_fast_duration * 2) return 0;

        last_fast_cycle_start_time = start;
        timelimit_us = config_cycle_fast_duration;
    } else {
        /* We can use at max 'config_cycle_slow_time_perc' percentage of CPU
         * time per iteration. Since this function gets called with a frequency of
         * server.hz times per second, the following is the max amount of
         * microseconds we can spend in this function. */
        int config_cycle_slow_time_perc = ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC + 2 * activeExpireEffort();
        timelimit_us = config_cycle_slow_time_perc * 1000000 / server.hz / 100;
    }

    /* Try to smoke-out bugs (ectx->also_propagate should be empty here) */
    serverAssert(ectx->also_propagate.numops == 0);

    if (activeExpireInLanes()) {
        /* Keys and hash fields both expire in the MAINT phase after crons(), every staged thread taking
         * whole tables. No client is served between crons() and the phase, so the stall is the phase. One
         * expire-cycle sample covers the phase (recorded in activeExpireLaneEnd). A fast cycle opens a
         * phase only while expiry is behind (see activeExpireLaneEnd), so a keyspace with nothing due
         * gets the slow cycle's phases only. */
        if (type == ACTIVE_EXPIRE_CYCLE_FAST && !lane_expire_behind) return 0;
        if (lane_expire_posted_type != ACTIVE_EXPIRE_CYCLE_SLOW) lane_expire_posted_type = type;
        maintRequest(MAINT_JOB_EXPIRE, timelimit_us);
        return 0;
    }

    return activeExpireCycleOnMain(type, timelimit_us);
}

/* Main, from maintRun: lanes went off after an expire cycle was posted for them, so the cycle runs here
 * as it would have when posted, unless expiry is now paused or no longer this node's to do. */
void activeExpireRunPostedOnMain(uint64_t timelimit_us) {
    int type = lane_expire_posted_type == ACTIVE_EXPIRE_CYCLE_FAST ? ACTIVE_EXPIRE_CYCLE_FAST : ACTIVE_EXPIRE_CYCLE_SLOW;
    lane_expire_posted_type = -1;
    if (!server.active_expire_enabled || !iAmPrimary() || server.import_mode) return;
    if (isPausedActionsWithUpdate(PAUSE_ACTION_EXPIRE)) return;
    activeExpireCycleOnMain(type, (ustime_t)timelimit_us);
}

static ustime_t activeExpireCycleOnMain(int type, ustime_t timelimit_us) {
    static bool expireCycleStartWithFields = 0;
    ustime_t elapsed = 0;

    if (expireCycleStartWithFields) {
        elapsed += activeExpireCycleJob(FIELDS, type, timelimit_us - elapsed);
        elapsed += activeExpireCycleJob(KEYS, type, timelimit_us - elapsed);
    } else {
        elapsed += activeExpireCycleJob(KEYS, type, timelimit_us - elapsed);
        elapsed += activeExpireCycleJob(FIELDS, type, timelimit_us - elapsed);
    }
    server.stat_expire_cycle_time_used += elapsed;
    latencyAddSampleIfNeeded("expire-cycle", elapsed);
    latencyTraceIfNeeded(db, expire_cycle, elapsed);
    expireCycleStartWithFields = !expireCycleStartWithFields;
    return elapsed;
}

/*-----------------------------------------------------------------------------
 * Expires of keys created in writable replicas
 *
 * Normally replicas do not process expires: they wait the primaries to synthesize
 * DEL operations in order to retain consistency. However writable replicas are
 * an exception: if a key is created in the replica and an expire is assigned
 * to it, we need a way to expire such a key, since the primary does not know
 * anything about such a key.
 *
 * In order to do so, we track keys created in the replica side with an expire
 * set, and call the expirereplicaKeys() function from time to time in order to
 * reclaim the keys if they already expired.
 *
 * Note that the use case we are trying to cover here, is a popular one where
 * replicas are put in writable mode in order to compute slow operations in
 * the replica side that are mostly useful to actually read data in a more
 * processed way. Think at sets intersections in a tmp key, with an expire so
 * that it is also used as a cache to avoid intersecting every time.
 *
 * This implementation is currently not perfect but a lot better than leaking
 * the keys as implemented in 3.2.
 *----------------------------------------------------------------------------*/

/* The dictionary where we remember key names and database ID of keys we may
 * want to expire from the replica. Since this function is not often used we
 * don't even care to initialize the database at startup. We'll do it once
 * the feature is used the first time, that is, when rememberreplicaKeyWithExpire()
 * is called.
 *
 * The dictionary has an SDS string representing the key as the hash table
 * key, while the value is a 64 bit unsigned integer with the bits corresponding
 * to the DB where the keys may exist set to 1. Currently the keys created
 * with a DB id > 63 are not expired, but a trivial fix is to set the bitmap
 * to the max 64 bit unsigned value when we know there is a key with a DB
 * ID greater than 63, and check all the configured DBs in such a case. */
dict *replicaKeysWithExpire = NULL;

/* Check the set of keys created by the primary with an expire set in order to
 * check if they should be evicted. */
void expireReplicaKeys(void) {
    if (replicaKeysWithExpire == NULL || dictSize(replicaKeysWithExpire) == 0) return;

    int cycles = 0, noexpire = 0;
    mstime_t start = mstime();
    while (1) {
        dictEntry *de = dictGetRandomKey(replicaKeysWithExpire);
        sds keyname = dictGetKey(de);
        uint64_t dbids = dictGetUnsignedIntegerVal(de);
        uint64_t new_dbids = 0;

        /* Check the key against every database corresponding to the
         * bits set in the value bitmap. */
        int dbid = 0;
        while (dbids && dbid < server.dbnum) {
            if ((dbids & 1) != 0) {
                serverDb *db = server.db[dbid];
                int didx = getKVStoreIndexForKey(keyname);
                robj *expire = db == NULL ? NULL : dbFindExpiresWithDictIndex(db, keyname, didx);
                int expired = 0;

                if (expire && activeExpireCycleTryExpire(db, expire, start, didx)) {
                    expired = 1;
                    /* Propagate the DEL (writable replicas do not propagate anything to other replicas,
                     * but they might propagate to AOF) and trigger module hooks. */
                    postExecutionUnitOperations();
                }

                /* If the key was not expired in this DB, we need to set the
                 * corresponding bit in the new bitmap we set as value.
                 * At the end of the loop if the bitmap is zero, it means we
                 * no longer need to keep track of this key. */
                if (expire && !expired) {
                    noexpire++;
                    new_dbids |= (uint64_t)1 << dbid;
                }
            }
            dbid++;
            dbids >>= 1;
        }

        /* Set the new bitmap as value of the key, in the dictionary
         * of keys with an expire set directly in the writable replica. Otherwise
         * if the bitmap is zero, we no longer need to keep track of it. */
        if (new_dbids)
            dictSetUnsignedIntegerVal(de, new_dbids);
        else
            dictDelete(replicaKeysWithExpire, keyname);

        /* Stop conditions: found 3 keys we can't expire in a row or
         * time limit was reached. */
        cycles++;
        if (noexpire > 3) break;
        if ((cycles % 64) == 0 && mstime() - start > 1) break;
        if (dictSize(replicaKeysWithExpire) == 0) break;
    }
}

/* Track keys that received an EXPIRE or similar command in the context
 * of a writable replica. */

void rememberReplicaKeyWithExpire(serverDb *db, robj *key) {
    if (replicaKeysWithExpire == NULL) {
        static dictType dt = {
            .entryGetKey = dictEntryGetKey,
            .hashFunction = dictSdsHash,
            .keyCompare = dictSdsKeyCompare,
            .entryDestructor = dictEntryDestructorSdsKey,
        };
        replicaKeysWithExpire = dictCreate(&dt);
    }
    if (db->id > 63) return;

    dictEntry *de = dictAddOrFind(replicaKeysWithExpire, objectGetVal(key));
    /* If the entry was just created, set it to a copy of the SDS string
     * representing the key: we don't want to need to take those keys
     * in sync with the main DB. The keys will be removed by expireReplicaKeys()
     * as it scans to find keys to remove. */
    if (dictGetKey(de) == objectGetVal(key)) {
        dictSetKey(replicaKeysWithExpire, de, sdsdup(objectGetVal(key)));
        dictSetUnsignedIntegerVal(de, 0);
    }

    uint64_t dbids = dictGetUnsignedIntegerVal(de);
    dbids |= (uint64_t)1 << db->id;
    dictSetUnsignedIntegerVal(de, dbids);
}

/* Return the number of keys we are tracking. */
size_t getReplicaKeyWithExpireCount(void) {
    if (replicaKeysWithExpire == NULL) return 0;
    return dictSize(replicaKeysWithExpire);
}

/* Remove the keys in the hash table. We need to do that when data is
 * flushed from the server. We may receive new keys from the primary with
 * the same name/db and it is no longer a good idea to expire them.
 *
 * Note: technically we should handle the case of a single DB being flushed
 * but it is not worth it since anyway race conditions using the same set
 * of key names in a writable replica and in its primary will lead to
 * inconsistencies. This is just a best-effort thing we do. */
void flushReplicaKeysWithExpireList(int async) {
    if (replicaKeysWithExpire) {
        if (async) {
            freeReplicaKeysWithExpireAsync(replicaKeysWithExpire);
        } else {
            dictRelease(replicaKeysWithExpire);
        }
        replicaKeysWithExpire = NULL;
    }
}

int checkAlreadyExpired(mstime_t when) {
    /* EXPIRE with negative TTL, or EXPIREAT with a timestamp into the past
     * should never be executed as a DEL when load the AOF or in the context
     * of a replica instance.
     *
     * Instead we add the already expired key to the database with expire time
     * (possibly in the past) and wait for an explicit DEL from the primary.
     *
     * If the server is a primary and in the import mode, we also add the already
     * expired key and wait for an explicit DEL from the import source.
     *
     * If the server is receiving the key from a slot migration, we will accept
     * expired keys and wait for the source to propagate deletion. */
    if (ectx->current_client && ectx->current_client->slot_migration_job) return 0;
    return (when <= commandTimeSnapshot() && !server.loading && !server.primary_host && !server.import_mode);
}

/* Parse additional flags of expire commands up to the specify max_index.
 * In case max_index will scan all arguments.
 *
 * Supported flags:
 * - NX: set expiry only when the key has no expiry
 * - XX: set expiry only when the key has an existing expiry
 * - GT: set expiry only when the new expiry is greater than current one
 * - LT: set expiry only when the new expiry is less than current one */
int parseExtendedExpireArgumentsOrReply(client *c, int *flags, int max_args) {
    int nx = 0, xx = 0, gt = 0, lt = 0;

    int j = 3;
    while (j < max_args) {
        char *opt = objectGetVal(c->argv[j]);
        if (!strcasecmp(opt, "nx")) {
            *flags |= EXPIRE_NX;
            nx = 1;
        } else if (!strcasecmp(opt, "xx")) {
            *flags |= EXPIRE_XX;
            xx = 1;
        } else if (!strcasecmp(opt, "gt")) {
            *flags |= EXPIRE_GT;
            gt = 1;
        } else if (!strcasecmp(opt, "lt")) {
            *flags |= EXPIRE_LT;
            lt = 1;
        } else {
            addReplyErrorFormat(c, "Unsupported option %s", opt);
            return C_ERR;
        }
        j++;
    }

    if ((nx && xx) || (nx && gt) || (nx && lt)) {
        addReplyError(c, "NX and XX, GT or LT options at the same time are not compatible");
        return C_ERR;
    }

    if (gt && lt) {
        addReplyError(c, "GT and LT options at the same time are not compatible");
        return C_ERR;
    }

    return C_OK;
}

int convertExpireArgumentToUnixTime(client *c, robj *arg, mstime_t basetime, int unit, mstime_t *unixtime) {
    mstime_t when;
    if (getLongLongFromObjectOrReply(c, arg, &when, NULL) != C_OK) return C_ERR;

    if (when < 0) {
        addReplyErrorExpireTime(c);
        return C_ERR;
    }

    if (unit == UNIT_SECONDS) {
        if (when > LLONG_MAX / 1000 || when < LLONG_MIN / 1000) {
            addReplyErrorExpireTime(c);
            return C_ERR;
        }
        when *= 1000;
    }
    if (when > LLONG_MAX - basetime) {
        addReplyErrorExpireTime(c);
        return C_ERR;
    }
    when += basetime;
    debugServerAssert(unixtime);
    *unixtime = when;
    return C_OK;
}

/*-----------------------------------------------------------------------------
 * Expires Commands
 *----------------------------------------------------------------------------*/

/* This is the generic command implementation for EXPIRE, PEXPIRE, EXPIREAT
 * and PEXPIREAT. Because the command second argument may be relative or absolute
 * the "basetime" argument is used to signal what the base time is (either 0
 * for *AT variants of the command, or the current time for relative expires).
 *
 * unit is either UNIT_SECONDS or UNIT_MILLISECONDS, and is only used for
 * the argv[2] parameter. The basetime is always specified in milliseconds.
 *
 * Additional flags are supported and parsed via parseExtendedExpireArguments */
void expireGenericCommand(client *c, mstime_t basetime, int unit) {
    robj *key = c->argv[1], *param = c->argv[2];
    mstime_t when; /* unix time in milliseconds when the key will expire. */
    mstime_t current_expire = -1;
    int flag = 0;

    /* checking optional flags */
    if (parseExtendedExpireArgumentsOrReply(c, &flag, c->argc) != C_OK) {
        return;
    }

    if (getLongLongFromObjectOrReply(c, param, &when, NULL) != C_OK) return;

    /* EXPIRE allows negative numbers, but we can at least detect an
     * overflow by either unit conversion or basetime addition. */
    if (unit == UNIT_SECONDS) {
        if (when > LLONG_MAX / 1000 || when < LLONG_MIN / 1000) {
            addReplyErrorExpireTime(c);
            return;
        }
        when *= 1000;
    }

    if (when > LLONG_MAX - basetime) {
        addReplyErrorExpireTime(c);
        return;
    }
    when += basetime;
    /* A negative expiration time should cause a key to expire and be deleted immediately.
     * However, in some cases (such as import-mode), we might need to pause expiration,
     * and we don't want keys with negative expiration times (could cause a crash during active expiration).
     * Therefore, we simply change the expiration time to 0 to mark the key as expired. */
    if (when < 0) {
        when = 0;
    }

    robj *obj = lookupKeyWrite(c->db, key);

    /* No key, return zero. */
    if (obj == NULL) {
        addReply(c, shared.czero);
        return;
    }

    if (flag) {
        current_expire = objectGetExpire(obj);

        /* NX option is set, check current expiry */
        if (flag & EXPIRE_NX) {
            if (current_expire != -1) {
                addReply(c, shared.czero);
                return;
            }
        }

        /* XX option is set, check current expiry */
        if (flag & EXPIRE_XX) {
            if (current_expire == -1) {
                /* reply 0 when the key has no expiry */
                addReply(c, shared.czero);
                return;
            }
        }

        /* GT option is set, check current expiry */
        if (flag & EXPIRE_GT) {
            /* When current_expire is -1, we consider it as infinite TTL,
             * so expire command with gt always fail the GT. */
            if (when <= current_expire || current_expire == -1) {
                /* reply 0 when the new expiry is not greater than current */
                addReply(c, shared.czero);
                return;
            }
        }

        /* LT option is set, check current expiry */
        if (flag & EXPIRE_LT) {
            /* When current_expire -1, we consider it as infinite TTL,
             * but 'when' can still be negative at this point, so if there is
             * an expiry on the key and it's not less than current, we fail the LT. */
            if (current_expire != -1 && when >= current_expire) {
                /* reply 0 when the new expiry is not less than current */
                addReply(c, shared.czero);
                return;
            }
        }
    }

    if (checkAlreadyExpired(when)) {
        deleteExpiredKeyFromOverwriteAndPropagate(c, key);
        addReply(c, shared.cone);
        return;
    } else {
        obj = setExpire(c, c->db, key, when);
        signalModifiedKey(c, c->db, key);
        notifyKeyspaceEvent(NOTIFY_GENERIC, "expire", key, c->db->id);
        ectx->dirty++;
        addReply(c, shared.cone);
        /* Propagate as PEXPIREAT millisecond-timestamp
         * Only rewrite the command arg if not already PEXPIREAT */
        if (c->cmd->proc != pexpireatCommand) {
            rewriteClientCommandArgument(c, 0, shared.pexpireat);
        }

        /* Avoid creating a string object when it's the same as argv[2] parameter  */
        if (basetime != 0 || unit == UNIT_SECONDS) {
            robj *when_obj = createStringObjectFromLongLong(when);
            rewriteClientCommandArgument(c, 2, when_obj);
            decrRefCount(when_obj);
        }
        return;
    }
}

/* EXPIRE key seconds [ NX | XX | GT | LT] */
void expireCommand(client *c) {
    expireGenericCommand(c, commandTimeSnapshot(), UNIT_SECONDS);
}

/* EXPIREAT key unix-time-seconds [ NX | XX | GT | LT] */
void expireatCommand(client *c) {
    expireGenericCommand(c, 0, UNIT_SECONDS);
}

/* PEXPIRE key milliseconds [ NX | XX | GT | LT] */
void pexpireCommand(client *c) {
    expireGenericCommand(c, commandTimeSnapshot(), UNIT_MILLISECONDS);
}

/* PEXPIREAT key unix-time-milliseconds [ NX | XX | GT | LT] */
void pexpireatCommand(client *c) {
    expireGenericCommand(c, 0, UNIT_MILLISECONDS);
}

/* Implements TTL, PTTL, EXPIRETIME and PEXPIRETIME */
void ttlGenericCommand(client *c, int output_ms, int output_abs) {
    robj *o;
    mstime_t expire, ttl = -1;

    /* If the key does not exist at all, return -2 */
    if ((o = lookupKeyReadWithFlags(c->db, c->argv[1], LOOKUP_NOTOUCH)) == NULL) {
        addReplyLongLong(c, -2);
        return;
    }

    /* The key exists. Return -1 if it has no expire, or the actual
     * TTL value otherwise. */
    expire = objectGetExpire(o);
    if (expire != -1) {
        ttl = output_abs ? expire : expire - commandTimeSnapshot();
        if (ttl < 0) ttl = 0;
    }
    if (ttl == -1) {
        addReplyLongLong(c, -1);
    } else {
        addReplyLongLong(c, output_ms ? ttl : ((ttl + 500) / 1000));
    }
}

/* TTL key */
void ttlCommand(client *c) {
    ttlGenericCommand(c, 0, 0);
}

/* PTTL key */
void pttlCommand(client *c) {
    ttlGenericCommand(c, 1, 0);
}

/* EXPIRETIME key */
void expiretimeCommand(client *c) {
    ttlGenericCommand(c, 0, 1);
}

/* PEXPIRETIME key */
void pexpiretimeCommand(client *c) {
    ttlGenericCommand(c, 1, 1);
}

/* PERSIST key */
void persistCommand(client *c) {
    if (lookupKeyWrite(c->db, c->argv[1])) {
        if (removeExpire(c->db, c->argv[1])) {
            signalModifiedKey(c, c->db, c->argv[1]);
            notifyKeyspaceEvent(NOTIFY_GENERIC, "persist", c->argv[1], c->db->id);
            addReply(c, shared.cone);
            ectx->dirty++;
        } else {
            addReply(c, shared.czero);
        }
    } else {
        addReply(c, shared.czero);
    }
}

/* TOUCH key1 [key2 key3 ... keyN] */
void touchCommand(client *c) {
    int touched = 0;
    for (int j = 1; j < c->argc; j++)
        if (lookupKeyRead(c->db, c->argv[j]) != NULL) touched++;
    addReplyLongLong(c, touched);
}

/* Returns true if the provided timestamp represents an expired time, false otherwise.
 * A negative value means no expiration. */
bool timestampIsExpired(mstime_t when) {
    if (when < 0) return false; /* no expire */
    mstime_t now = commandTimeSnapshot();

    /* The time indicated by 'when' is considered expired if the current (virtual or real) time is greater
     * than it. */
    return now > when;
}

/* This function verifies if the current conditions allow expiration of keys and fields.
 * For some cases expiration is not allowed, but we would still like to ignore the key
 * so to treat it as "expired" without actively deleting it. */
expirationPolicy getExpirationPolicyWithFlags(int flags) {
    if (server.loading) return POLICY_IGNORE_EXPIRE;

    /* If we are running in the context of a replica, instead of
     * evicting the expired key from the database, we return ASAP:
     * the replica key expiration is controlled by the primary that will
     * send us synthesized DEL operations for expired keys. The
     * exception is when write operations are performed on writable
     * replicas.
     *
     * Still we try to reflect the correct state to the caller,
     * that is, POLICY_KEEP_EXPIRED so that the key will be ignored, but not deleted.
     *
     * When replicating commands from the primary, keys are never considered
     * expired, so we return POLICY_IGNORE_EXPIRE */
    if (server.primary_host != NULL) {
        if (ectx->current_client && (ectx->current_client->flag.primary)) return POLICY_IGNORE_EXPIRE;
        if (!(flags & EXPIRE_FORCE_DELETE_EXPIRED)) return POLICY_KEEP_EXPIRED;
    } else if (ectx->current_client && ectx->current_client->slot_migration_job) {
        /* Slot migration client should be treated like a primary */
        return POLICY_IGNORE_EXPIRE;
    } else if (server.import_mode) {
        /* If we are running in the import mode on a primary, instead of
         * evicting the expired key from the database, we return ASAP:
         * the key expiration is controlled by the import source that will
         * send us synthesized DEL operations for expired keys. The
         * exception is when write operations are performed on this server
         * because it's a primary.
         *
         * Notice: other clients, apart from the import source, should not access
         * the data imported by import source.
         *
         * Still we try to reflect the correct state to the caller,
         * that is, POLICY_KEEP_EXPIRED so that the key will be ignored, but not deleted.
         *
         * When receiving commands from the import source, keys are never considered
         * expired, so we return POLICY_IGNORE_EXPIRE */
        if (ectx->current_client && (ectx->current_client->flag.import_source)) return POLICY_IGNORE_EXPIRE;
        if (!(flags & EXPIRE_FORCE_DELETE_EXPIRED)) return POLICY_KEEP_EXPIRED;
    }

    /* In some cases we're explicitly instructed to return an indication of a
     * missing key without actually deleting it, even on primaries. */
    if (flags & EXPIRE_AVOID_DELETE_EXPIRED) return POLICY_KEEP_EXPIRED;

    /* If 'expire' action is paused, for whatever reason, then don't expire any key.
     * Typically, at the end of the pause we will properly expire the key OR we
     * will have failed over and the new primary will send us the expire. */
    if (isPausedActionsWithUpdate(PAUSE_ACTION_EXPIRE)) return POLICY_KEEP_EXPIRED;

    return POLICY_DELETE_EXPIRED;
}
