/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "intern.h"

#include <stdatomic.h>

/* Shareable string layout:
 *
 *   [ internHdr ][ sdshdrN ][ bytes ][ \0 ]
 *                           ^ sds
 *
 * The sds type is at least SDS_TYPE_8 so its flags byte has room for the
 * SDS_AUX_SHARED bit. The alloc field equals len, so the string reports no free
 * space and is never grown. */
typedef struct internHdr {
    uint32_t refcount;
    uint32_t size : 24; /* usable bytes of the whole allocation, as used_memory counts them */
    uint32_t where : 8; /* INTERN_IN_INDEX, INTERN_IN_PROBATION or INTERN_IN_LOAD (possibly gone since) or 0 */
} internHdr;

#define INTERN_SHORT_SYMBOL 5
#define INTERN_IN_INDEX 1
#define INTERN_IN_PROBATION 2
#define INTERN_IN_LOAD 4 /* in the load map, if it was not freed since */
#define INTERN_RETIRED 3 /* dead or revived, freed or released by internEpochTick() */

/* A string at this many references is not shared further. */
#define INTERN_REFS_MAX (UINT32_MAX - 1)

#define INTERN_MAX_LEN (512 * 1024)

#define INTERN_LEVEL_MAX 6
#define INTERN_LEVEL_START 0
#define INTERN_WINDOW 64

#define PROB_WAYS 4
#define PROB_MIN_SETS 256
#define PROB_MAX_SETS 16384

#define FILTER_MIN_BUCKETS 256
static uint64_t filter_min[FILTER_MIN_BUCKETS];

internState intern_state __attribute__((aligned(4096))) = {
    .gate = {1, 1},
    .filter = filter_min,
    .filter_mask = FILTER_MIN_BUCKETS - 1,
};
int intern_load_ready = 0;

/* While the server loads a dataset, every string is offered and a miss becomes
 * a singleton in the load map, which has no size bound, so a value repeated
 * anywhere in the load is shared however far apart its copies are. A miss whose
 * shareable copy needs a bigger allocation than a private one is only made a
 * singleton once load_seen says its hash was seen before. Both are freed when
 * the load ends; singletons left in the map stay as unindexed strings.
 *
 * The map is an open-addressed array of hash and string, so a lookup touches a
 * string only when the hashes match, and growing it needs no string at all. */
typedef struct loadSlot {
    uint64_t hash;
    sds s; /* NULL when free */
} loadSlot;

static int intern_loading;
static int load_index_check; /* the index was not empty when the load started */
static loadSlot *load_map;
static size_t load_cap, load_used, load_singletons;
static uint64_t *load_seen;
static char *load_scratch;
static size_t load_scratch_cap;
#define LOAD_SEEN_BITS (1u << 24)

/* Set on the main thread at init; a forked child inherits it for its only thread. */
__thread int intern_is_main;

/* The test shouldEmbedStringObject() in object.c makes for a string with no key
 * or expire. Kept here so that object.c gains no function. A unit test checks
 * that it matches what createStringObject() does. */
bool stringObjectWouldEmbed(size_t len) {
    if (len > sdsTypeMaxSize(SDS_TYPE_8)) return false;
    return sizeof(robj) - sizeof(void *) + sdsReqSize(len, SDS_TYPE_8) <= 128;
}

/* Names for the private fields of intern_state. */
#define intern_seed (intern_state.seed)
#define intern_index (intern_state.index)
#define prob (intern_state.prob)
#define prob_nsets (intern_state.prob_nsets)
#define prob_count (intern_state.prob_count)
#define prob_victim (intern_state.prob_victim)
#define intern_level (intern_state.level)
#define intern_sel_level (intern_state.sel_level)
#define intern_sel_mask (intern_state.sel_mask)
#define intern_salt (intern_state.salt)
#define intern_epoch (intern_state.epoch)
#define win_sel (intern_state.win_sel)
#define win_benefit (intern_state.win_benefit)
#define win_evict (intern_state.win_evict)
#define win_created (intern_state.win_created)
#define win_promoted (intern_state.win_promoted)
#define sel_floor_tick (intern_state.sel_floor_tick)
#define memo_key (intern_state.memo_key)
#define memo_hash (intern_state.memo_hash)
#define probe_buf (intern_state.probe_buf)
#define probe_len (intern_state.probe_len)
#define st (intern_state.stats)
#define K1 (intern_state.k1)
#define K2 (intern_state.k2)

typedef struct probSlot {
    uint64_t hash;
    sds s;
} probSlot;

static inline internHdr *internHdrOf(const_sds s) {
    return (internHdr *)((char *)s - sdsHdrSize(sdsType(s)) - sizeof(internHdr));
}

static inline size_t internSize(const_sds s) {
    return internHdrOf(s)->size;
}

/*-----------------------------------------------------------------------------
 * Mixing for the hot cache and sampling. The searchable tables use the
 * server's keyed hash over the entire string.
 *----------------------------------------------------------------------------*/

static inline uint64_t mix(uint64_t a, uint64_t b) {
#ifdef __SIZEOF_INT128__
    __uint128_t r = (__uint128_t)a * b;
    return (uint64_t)r ^ (uint64_t)(r >> 64);
#else
    return wangHash64(wangHash64(a) ^ b);
#endif
}

static inline uint64_t rd64(const unsigned char *p) {
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

/*-----------------------------------------------------------------------------
 * Index of strings that have, or had, more than one holder.
 *----------------------------------------------------------------------------*/

/* Admission already hashed the string it looks up, so the index reuses that
 * value instead of hashing again: memo_key and memo_hash are set right before an
 * index call and cleared after. A lookup of plain bytes passes &probe_key as the
 * key; the bytes are in probe_buf and probe_len. */
static const char probe_key = 0;

static uint64_t indexHash(const void *key) {
    if (key == memo_key) return memo_hash;
    const_sds s = key;
    return hashtableGenHashFunction(s, sdslen(s));
}

/* Returns non-zero when the keys are equal, as the hashtable expects. */
static int indexCompare(const void *a, const void *b) {
    const char *pa = a, *pb = b;
    size_t la, lb;
    if (pa == &probe_key) {
        pa = probe_buf;
        la = probe_len;
    } else {
        la = sdslen(pa);
    }
    if (pb == &probe_key) {
        pb = probe_buf;
        lb = probe_len;
    } else {
        lb = sdslen(pb);
    }
    return la == lb && memcmp(pa, pb, la) == 0;
}

static hashtableType internIndexType = {
    .hashFunction = indexHash,
    .keyCompare = indexCompare,
};

/*-----------------------------------------------------------------------------
 * Hot cache: a direct-mapped array of indexed strings keyed by a fingerprint of
 * the length and the first and last 8 bytes. A hit skips the full hash. A slot
 * only ever points at a string that is in the index; the slot is cleared when
 * that string leaves the index.
 *----------------------------------------------------------------------------*/

#define HOT_BITS 12
static_assert((1 << HOT_BITS) == INTERN_HOT_SLOTS, "hot cache size");
typedef struct hotSlotEntry {
    uint64_t tag; /* full mix of len + edge bytes; a mismatch skips the memcmp */
    sds s;
} hotSlotEntry;

/* Two ways per set, in one cache line, so two hot strings whose mix picks the
 * same set do not keep evicting each other. */
static hotSlotEntry hot[1 << HOT_BITS] __attribute__((aligned(64)));
static unsigned hot_victim;

/* intern_state.hot_used has one bit per slot, set while the slot holds a
 * string, so a lookup of an empty slot does not touch the slot's page. */
#define hot_used (intern_state.hot_used)

static inline int hotUsed(size_t i) {
    return (hot_used[i >> 6] >> (i & 63)) & 1;
}

static inline uint64_t hotMix(const char *p, size_t len) {
    return mix(rd64((const unsigned char *)p) ^ K1 ^ len, rd64((const unsigned char *)p + len - 8) ^ K2);
}

/* First of the two slots of the set for mix m. */
static inline size_t hotSet(uint64_t m) {
    return (size_t)(m >> (64 - HOT_BITS + 1)) << 1;
}

/* Slots are written only on the main thread. IO threads read them while they
 * parse, so writes are atomic and the string pointer is published last; a
 * reader that pairs a tag with another slot's string fails the compare. */
static inline void hotStore(const char *p, size_t len, sds s) {
    uint64_t m = hotMix(p, len);
    size_t i = hotSet(m);
    if (hotUsed(i) && hot[i].tag != m) {
        if (!hotUsed(i + 1) || hot[i + 1].tag == m)
            i++;
        else
            i += hot_victim++ & 1;
    }
    __atomic_store_n(&hot[i].tag, m, __ATOMIC_RELAXED);
    __atomic_store_n(&hot[i].s, s, __ATOMIC_RELEASE);
    if (!hotUsed(i)) __atomic_store_n(&intern_state.hot_count, intern_state.hot_count + 1, __ATOMIC_RELAXED);
    __atomic_store_n(&hot_used[i >> 6], hot_used[i >> 6] | (1ull << (i & 63)), __ATOMIC_RELAXED);
}

static inline void hotForget(sds s) {
    size_t set = hotSet(hotMix(s, sdslen(s)));
    for (size_t i = set; i < set + 2; i++) {
        if (hotUsed(i) && hot[i].s == s) {
            __atomic_store_n(&hot[i].s, (sds)NULL, __ATOMIC_RELAXED);
            __atomic_store_n(&hot_used[i >> 6], hot_used[i >> 6] & ~(1ull << (i & 63)), __ATOMIC_RELAXED);
            __atomic_store_n(&intern_state.hot_count, intern_state.hot_count - 1, __ATOMIC_RELAXED);
        }
    }
}

/* Returns the hot string equal to buf[0..len) or NULL. A fingerprint mismatch
 * returns without the memcmp, so a value the cache has not seen is cheap. */
static inline sds hotFind(const char *buf, size_t len) {
    uint64_t m = hotMix(buf, len);
    size_t set = hotSet(m);
    for (size_t i = set; i < set + 2; i++) {
        if (!hotUsed(i)) continue;
        hotSlotEntry *e = &hot[i];
        sds c = e->s;
        if (c && e->tag == m && sdslen(c) == len && memcmp(c, buf, len) == 0) return c;
    }
    return NULL;
}

/*-----------------------------------------------------------------------------
 * Filter of the strings in the index or in probation, by hash. A bucket holds up
 * to seven 8-bit fingerprints in its low bytes and, in its top byte, a count of
 * the strings that did not fit. A lookup whose fingerprint is not in its bucket,
 * when that count is zero, skips both tables and their pages. A full count
 * stays full.
 *
 * The filter is sized from the strings it holds, so a full bucket stays rare
 * and the filter stays small enough to be cached. It is rebuilt at a new size
 * from internEpochTick(), a few index buckets at a time. While it is rebuilt,
 * added strings go into both filters and removed ones only leave the old one,
 * so the new filter holds every string at least once.
 *----------------------------------------------------------------------------*/

#define FILTER_WAYS 7
#define FILTER_LOW 0x0001010101010101ull
#define FILTER_MAX_BUCKETS (1u << 22)
#define FILTER_SCAN_STEPS 64

static uint64_t *filter_next; /* the filter being built, or NULL */
static uint64_t filter_next_mask;
static size_t filter_cursor;

static inline uint64_t *filterBucketIn(uint64_t *f, uint64_t mask, uint64_t h) {
    return &f[(h >> 8) & mask];
}

static inline uint64_t *filterBucket(uint64_t h) {
    return filterBucketIn(intern_state.filter, intern_state.filter_mask, h);
}

static inline uint64_t filterFp(uint64_t h) {
    uint64_t f = (h >> 32) & 0xff;
    return f ? f : 1;
}

static void filterAddTo(uint64_t *f, uint64_t mask, uint64_t h) {
    uint64_t *b = filterBucketIn(f, mask, h);
    for (int i = 0; i < FILTER_WAYS; i++) {
        if (((*b >> (8 * i)) & 0xff) == 0) {
            *b |= filterFp(h) << (8 * i);
            return;
        }
    }
    if ((*b >> 56) != 0xff) *b += 1ull << 56;
}

static void filterAdd(uint64_t h) {
    filterAddTo(intern_state.filter, intern_state.filter_mask, h);
    if (filter_next) filterAddTo(filter_next, filter_next_mask, h);
}

static void filterRemove(uint64_t h) {
    uint64_t *b = filterBucket(h);
    uint64_t fp = filterFp(h);
    for (int i = 0; i < FILTER_WAYS; i++) {
        if (((*b >> (8 * i)) & 0xff) == fp) {
            *b &= ~(0xffull << (8 * i));
            return;
        }
    }
    uint64_t over = *b >> 56;
    serverAssert(over != 0);
    if (over != 0xff) *b -= 1ull << 56;
}

static inline int filterMayHave(uint64_t h) {
    uint64_t b = *filterBucket(h);
    if (b >> 56) return 1;
    uint64_t x = b ^ (filterFp(h) * FILTER_LOW);
    return ((x - FILTER_LOW) & ~x & (FILTER_LOW << 7)) != 0;
}

/* About two strings per bucket. */
static uint64_t filterBucketsFor(size_t n) {
    uint64_t nb = FILTER_MIN_BUCKETS;
    while (nb < FILTER_MAX_BUCKETS && nb * 2 < n) nb *= 2;
    return nb;
}

/*-----------------------------------------------------------------------------
 * Probation: a set-associative table of singletons waiting for a second holder.
 *----------------------------------------------------------------------------*/

static inline probSlot *probSet(uint64_t h) {
    return prob + ((h >> 20) & (prob_nsets - 1)) * PROB_WAYS;
}

static sds probTake(uint64_t h, const char *buf, size_t len) {
    probSlot *set = probSet(h);
    for (int w = 0; w < PROB_WAYS; w++) {
        sds c = set[w].s;
        if (c && set[w].hash == h && sdslen(c) == len && memcmp(c, buf, len) == 0) {
            set[w].s = NULL;
            prob_count--;
            filterRemove(h);
            internHdrOf(c)->where = 0;
            return c;
        }
    }
    return NULL;
}

static void probInsert(uint64_t h, sds s) {
    probSlot *set = probSet(h);
    int w;
    for (w = 0; w < PROB_WAYS; w++) {
        if (set[w].s == NULL) break;
    }
    if (w == PROB_WAYS) {
        /* The evicted string keeps where == INTERN_IN_PROBATION; its header is
         * cold, and release and defrag look the slot up before using it. */
        w = prob_victim++ & (PROB_WAYS - 1);
        prob_count--;
        filterRemove(set[w].hash);
        win_evict++;
    }
    set[w].hash = h;
    set[w].s = s;
    prob_count++;
    filterAdd(h);
    internHdrOf(s)->where = INTERN_IN_PROBATION;
}

/* Returns the probation slot holding `s`, or NULL if it was evicted. The slot is
 * found by the hash of `content`, which has the bytes of `s`. */
static probSlot *probFind(const_sds content, sds s) {
    probSlot *set = probSet(hashtableGenHashFunction(content, sdslen(content)));
    for (int w = 0; w < PROB_WAYS; w++) {
        if (set[w].s == s) return &set[w];
    }
    return NULL;
}

static void probRemove(sds s) {
    probSlot *slot = probFind(s, s);
    if (slot == NULL) return;
    slot->s = NULL;
    prob_count--;
    filterRemove(slot->hash);
}

static void probResize(size_t nsets) {
    probSlot *old = prob;
    size_t old_slots = prob_nsets * PROB_WAYS;
    prob = zcalloc(nsets * PROB_WAYS * sizeof(probSlot));
    prob_nsets = nsets;
    prob_count = 0;
    for (size_t i = 0; i < old_slots; i++) {
        if (old[i].s) {
            internHdrOf(old[i].s)->where = 0;
            filterRemove(old[i].hash);
            probInsert(old[i].hash, old[i].s);
        }
    }
    zfree(old);
}

/*-----------------------------------------------------------------------------
 * Sampling. At level L one call in 2^L is hashed, and a hashed value enters
 * probation when L bits of its salted hash are zero. Selecting by hash keeps
 * all sightings of a value in or out of the sample together during a window, so
 * duplicates are found at a low rate. The salt changes every window, so every
 * value is eventually selected. The level moves toward 0 while hashed writes
 * keep finding shared strings and back up when they do not.
 *----------------------------------------------------------------------------*/

/* Singleton selection has its own level. Creating a singleton costs a copy and
 * a probation slot, which only pays off when the value is seen again, so the
 * selection rate follows how many singletons are promoted, not the hit rate of
 * already shared strings. At selection level S a missed value becomes a
 * singleton when S bits of its salted hash are zero. */
#define INTERN_SEL_MAX 8

/* About one missed value per INTERN_SEL_FLOOR writes becomes a singleton
 * whatever its hash, so a value that starts repeating is found even while
 * selection has backed off. Its first repeat after that promotes it. A sampled
 * miss stands for intern_gate.period writes, so the countdown steps by that.
 * The floor only picks values whose shareable copy fits the allocation size
 * class of the private copy, so a singleton that never repeats costs no memory. */
#define INTERN_SEL_FLOOR 1024

static inline size_t allocClass(size_t size) {
#if defined(USE_JEMALLOC)
    return je_nallocx(size, 0);
#else
    return (size + 15) & ~(size_t)15;
#endif
}

static inline size_t shareableSize(size_t len) {
    char type = sdsReqType(len);
    if (type == SDS_TYPE_5) type = SDS_TYPE_8;
    return sizeof(internHdr) + sdsHdrSize(type) + len + 1;
}

/* True if a shareable copy of a len-byte string is no bigger than a private
 * allocation of priv_size bytes. */
static inline int shareableFits(size_t len, size_t priv_size) {
    return allocClass(shareableSize(len)) <= allocClass(priv_size);
}

/* The floor's turn: select the value if its shareable copy fits. */
__attribute__((cold, noinline)) static int selectByFloor(uint64_t h, size_t len, size_t priv_size) {
    sel_floor_tick = INTERN_SEL_FLOOR;
    if (shareableFits(len, priv_size)) return 1;
    return (((h ^ intern_salt) >> 56) & intern_sel_mask) == 0;
}

static inline int selectSingleton(uint64_t h, size_t len, size_t priv_size) {
    uint32_t step = intern_gate.period;
    if (unlikely(sel_floor_tick <= step)) return selectByFloor(h, len, priv_size);
    sel_floor_tick -= step;
    return (((h ^ intern_salt) >> 56) & intern_sel_mask) == 0;
}

static void setLevel(int level) {
    __atomic_store_n(&intern_level, level, __ATOMIC_RELAXED);
    intern_load_ready = (level == 0);
    intern_gate.period = 1u << level;
    if (intern_gate.tick > intern_gate.period) intern_gate.tick = intern_gate.period;
}

static void setSelLevel(int level) {
    intern_sel_level = level;
    intern_sel_mask = (1ull << level) - 1;
}

void internLoadBegin(void) {
    if (!intern_state.enabled) return;
    internResetSampling();
    intern_loading = 1;
    load_index_check = hashtableSize(intern_index) != 0;
}

void internLoadEnd(void) {
    if (!intern_loading) return;
    intern_loading = 0;
    if (!intern_load_busy) internLoadAbort();
    zfree(load_map);
    load_map = NULL;
    load_cap = load_used = load_singletons = 0;
    zfree(load_seen);
    load_seen = NULL;
}

void internResetSampling(void) {
    /* Loading stays plain while interning is off, and in the check tools, which
     * load without internInit(). */
    if (!intern_state.enabled) return;
    setLevel(INTERN_LEVEL_START);
    setSelLevel(INTERN_LEVEL_START);
    win_sel = win_benefit = win_evict = win_created = win_promoted = 0;
    sel_floor_tick = INTERN_SEL_FLOOR;
    intern_gate.tick = intern_gate.period;
}

/* Ends a sampling window: moves the levels and changes the salt. */
__attribute__((cold, noinline)) static void observeWindow(void) {
    /* A load offers every string, so the levels stay at 0 until it ends. */
    if (intern_loading) {
        win_sel = win_benefit = win_evict = win_created = win_promoted = 0;
        return;
    }
    if (win_benefit * 10 >= win_sel * 3) {
        if (intern_level > 0) setLevel(intern_level - 1);
        if (win_evict * 2 > win_sel && prob_nsets < PROB_MAX_SETS) probResize(prob_nsets * 2);
    } else if (win_benefit * 100 < win_sel * 3 && intern_level < INTERN_LEVEL_MAX) {
        setLevel(intern_level + 1);
    }
    /* Keep selecting while at least one singleton in four gets promoted; back
     * off when fewer than one in sixteen does. A floor of the sampling level
     * keeps the overall singleton rate at or below one in 2^(2L). */
    if (win_created >= INTERN_WINDOW / 4) {
        if (win_promoted * 4 >= win_created && intern_sel_level > intern_level) {
            setSelLevel(intern_sel_level - 1);
        } else if (win_promoted * 16 < win_created && intern_sel_level < INTERN_SEL_MAX) {
            setSelLevel(intern_sel_level + 1);
        }
        win_created = win_promoted = 0;
    }
    if (intern_sel_level < intern_level) setSelLevel(intern_level);
    win_sel = win_benefit = win_evict = 0;
    intern_salt = mix(++intern_epoch ^ intern_seed, K2);
}

static inline void observe(int benefit) {
    win_sel++;
    win_benefit += benefit;
    if (unlikely(win_sel >= INTERN_WINDOW)) observeWindow();
}

/*-----------------------------------------------------------------------------
 * Admission.
 *----------------------------------------------------------------------------*/

/* Includes evicted probation singletons and allocations awaiting IO collection.
 * Only freeShareable() frees a shareable allocation. */
static size_t live_allocations;

static void freeShareable(internHdr *h) {
    zfree(h);
    if (--live_allocations == 0 && !intern_state.enabled)
        __atomic_store_n(&intern_state.active, 0, __ATOMIC_RELAXED);
}

static sds newShareable(const char *buf, size_t len) {
    char type = sdsReqType(len);
    if (type == SDS_TYPE_5) type = SDS_TYPE_8;
    int hdrlen = sdsHdrSize(type);
    size_t size = sizeof(internHdr) + hdrlen + len + 1;
    size_t usable;
    char *p = zmalloc_usable(size, &usable);
    internHdr *h = (internHdr *)p;
    live_allocations++;
    h->refcount = 1;
    h->size = usable;
    h->where = 0;
    sds s = sdswrite(p + sizeof(internHdr), hdrlen + len + 1, type, buf, len);
    s[-1] |= (char)(1 << (SDS_TYPE_BITS + SDS_AUX_SHARED));
    return s;
}

/* IDs encode a bucket and a way. The reverse mapping stays put while any
 * holder (including one awaiting a lazyfree release) can read its slot.
 * Bounding the ways bounds both admission and final-reference deletion. */
#define SYMBOL_BUCKETS 256
#define SYMBOL_WAYS 16
#define SYMBOL_NAME_SLOTS 1024
#define SYMBOL_VALUE_SLOTS 4096
static sds *symbol_buckets[SYMBOL_BUCKETS];
static uint16_t *symbol_names, *symbol_values;
static size_t symbol_count, symbol_refs, symbol_bucket_bytes;

sds internSymbolString(uint16_t id) {
    unsigned index = id - 1;
    return symbol_buckets[index / SYMBOL_WAYS][index % SYMBOL_WAYS];
}

uint16_t internSymbolAcquire(const char *data, size_t len, bool name) {
    if (!intern_is_main || !intern_state.enabled || server.in_fork_child || len > INTERN_PACK_MAX_STRING) return 0;
    uint64_t hash = hashtableGenHashFunction(data, len);
    unsigned bucket = hash % SYMBOL_BUCKETS;
    sds *ways = symbol_buckets[bucket];
    unsigned free_way = SYMBOL_WAYS;
    if (ways) {
        for (unsigned i = 0; i < SYMBOL_WAYS; i++) {
            sds s = ways[i];
            if (!s) {
                free_way = i;
            } else if (sdslen(s) == len && memcmp(s, data, len) == 0) {
                internHdr *h = internHdrOf(s);
                if (h->refcount == INTERN_REFS_MAX) return 0;
                h->refcount++;
                symbol_refs++;
                return 1 + bucket * SYMBOL_WAYS + i;
            }
        }
        if (free_way == SYMBOL_WAYS) return 0;
    } else {
        free_way = 0;
    }

    /* A fingerprint is admission history only. Even a full hash collision
     * creates the new symbol from the supplied bytes. Low bits hold sightings. */
    uint16_t **history = name ? &symbol_names : &symbol_values;
    unsigned slots = name ? SYMBOL_NAME_SLOTS : SYMBOL_VALUE_SLOTS;
    if (!*history) *history = zcalloc(slots * sizeof(uint16_t));
    uint16_t *slot = &(*history)[hash % slots];
    uint16_t fingerprint = (hash >> 48) & ~3u;
    if ((*slot & ~3u) != fingerprint || (*slot & 3) == 0) {
        *slot = fingerprint | 1;
        return 0;
    }
    if (!name && (*slot & 3) < 3) {
        ++*slot;
        return 0;
    }
    if (!ways) {
        symbol_buckets[bucket] = ways = zcalloc(SYMBOL_WAYS * sizeof(sds));
        symbol_bucket_bytes += zmalloc_size(ways);
    }
    sds s = newShareable(data, len);
    internHdrOf(s)->where = INTERN_SHORT_SYMBOL;
    ways[free_way] = s;
    symbol_refs++;
    symbol_count++;
    return 1 + bucket * SYMBOL_WAYS + free_way;
}

static void symbolForget(sds s) {
    unsigned bucket = hashtableGenHashFunction(s, sdslen(s)) % SYMBOL_BUCKETS;
    sds *ways = symbol_buckets[bucket];
    unsigned live = 0;
    for (unsigned i = 0; i < SYMBOL_WAYS; i++) {
        if (ways[i] == s) ways[i] = NULL;
        live += ways[i] != NULL;
    }
    if (!live) {
        symbol_bucket_bytes -= zmalloc_size(ways);
        symbol_buckets[bucket] = NULL;
        zfree(ways);
    }
    symbol_count--;
}

/* Takes a reference on the indexed string `found` for a new holder, freeing
 * the holder's private copy `s` if there is one. */
static inline sds takeIndexed(sds found, sds s) {
    internHdrOf(found)->refcount++;
    st.refs++;
    st.saved_bytes += internSize(found);
    st.hits++;
    if (s) sdsfree(s);
    return found;
}

/* Same as takeIndexed() for a string a table probe found, which the sampling
 * level counts. Hot cache hits are not counted, so the level follows what
 * probing finds and backs off while the hot cache shares the repeated values. */
static inline sds shareIndexed(sds found, sds s) {
    observe(1);
    return takeIndexed(found, s);
}

/* Allocation size of a private copy of a len-byte string made by sdsnewlen(). */
static inline size_t privateSize(size_t len) {
    return sdsHdrSize(sdsReqType(len)) + len + 1;
}

/* Moves the singleton `cand`, which a new holder of buf[0..len) is taking, into
 * the index. */
static sds promoteCand(sds cand, uint64_t h, const char *buf, size_t len) {
    internHdr *ch = internHdrOf(cand);
    ch->refcount++;
    memo_key = cand;
    memo_hash = h;
    int added = hashtableAdd(intern_index, cand);
    memo_key = NULL;
    /* An equal string already in the index has reached INTERN_REFS_MAX. */
    if (!added) return cand;
    filterAdd(h);
    ch->where = INTERN_IN_INDEX;
    size_t sz = internSize(cand);
    st.refs += ch->refcount;
    st.shared_bytes += sz;
    st.saved_bytes += (size_t)(ch->refcount - 1) * sz;
    st.promotions++;
    win_promoted++;
    hotStore(buf, len, cand);
    observe(1);
    return cand;
}

/* Promotes a probation singleton equal to buf[0..len) to the index, or returns
 * NULL. */
static sds promote(uint64_t h, const char *buf, size_t len) {
    if (!prob_count) return NULL;
    sds cand = probTake(h, buf, len);
    if (!cand) return NULL;
    return promoteCand(cand, h, buf, len);
}

/* Looks buf[0..len) up in the index. */
static sds indexFind(const char *buf, size_t len, uint64_t h) {
    sds found = NULL;
    if (hashtableSize(intern_index) == 0) return NULL;
    probe_buf = buf;
    probe_len = len;
    memo_key = &probe_key;
    memo_hash = h;
    hashtableFind(intern_index, &probe_key, (void **)&found);
    memo_key = NULL;
    return found;
}

#define LOAD_MIN_CAP 4096

/* Returns the slot holding bytes equal to buf[0..len), or NULL. */
static loadSlot *loadFind(uint64_t h, const char *buf, size_t len) {
    if (load_used == 0) return NULL;
    size_t mask = load_cap - 1;
    for (size_t i = h & mask;; i = (i + 1) & mask) {
        loadSlot *e = &load_map[i];
        if (e->s == NULL) return NULL;
        if (e->hash == h && sdslen(e->s) == len && memcmp(e->s, buf, len) == 0) return e;
    }
}

/* Returns the slot holding exactly `s`, found by the hash of `content`. */
static loadSlot *loadFindPtr(const_sds content, sds s) {
    if (load_used == 0) return NULL;
    size_t mask = load_cap - 1;
    for (size_t i = hashtableGenHashFunction(content, sdslen(content)) & mask;; i = (i + 1) & mask) {
        if (load_map[i].s == NULL) return NULL;
        if (load_map[i].s == s) return &load_map[i];
    }
}

static void loadPut(uint64_t h, sds s) {
    size_t mask = load_cap - 1;
    size_t i = h & mask;
    while (load_map[i].s) i = (i + 1) & mask;
    load_map[i].hash = h;
    load_map[i].s = s;
}

static void loadInsert(uint64_t h, sds s) {
    if ((load_used + 1) * 2 > load_cap) {
        loadSlot *old = load_map;
        size_t old_cap = load_cap;
        load_cap = old_cap ? old_cap * 2 : LOAD_MIN_CAP;
        load_map = zcalloc(load_cap * sizeof(loadSlot));
        for (size_t i = 0; i < old_cap; i++) {
            if (old[i].s) loadPut(old[i].hash, old[i].s);
        }
        zfree(old);
    }
    loadPut(h, s);
    load_used++;
}

/* Frees a slot, moving later entries of its probe run back over the hole. */
static void loadDelete(loadSlot *e) {
    size_t mask = load_cap - 1;
    size_t i = e - load_map, j = i;
    load_used--;
    for (;;) {
        load_map[i].s = NULL;
        for (;;) {
            j = (j + 1) & mask;
            if (load_map[j].s == NULL) return;
            size_t k = load_map[j].hash & mask;
            /* An entry whose home lies cyclically in (i, j] stays where it is. */
            if (i <= j ? (i < k && k <= j) : (i < k || k <= j)) continue;
            break;
        }
        load_map[i] = load_map[j];
        i = j;
    }
}

/* Removes `s` from the load map if it is still there. */
static void loadForget(sds s) {
    loadSlot *e = loadFindPtr(s, s);
    if (e) {
        if (internHdrOf(s)->where == INTERN_IN_LOAD) load_singletons--;
        loadDelete(e);
    }
}

/* Returns non-zero if the hash was seen before by this load, and marks it. */
static int loadSeen(uint64_t h) {
    if (load_seen == NULL) load_seen = zcalloc(LOAD_SEEN_BITS / 8);
    uint64_t bit = (h >> 8) & (LOAD_SEEN_BITS - 1);
    uint64_t mask = 1ull << (bit & 63);
    int seen = (load_seen[bit >> 6] & mask) != 0;
    load_seen[bit >> 6] |= mask;
    return seen;
}

/* A miss while loading: takes the singleton made earlier in the load for equal
 * bytes, or makes buf[0..len) one. Returns NULL when the value stays private. */
__attribute__((cold, noinline)) static sds loadAdmit(const char *buf, size_t len, size_t priv_size) {
    uint64_t h = hashtableGenHashFunction(buf, len);
    loadSlot *e = loadFind(h, buf, len);
    if (e) {
        sds c = e->s;
        internHdr *ch = internHdrOf(c);
        if (ch->where == INTERN_IN_INDEX) {
            if (ch->refcount >= INTERN_REFS_MAX) return NULL;
            return shareIndexed(c, NULL);
        }
        /* A singleton of this load. It stays in the map once indexed, so the
         * map is the only table a load looks in. */
        load_singletons--;
        ch->where = 0;
        sds r = promoteCand(c, h, buf, len);
        if (ch->where != INTERN_IN_INDEX) loadDelete(e);
        return r;
    }
    if (load_index_check) {
        /* The index held strings when this load started. */
        sds found = indexFind(buf, len, h);
        if (found && internHdrOf(found)->refcount < INTERN_REFS_MAX) {
            loadInsert(h, found);
            return shareIndexed(found, NULL);
        }
    }
    if (!shareableFits(len, priv_size) && !loadSeen(h)) return NULL;
    sds sh = newShareable(buf, len);
    internHdrOf(sh)->where = INTERN_IN_LOAD;
    loadInsert(h, sh);
    load_singletons++;
    return sh;
}

/* Looks `s` up in the index and probation, for a hash the filter may hold.
 * Returns the string the holder must store, or NULL if there is no match. */
__attribute__((cold, noinline)) static sds admitFromTables(sds s, size_t len, uint64_t h) {
    sds found = indexFind(s, len, h);
    if (found) {
        if (internHdrOf(found)->refcount >= INTERN_REFS_MAX) return s;
        hotStore(s, len, found);
        return shareIndexed(found, s);
    }
    if ((found = promote(h, s, len)) != NULL) {
        sdsfree(s);
        return found;
    }
    return NULL;
}

/* Replaces the private string `s` with a new probation singleton. */
__attribute__((cold, noinline)) static sds makeSingleton(sds s, size_t len, uint64_t h) {
    win_created++;
    sds sh = newShareable(s, len);
    sdsfree(s);
    probInsert(h, sh);
    return sh;
}

sds internAdmitSlow(sds s) {
    intern_gate.tick = intern_gate.period;
    if (!intern_state.enabled) return s;
    size_t len = sdslen(s);
    if (len < INTERN_MIN_LEN || len > INTERN_MAX_LEN) return s;
    st.sampled++;
    if (unlikely(intern_loading)) {
        sds r = loadAdmit(s, len, sdsAllocSize(s));
        if (r == NULL) return s;
        sdsfree(s);
        return r;
    }

    sds c = hotFind(s, len);
    if (unlikely(c != NULL)) {
        if (internHdrOf(c)->refcount >= INTERN_REFS_MAX) return s;
        st.hot_hits++;
        return takeIndexed(c, s);
    }

    uint64_t h = hashtableGenHashFunction(s, len);
    if (unlikely(filterMayHave(h))) {
        sds r = admitFromTables(s, len, h);
        if (r) return r;
    }

    observe(0);
    if (unlikely(selectSingleton(h, len, sdsAllocSize(s)))) return makeSingleton(s, len, h);
    return s;
}

static sds internAdmitBufSlow(const char *buf, size_t len);

/* RDB reads may process events. Only the current reader owns the buffer. */
int intern_load_busy;

char *internLoadScratch(size_t len) {
    serverAssert(!intern_load_busy && len <= INTERN_LOAD_MAX);
    if (len > load_scratch_cap) {
        size_t usable;
        char *p = ztryrealloc_usable(load_scratch, len, &usable);
        if (!p) return NULL;
        load_scratch = p;
        load_scratch_cap = usable;
    }
    intern_load_busy = 1;
    return load_scratch;
}

sds internAdmitLoaded(size_t len) {
    serverAssert(intern_load_busy && len <= load_scratch_cap);
    sds s = internAdmitBufSlow(load_scratch, len);
    internLoadAbort();
    return s;
}

void internLoadAbort(void) {
    intern_load_busy = 0;
    if (!intern_loading) {
        zfree(load_scratch);
        load_scratch = NULL;
        load_scratch_cap = 0;
    }
}

int internLoadWants(size_t len, int sds) {
    return internLoadReady(len) && (sds || !stringObjectWouldEmbed(len));
}

void *internLoadString(rio *rdb, size_t len, int sds, size_t *lenptr) {
    char *buf = internLoadScratch(len);
    if (!buf) return NULL;
    if (len && rioRead(rdb, buf, len) == 0) {
        internLoadAbort();
        return NULL;
    }
    if (lenptr) *lenptr = len;
    char *loaded = internAdmitLoaded(len);
    return sds ? (void *)loaded : (void *)createObject(OBJ_STRING, loaded);
}

sds internNewFrom(const char *buf, size_t len) {
    if (!intern_state.enabled) return sdsnewlen(buf, len);
    if (--intern_gate.tick || len < INTERN_MIN_LEN || len > INTERN_MAX_LEN) {
        if (intern_gate.tick == 0) intern_gate.tick = intern_gate.period;
        sds s = sdsnewlen(buf, len);
        intern_offered = s;
        return s;
    }
    intern_gate.tick = intern_gate.period;
    return internAdmitBufSlow(buf, len);
}

/* Moves a shareable string that just gained a holder, and is in probation, in
 * the load map or in neither, into the index, so it is counted and found. */
__attribute__((cold, noinline)) static void indexHeld(sds s) {
    internHdr *h = internHdrOf(s);
    size_t len = sdslen(s);
    uint64_t hash = hashtableGenHashFunction(s, len);
    if (h->where == INTERN_IN_PROBATION) {
        probRemove(s);
    } else if (h->where == INTERN_IN_LOAD && intern_loading && loadFindPtr(s, s)) {
        /* Only a singleton from the current load is in its map. */
        load_singletons--;
    }
    h->where = 0;
    memo_key = s;
    memo_hash = hash;
    int added = hashtableAdd(intern_index, s);
    memo_key = NULL;
    /* An equal copy is already indexed; this one stays outside. */
    if (!added) {
        if (intern_loading) loadForget(s);
        return;
    }
    filterAdd(hash);
    h->where = INTERN_IN_INDEX;
    size_t sz = internSize(s);
    st.refs += h->refcount;
    st.shared_bytes += sz;
    st.saved_bytes += (size_t)(h->refcount - 1) * sz;
    st.promotions++;
    hotStore(s, len, s);
}

__attribute__((noinline, cold)) sds internDupSds(const_sds s) {
    if (!intern_state.enabled || !intern_is_main) return sdsdup(s);
    if (sdsIsShared(s)) {
        internHdr *h = internHdrOf(s);
        if (h->refcount < INTERN_REFS_MAX) {
            h->refcount++;
            if (h->where == INTERN_IN_INDEX) {
                st.refs++;
                st.saved_bytes += h->size;
            } else if (h->where == INTERN_SHORT_SYMBOL) {
                symbol_refs++;
            } else if (h->where != INTERN_RETIRED) {
                indexHeld((sds)s);
            }
            return (sds)s;
        }
        return sdsdup(s);
    }
    sds d = internNewFrom(s, sdslen(s));
    /* Already offered; a later internAdmit() of it returns at once. */
    if (!sdsIsShared(d)) intern_offered = d;
    return d;
}

/*-----------------------------------------------------------------------------
 * Hooks called from hot command paths once their inline test passes. They are
 * cold and never inlined, so the callers keep the code they have without
 * interning and the interning code is placed away from them.
 *----------------------------------------------------------------------------*/

__attribute__((noinline, cold)) sds internOffer(sds s) {
    if (s == NULL) return NULL;
    if (s == intern_offered) {
        intern_offered = NULL;
        return s;
    }
    if (sdsIsShared(s)) return s;
    if (--intern_gate.tick) return s;
    return internAdmitSlow(s);
}

__attribute__((noinline, cold)) void internOfferSetKey(robj *val) {
    /* A write that is not due for sampling only counts down the gate. */
    if (--intern_gate.tick) return;
    intern_gate.tick = intern_gate.period;
    if (val->type != OBJ_STRING || val->encoding != OBJ_ENCODING_RAW || val->refcount != 1) return;
    sds s = objectGetVal(val);
    if (s == intern_offered) {
        intern_offered = NULL;
    } else if (!sdsIsShared(s)) {
        s = internAdmitSlow(s);
    }
    objectSetVal(val, s);
}

__attribute__((noinline, cold)) void internOfferValue(robj *val) {
    if (val->type == OBJ_STRING && val->encoding == OBJ_ENCODING_RAW && val->refcount == 1) {
        objectSetVal(val, internOffer(objectGetVal(val)));
    } else if ((val->type == OBJ_HASH || val->type == OBJ_SET) && val->encoding == OBJ_ENCODING_LISTPACK && val->refcount == 1) {
        internPackTryEncode(val);
    }
}

__attribute__((noinline, cold)) sds internDupHashValue(sds value) {
    /* Shared when the request was parsed. */
    if (sdsIsShared(value)) return internDupSds(value);
    /* Likely stored by pointer: share an existing copy when there is one. */
    if (sdslen(value) >= 64) return internNewFrom(value, sdslen(value));
    return sdsdup(value);
}

__attribute__((noinline, cold)) sds internNewMember(const char *str, size_t len, int str_is_sds) {
    if (str_is_sds && sdsIsShared((sds)str)) return internDupSds((sds)str);
    return internNewFrom(str, len);
}

__attribute__((noinline, cold)) sds internSetMember(sds sdsval, const char *str, size_t len) {
    if (sdsval != str) return internOffer(sdsval);
    return internNewMember(str, len, 1);
}

static sds internAdmitBufSlow(const char *buf, size_t len) {
    if (!intern_state.enabled) return sdsnewlen(buf, len);
    st.sampled++;
    if (unlikely(intern_loading)) {
        sds r = loadAdmit(buf, len, privateSize(len));
        if (r) return r;
        sds p = sdsnewlen(buf, len);
        intern_offered = p;
        return p;
    }
    sds c = hotFind(buf, len);
    if (c && internHdrOf(c)->refcount < INTERN_REFS_MAX) {
        st.hot_hits++;
        return takeIndexed(c, NULL);
    }

    uint64_t h = hashtableGenHashFunction(buf, len);
    if (filterMayHave(h)) {
        sds found = indexFind(buf, len, h);
        if (found && internHdrOf(found)->refcount < INTERN_REFS_MAX) {
            hotStore(buf, len, found);
            return shareIndexed(found, NULL);
        }
        if ((found = promote(h, buf, len)) != NULL) return found;
    }

    observe(0);
    if (!selectSingleton(h, len, privateSize(len))) {
        sds s = sdsnewlen(buf, len);
        intern_offered = s;
        return s;
    }
    win_created++;
    sds sh = newShareable(buf, len);
    probInsert(h, sh);
    return sh;
}


/*-----------------------------------------------------------------------------
 * Release.
 *----------------------------------------------------------------------------*/

static uint64_t reads_inflight;
static void retire(sds s);

static void releaseOnMain(sds s, uint32_t n) {
    internHdr *h = internHdrOf(s);
    serverAssert(h->refcount >= n);
    if (h->where == INTERN_IN_INDEX) {
        size_t sz = internSize(s);
        uint32_t left = h->refcount - n;
        st.refs -= n;
        st.saved_bytes -= (size_t)(h->refcount - 1) * sz - (left ? (size_t)(left - 1) * sz : 0);
        if (left == 0) st.shared_bytes -= sz;
    }
    if (h->where == INTERN_SHORT_SYMBOL) symbol_refs -= n;
    h->refcount -= n;
    if (h->refcount) return;
    if (h->where == INTERN_SHORT_SYMBOL) symbolForget(s);
    if (h->where == INTERN_IN_INDEX) {
        hotForget(s);
        if (intern_loading) loadForget(s);
        uint64_t hash = hashtableGenHashFunction(s, sdslen(s));
        memo_key = s;
        memo_hash = hash;
        serverAssert(hashtableDelete(intern_index, s));
        memo_key = NULL;
        filterRemove(hash);
        /* An IO thread may have read it from the hot cache. */
        if (reads_inflight) {
            retire(s);
            return;
        }
    } else if (h->where == INTERN_IN_PROBATION) {
        probRemove(s);
    } else if (h->where == INTERN_IN_LOAD) {
        loadForget(s);
    } else if (h->where == INTERN_RETIRED) {
        return; /* freed by internEpochTick() */
    }
    freeShareable(h);
}

/* Releases made off the main thread are counted per string in a thread-local map
 * and published as one message. The main thread pops all messages and applies
 * them, so the reference count and the tables are only written on main. */
typedef struct deferEntry {
    sds s;
    uint32_t n;
} deferEntry;

typedef struct deferMsg {
    struct deferMsg *next;
    size_t count;
    deferEntry e[];
} deferMsg;

typedef struct deferMap {
    deferEntry *tab;
    size_t cap, used;
    int open;
} deferMap;

static _Atomic(deferMsg *) defer_head = NULL;
static __thread deferMap defer_map;

static inline size_t deferSlot(sds s, size_t mask) {
    uint64_t x = (uint64_t)(uintptr_t)s;
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdull;
    x ^= x >> 33;
    return x & mask;
}

static void deferPut(deferMap *m, sds s, uint32_t n) {
    size_t mask = m->cap - 1, i = deferSlot(s, mask);
    while (m->tab[i].s && m->tab[i].s != s) i = (i + 1) & mask;
    if (m->tab[i].s == NULL) {
        m->tab[i].s = s;
        m->used++;
    }
    m->tab[i].n += n;
}

static void deferGrow(deferMap *m) {
    deferMap nm = {zcalloc(m->cap * 2 * sizeof(deferEntry)), m->cap * 2, 0, m->open};
    for (size_t i = 0; i < m->cap; i++) {
        if (m->tab[i].s) deferPut(&nm, m->tab[i].s, m->tab[i].n);
    }
    zfree(m->tab);
    *m = nm;
}

static void deferPush(deferMsg *msg) {
    deferMsg *head = atomic_load_explicit(&defer_head, memory_order_relaxed);
    do {
        msg->next = head;
    } while (!atomic_compare_exchange_weak_explicit(&defer_head, &head, msg, memory_order_release,
                                                    memory_order_relaxed));
}

void internDeferBegin(void) {
    defer_map.open = 1;
}

/* Releases an IO thread made since its last flush, one entry per string. The
 * count is intern_defer_held, which internDeferFlush() tests inline. */
#define DEFER_RUN_MAX 32
typedef struct deferRun {
    deferEntry e[DEFER_RUN_MAX];
    int coalesce;
} deferRun;

static __thread deferRun defer_run;
__thread int intern_defer_held;

void internDeferCoalesce(void) {
    defer_run.coalesce = 1;
}

__attribute__((noinline, cold)) void internDeferFlushSlow(void) {
    deferRun *r = &defer_run;
    int n = intern_defer_held;
    if (n == 0) return;
    deferMsg *msg = zmalloc(sizeof(deferMsg) + n * sizeof(deferEntry));
    msg->count = n;
    memcpy(msg->e, r->e, n * sizeof(deferEntry));
    intern_defer_held = 0;
    deferPush(msg);
}

void internDeferPublish(void) {
    deferMap *m = &defer_map;
    m->open = 0;
    if (m->used == 0) return;
    deferMsg *msg = zmalloc(sizeof(deferMsg) + m->used * sizeof(deferEntry));
    msg->count = 0;
    for (size_t i = 0; i < m->cap; i++) {
        if (m->tab[i].s) msg->e[msg->count++] = m->tab[i];
    }
    zfree(m->tab);
    m->tab = NULL;
    m->cap = m->used = 0;
    deferPush(msg);
}

static void deferRecord(sds s) {
    deferMap *m = &defer_map;
    if (!m->open) {
        deferRun *r = &defer_run;
        if (r->coalesce) {
            for (int i = intern_defer_held - 1; i >= 0; i--) {
                if (r->e[i].s == s) {
                    r->e[i].n++;
                    return;
                }
            }
            if (intern_defer_held == DEFER_RUN_MAX) internDeferFlushSlow();
            r->e[intern_defer_held].s = s;
            r->e[intern_defer_held].n = 1;
            intern_defer_held++;
            return;
        }
        deferMsg *msg = zmalloc(sizeof(deferMsg) + sizeof(deferEntry));
        msg->count = 1;
        msg->e[0].s = s;
        msg->e[0].n = 1;
        deferPush(msg);
        return;
    }
    if (m->tab == NULL) {
        m->cap = 1024;
        m->tab = zcalloc(m->cap * sizeof(deferEntry));
    } else if ((m->used + 1) * 4 > m->cap * 3) {
        deferGrow(m);
    }
    deferPut(m, s, 1);
}

/* Releases are applied a slice at a time, so a large asynchronous free does not
 * hold up the event loop. drain_msg is the message being applied, followed by
 * the rest of the list it came in; drain_pos is its next entry. */
#define INTERN_DRAIN_SLICE 1024
static deferMsg *drain_msg;
static size_t drain_pos;

size_t internDrainDeferred(void) {
    if (drain_msg == NULL) {
        if (atomic_load_explicit(&defer_head, memory_order_relaxed) == NULL) return 0;
        drain_msg = atomic_exchange_explicit(&defer_head, NULL, memory_order_acquire);
        drain_pos = 0;
    }
    size_t applied = 0, budget = INTERN_DRAIN_SLICE;
    while (drain_msg != NULL && budget > 0) {
        deferMsg *msg = drain_msg;
        for (; drain_pos < msg->count && budget > 0; drain_pos++, budget--) {
            releaseOnMain(msg->e[drain_pos].s, msg->e[drain_pos].n);
            applied += msg->e[drain_pos].n;
        }
        if (drain_pos == msg->count) {
            drain_msg = msg->next;
            drain_pos = 0;
            zfree(msg);
        }
    }
    st.deferred += applied;
    return applied;
}

__attribute__((noinline, cold)) int internDrainPending(void) {
    return drain_msg != NULL || atomic_load_explicit(&defer_head, memory_order_relaxed) != NULL;
}

__attribute__((noinline, cold)) void internBeforeSleep(void) {
    internDrainDeferred();
    internEpochTick();
}


/*-----------------------------------------------------------------------------
 * Parse-time sharing on IO threads. The IO thread reads the hot cache without
 * taking references and records each shared argument. The main thread takes
 * the references when it collects the read. A shared string that dies while
 * reads are in flight is retired: it stays allocated until every read
 * dispatched up to its death is collected, since one of those reads may still
 * be comparing it or holding it unreferenced.
 *----------------------------------------------------------------------------*/

#define INTERN_PENDING_MAX 4096

struct internPending {
    uint32_t n, cap; /* shared arguments waiting for their references */
    robj **o;
};

static internPending *pendingGet(internPending **pp) {
    if (*pp == NULL) *pp = zcalloc(sizeof(internPending));
    return *pp;
}

/* Makes room for one more entry in an array of `cap` entries holding `n`. */
static int pendingGrow(void **arr, uint32_t n, uint32_t *cap, size_t entry) {
    if (n < *cap) return 1;
    uint32_t ncap = *cap ? *cap * 2 : 16;
    if (ncap > INTERN_PENDING_MAX) return 0;
    *arr = zrealloc(*arr, ncap * entry);
    *cap = ncap;
    return 1;
}

/* Hits found here are not counted by the sampler: the sampling level follows
 * what the main thread's own probes find, so it backs off when the hot cache
 * already shares the repeated values. Misses are left to setKey: handing them
 * to the main thread per read costs more throughput than the main thread
 * reading their bytes. */

static robj *parseArgIO(internPending **pp, const char *buf, size_t len) {
    if (len < INTERN_MIN_LEN || len > INTERN_MAX_LEN) return NULL;
    uint64_t m = hotMix(buf, len);
    size_t set = hotSet(m);
    /* A stale bit only misses a share or reads an empty slot. */
    uint64_t used = __atomic_load_n(&hot_used[set >> 6], __ATOMIC_RELAXED) >> (set & 63);
    if ((used & 3) == 0) return NULL;
    for (size_t i = set; i < set + 2; i++) {
        hotSlotEntry *e = &hot[i];
        sds c = __atomic_load_n(&e->s, __ATOMIC_ACQUIRE);
        if (c && __atomic_load_n(&e->tag, __ATOMIC_RELAXED) == m && sdslen(c) == len && memcmp(c, buf, len) == 0) {
            internPending *p = pendingGet(pp);
            if (!pendingGrow((void **)&p->o, p->n, &p->cap, sizeof(robj *))) return NULL;
            robj *o = createObject(OBJ_STRING, c);
            p->o[p->n++] = o;
            return o;
        }
    }
    return NULL;
}

static robj *internParseArg(client *c, const char *buf, size_t len) {
    if (!intern_is_main) {
        if (!c->intern_read_epoch) return NULL;
        return parseArgIO(&c->intern_pending, buf, len);
    }
    if (len > INTERN_MAX_LEN) return NULL;
    sds shared = hotFind(buf, len);
    if (!shared) return NULL;
    internHdr *h = internHdrOf(shared);
    if (h->refcount >= INTERN_REFS_MAX) return NULL;
    h->refcount++;
    st.refs++;
    st.saved_bytes += h->size;
    st.hits++;
    st.hot_hits++;
    return createObject(OBJ_STRING, shared);
}

__attribute__((noinline, cold)) robj *internParseBulk(client *c, robj **argv, int argc) {
    const char *buf = c->querybuf + c->qb_pos;
    size_t len = c->bulklen;
    robj *arg = NULL;
    /* Sorted set commands mark their arguments in place during lookups, so
     * their arguments are never shared. */
    if (argc > 0 && !stringObjectWouldEmbed(len)) {
        const char *name = objectGetVal(argv[0]);
        if ((intern_is_main && intern_load_ready) ? (name[0] != 'z' && name[0] != 'Z')
                                                  : internIOShares(name, sdslen(objectGetVal(argv[0]))))
            arg = internParseArg(c, buf, len);
    }
    return arg ? arg : createStringObject(buf, len);
}

__attribute__((noinline, cold)) robj *internParseInline(client *c, sds *argv, int j) {
    size_t len = sdslen(argv[j]);
    robj *arg = NULL;
    if (j > 0 && !stringObjectWouldEmbed(len) && internIOShares(argv[0], sdslen(argv[0])))
        arg = internParseArg(c, argv[j], len);
    if (arg == NULL) return createObject(OBJ_STRING, argv[j]);
    sdsfree(argv[j]);
    return arg;
}

__attribute__((noinline, cold)) void internReleaseSharedArgs(int argc, robj **argv) {
    for (int j = 0; j < argc; j++) {
        robj *o = argv[j];
        if (o->refcount == 1 && o->encoding == OBJ_ENCODING_RAW && sdsIsShared(objectGetVal(o))) {
            sdsfree(objectGetVal(o));
            objectSetVal(o, NULL);
        }
    }
}

void internFreePending(internPending *pending) {
    if (pending == NULL) return;
    serverAssert(pending->n == 0);
    zfree(pending->o);
    zfree(pending);
}


/* Takes the reference an IO thread left for the main thread. The string may
 * have died since; it was retired, so it is still allocated, and this brings
 * it back as a shared string outside the index. */
static void takePendingRef(robj *o) {
    sds s = objectGetVal(o);
    internHdr *h = internHdrOf(s);
    if (h->refcount >= INTERN_REFS_MAX) {
        objectSetVal(o, sdsnewlen(s, sdslen(s)));
        return;
    }
    h->refcount++;
    if (h->where == INTERN_IN_INDEX) {
        st.refs++;
        st.saved_bytes += h->size;
    }
    st.hits++;
    st.hot_hits++;
}

/* Read jobs in flight, counted by the epoch they were dispatched in. The epoch
 * advances once per event loop iteration, but not onto a slot whose reads are
 * still in flight, so every in-flight read is within the last READ_EPOCHS. */
#define READ_EPOCHS 64
static uint32_t read_inflight[READ_EPOCHS];
static uint64_t read_epoch = 1, read_oldest = 1;

typedef struct retiredString {
    sds s;
    uint64_t epoch;
} retiredString;

static retiredString *retired;
static size_t retired_count, retired_cap;

__attribute__((noinline, cold)) void internReadDispatched(uint32_t *epoch) {
    uint32_t slot = read_epoch % READ_EPOCHS;
    read_inflight[slot]++;
    reads_inflight++;
    *epoch = slot + 1;
}

__attribute__((noinline, cold)) void internReadCollected(internPending *pending, uint32_t *epoch) {
    if (pending && pending->n) {
        for (uint32_t i = 0; i < pending->n; i++) takePendingRef(pending->o[i]);
        pending->n = 0;
    }
    /* A long pipeline grows the array; do not keep it for an idle client. */
    if (pending && pending->cap > 64) {
        zfree(pending->o);
        pending->o = NULL;
        pending->cap = 0;
    }
    if (*epoch) {
        serverAssert(read_inflight[*epoch - 1] > 0);
        read_inflight[*epoch - 1]--;
        reads_inflight--;
        *epoch = 0;
    }
}

static void retire(sds s) {
    if (retired_count == retired_cap) {
        retired_cap = retired_cap ? retired_cap * 2 : 64;
        retired = zrealloc(retired, retired_cap * sizeof(retiredString));
    }
    internHdrOf(s)->where = INTERN_RETIRED;
    retired[retired_count++] = (retiredString){s, read_epoch};
}

static void filterScanEntry(void *privdata, void *entry) {
    UNUSED(privdata);
    sds s = entry;
    filterAddTo(filter_next, filter_next_mask, hashtableGenHashFunction(s, sdslen(s)));
}

/* Starts rebuilding the filter when it holds too many or too few strings for its
 * size, and continues a rebuild in progress. Main thread only. */
static void filterMaintain(void) {
    if (intern_index == NULL) return;
    if (filter_next == NULL) {
        size_t n = hashtableSize(intern_index) + prob_count;
        uint64_t nb = intern_state.filter_mask + 1;
        int grow = n > nb * 4 && nb < FILTER_MAX_BUCKETS;
        int shrink = n < nb / 4 && nb > FILTER_MIN_BUCKETS;
        if (!grow && !shrink) return;
        uint64_t nnb = filterBucketsFor(n);
        if (nnb == nb) return;
        filter_next = zcalloc(nnb * sizeof(uint64_t));
        filter_next_mask = nnb - 1;
        filter_cursor = 0;
        for (size_t i = 0; i < prob_nsets * PROB_WAYS; i++) {
            if (prob[i].s) filterAddTo(filter_next, filter_next_mask, prob[i].hash);
        }
    }
    for (int i = 0; i < FILTER_SCAN_STEPS; i++) {
        filter_cursor = hashtableScan(intern_index, filter_cursor, filterScanEntry, NULL);
        if (filter_cursor == 0) {
            if (intern_state.filter != filter_min) zfree(intern_state.filter);
            intern_state.filter = filter_next;
            intern_state.filter_mask = filter_next_mask;
            filter_next = NULL;
            return;
        }
    }
}

void internEpochTick(void) {
    if (intern_state.enabled) filterMaintain();
    while (read_oldest < read_epoch && read_inflight[read_oldest % READ_EPOCHS] == 0) read_oldest++;
    if (read_inflight[(read_epoch + 1) % READ_EPOCHS] == 0) {
        read_epoch++;
        if (reads_inflight == 0) read_oldest = read_epoch;
    }
    if (retired_count == 0) return;
    size_t kept = 0;
    for (size_t i = 0; i < retired_count; i++) {
        retiredString r = retired[i];
        /* Reads dispatched at r.epoch or later may still hold it. */
        if (reads_inflight && r.epoch >= read_oldest) {
            retired[kept++] = r;
            continue;
        }
        internHdr *h = internHdrOf(r.s);
        if (h->refcount == 0) {
            freeShareable(h);
        } else {
            h->where = 0;
        }
    }
    retired_count = kept;
}

static void releaseHook(sds s) {
    /* A fork child releases nothing shared: its keyspace is a copy-on-write
     * image that other dumped keys may still reference. dismissSds() frees the
     * values a child has dumped, and for a shared one this does nothing. */
    if (server.in_fork_child) return;
    if (intern_is_main) {
        releaseOnMain(s, 1);
    } else {
        deferRecord(s);
    }
}

/*-----------------------------------------------------------------------------
 * Defrag. A string with one holder can move: the caller updates the holder and
 * this updates the table slot. A string with more holders stays in place, since
 * the other holders cannot be found. A pending off-main release would make the
 * count higher than the holders, never lower, so a count of 1 is exact.
 *----------------------------------------------------------------------------*/

sds internDefragShared(sds s, void *(*defragfn)(void *)) {
    internHdr *h = internHdrOf(s);
    if (h->refcount != 1) return NULL;
    /* The retire list holds the address, and IO threads may be reading an
     * indexed string: moving it frees the old copy. */
    if (h->where == INTERN_RETIRED || h->where == INTERN_SHORT_SYMBOL) return NULL;
    /* Completed worker reads may still hold uncounted pointers after the
     * configured thread count drops to one, until main collects the replies. */
    if (h->where == INTERN_IN_INDEX && reads_inflight) return NULL;
    void *np = defragfn(h);
    if (np == NULL) return NULL;
    sds ns = (char *)np + ((char *)s - (char *)h);
    uint8_t where = ((internHdr *)np)->where;
    if (where == INTERN_IN_INDEX) {
        serverAssert(hashtableReplaceReallocatedEntry(intern_index, s, ns));
        if (intern_loading) {
            loadSlot *e = loadFindPtr(ns, s);
            if (e) e->s = ns;
        }
        size_t set = hotSet(hotMix(ns, sdslen(ns)));
        for (size_t i = set; i < set + 2; i++) {
            if (hot[i].s == s) __atomic_store_n(&hot[i].s, ns, __ATOMIC_RELEASE);
        }
    } else if (where == INTERN_IN_PROBATION) {
        /* The old copy is freed; hash the moved one. */
        probSlot *slot = probFind(ns, s);
        if (slot) slot->s = ns;
    } else if (where == INTERN_IN_LOAD) {
        loadSlot *e = loadFindPtr(ns, s);
        if (e) e->s = ns;
    }
    return ns;
}

/*-----------------------------------------------------------------------------
 * Init and introspection.
 *----------------------------------------------------------------------------*/

/* splitmix64 step, used to expand the seed into the hash secrets. */
static uint64_t nextSecret(uint64_t *x) {
    uint64_t z = (*x += 0x9e3779b97f4a7c15ull);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return (z ^ (z >> 31)) | 1;
}

/* Makes the index, the filter and the probation table. They are kept when
 * interning is turned off, since the strings shared so far are still in them. */
static void createTables(void) {
    intern_index = hashtableCreate(&internIndexType);
    if (intern_state.filter != filter_min) zfree(intern_state.filter);
    zfree(filter_next);
    filter_next = NULL;
    memset(filter_min, 0, sizeof(filter_min));
    intern_state.filter = filter_min;
    intern_state.filter_mask = FILTER_MIN_BUCKETS - 1;
    prob_nsets = PROB_MIN_SETS;
    prob = zcalloc(prob_nsets * PROB_WAYS * sizeof(probSlot));
}

/* Starts admitting, probing every write at first. */
static void startInterning(void) {
    __atomic_store_n(&intern_state.active, 1, __ATOMIC_RELAXED);
    intern_state.enabled = 1;
    internResetSampling();
}

/* Empties the hot cache. An IO thread may be reading it: a string it already
 * took from a slot stays allocated until its read is collected (see retire()). */
static void hotClear(void) {
    for (size_t i = 0; i < INTERN_HOT_SLOTS; i++) {
        if (hotUsed(i)) __atomic_store_n(&hot[i].s, (sds)NULL, __ATOMIC_RELAXED);
    }
    for (size_t w = 0; w < INTERN_HOT_SLOTS / 64; w++) __atomic_store_n(&hot_used[w], 0, __ATOMIC_RELAXED);
    __atomic_store_n(&intern_state.hot_count, 0, __ATOMIC_RELAXED);
}

void internInit(void) {
    uint8_t *seed = hashtableGetHashFunctionSeed();
    uint64_t x;
    memcpy(&x, seed, sizeof(x));
    K1 = nextSecret(&x);
    K2 = nextSecret(&x);
    memcpy(&intern_seed, seed + 8, sizeof(intern_seed));
    intern_salt = mix(intern_seed, K2);
    intern_is_main = 1;
    sdsSharedReleaseHook = releaseHook;
    intern_state.enabled = 0;
    if (intern_state.config_enabled) {
        createTables();
        startInterning();
    }
}

void internSetEnabled(int enabled) {
    enabled = enabled != 0;
    if (enabled == intern_state.enabled) return;
    if (enabled) {
        if (intern_index == NULL) createTables();
        startInterning();
    } else {
        /* Nothing is admitted or shared from now on. With the hot cache empty,
         * parsing shares no argument and later reads need no epoch. */
        intern_state.enabled = 0;
        intern_load_ready = 0;
        intern_offered = NULL;
        hotClear();
        zfree(symbol_names);
        zfree(symbol_values);
        symbol_names = symbol_values = NULL;
        if (!live_allocations) __atomic_store_n(&intern_state.active, 0, __ATOMIC_RELAXED);
    }
}

int internApplyConfig(const char **err) {
    UNUSED(err);
    internSetEnabled(intern_state.config_enabled);
    return 1;
}

void internUnshareStringObject(robj *o) {
    sds s = objectGetVal(o);
    objectSetVal(o, sdsdup(s));
    sdsfree(s);
}

size_t internSharedAllocSize(const_sds s) {
    return zmalloc_size(internHdrOf(s));
}

uint32_t internSharedRefcount(const_sds s) {
    return internHdrOf(s)->refcount;
}

void internGetInfo(internInfo *info) {
    /* The tables do not exist until interning is first turned on. */
    info->shared = intern_index ? hashtableSize(intern_index) : 0;
    info->singletons = prob_count + load_singletons;
    info->refs = st.refs;
    info->shared_bytes = st.shared_bytes;
    info->saved_bytes = st.saved_bytes;
    info->table_bytes = symbol_bucket_bytes;
    if (symbol_names) info->table_bytes += zmalloc_size(symbol_names);
    if (symbol_values) info->table_bytes += zmalloc_size(symbol_values);
    if (intern_index) {
        info->table_bytes += hashtableMemUsage(intern_index) + prob_nsets * PROB_WAYS * sizeof(probSlot);
        info->table_bytes += (intern_state.filter_mask + 1) * sizeof(uint64_t);
    }
    info->table_bytes += load_cap * sizeof(loadSlot);
    if (filter_next) info->table_bytes += (filter_next_mask + 1) * sizeof(uint64_t);
    if (load_seen) info->table_bytes += LOAD_SEEN_BITS / 8;
    info->hits = st.hits;
    info->hot_hits = st.hot_hits;
    info->promotions = st.promotions;
    info->sampled = st.sampled;
    info->deferred = st.deferred;
    info->level = intern_level;
    info->sel_level = intern_sel_level;
}

sds internCatInfo(sds info) {
    internInfo ii;
    internGetInfo(&ii);
    return sdscatprintf(info,
                        "intern_symbols:%zu\r\n"
                        "intern_symbol_refs:%zu\r\n"
                        "intern_strings:%zu\r\n"
                        "intern_refs:%zu\r\n"
                        "intern_bytes:%zu\r\n"
                        "intern_saved_bytes:%zu\r\n"
                        "intern_table_bytes:%zu\r\n"
                        "intern_singletons:%zu\r\n"
                        "intern_hits:%zu\r\n"
                        "intern_hot_hits:%zu\r\n"
                        "intern_promotions:%zu\r\n"
                        "intern_sampled:%zu\r\n"
                        "intern_deferred:%zu\r\n"
                        "intern_level:%d\r\n"
                        "intern_sel_level:%d\r\n",
                        symbol_count, symbol_refs, ii.shared, ii.refs, ii.shared_bytes, ii.saved_bytes, ii.table_bytes, ii.singletons, ii.hits,
                        ii.hot_hits, ii.promotions, ii.sampled, ii.deferred, ii.level, ii.sel_level);
}
