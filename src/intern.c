/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "internset.h"
#include "server.h"
#include "intern.h"
#include "bgiteration.h"
#include "bio.h"
#include "entry.h"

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
    uint32_t size : 24; /* allocation charge: shared while in probation, private once indexed */
    uint32_t where : 8; /* INTERN_IN_INDEX, INTERN_IN_PROBATION or INTERN_IN_LOAD (possibly gone since) or 0 */
} internHdr;

#define INTERN_SHORT_SYMBOL 5
#define INTERN_IN_INDEX 1
#define INTERN_IN_PROBATION 2
#define INTERN_LOAD_LINK 128 /* the remaining 63 prefix bits hold the next singleton */
#define INTERN_RETIRED 3 /* dead or revived, freed or released by internEpochTick() */

/* A string at this many references is not shared further. */
#define INTERN_REFS_MAX (UINT32_MAX - 1)

#define INTERN_MAX_LEN (512 * 1024)

#define PROB_WAYS 4
#define PROB_SETS 1024

#define PROB_BYTES_MAX (64 * 1024)
static size_t probation_bytes;
static size_t private_first_sightings;
internState intern_state __attribute__((aligned(4096)));
int intern_load_ready = 0;

/* Directory nodes cover two hash bits. Slots hold aligned child nodes,
 * odd SDS pointers, or RAW key records tagged in the second bit. */
#define LOAD_FANOUT 4
#define LOAD_CHAIN_LIMIT 64
#define LOAD_BOOTSTRAP 4096
#define LOAD_OWNER_BOOTSTRAP (32 * 1024)
#define LOAD_OWNER_TAG 2u
#define LOAD_FILTER_BYTES 2048
#define SDS_AUX_LOAD_SLOT 1
#define SDS_AUX_LOAD_GROWTH 3
#define SDS_AUX_LOAD_EMBED 2

typedef struct loadNode {
    struct loadNode *next;
    void *slots[LOAD_FANOUT];
} loadNode;
typedef struct {
    serverDb *db;
    uint64_t hash;
    sds key;
} loadOwner;
static loadNode *load_root, *load_raw_root, *load_nodes, *load_nodes_tail, *load_garbage;
static size_t load_saved;
static int intern_loading;
static size_t load_singletons, load_private_bytes, load_dir_bytes, load_growth;
static size_t load_dir_peak, load_growth_peak, load_filter_peak, load_scratch_peak;
static unsigned char *load_seen;
static char *load_scratch;
static size_t load_scratch_cap;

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
#define intern_index (intern_state.index)
#define prob (intern_state.prob)
#define prob_nsets (intern_state.prob_nsets)
#define prob_count (intern_state.prob_count)
#define prob_victim (intern_state.prob_victim)
#define memo_key (intern_state.memo_key)
#define memo_hash (intern_state.memo_hash)
#define probe_buf (intern_state.probe_buf)
#define probe_len (intern_state.probe_len)
#define st (intern_state.stats)
#define K1 (intern_state.k1)
#define K2 (intern_state.k2)

typedef struct probSlot {
    uint64_t seen; /* First-sighting fingerprint; never supplies bytes. */
    uint64_t hash;
    sds s;
} probSlot;

/* At some class boundaries a two-byte slot fits before the SDS but a full
 * prefix does not. Keep those prefixes in sparse pages. The slot and page
 * remain stable until final release, including IO epoch retirement. */
#define LOAD_HDR_PAGES 64
#define LOAD_HDR_SLOTS 64
typedef struct loadHdrPage {
    internHdr headers[LOAD_HDR_SLOTS];
} loadHdrPage;
static loadHdrPage *load_hdr_pages[LOAD_HDR_PAGES];
static uint64_t load_hdr_slots[LOAD_HDR_PAGES];
static uint64_t load_hdr_space = UINT64_MAX;
static size_t load_hdr_bytes, load_key_holders, load_key_private;

static uint16_t loadHdrSlot(const_sds s) {
    uint16_t slot;
    memcpy(&slot, s - sdsHdrSize(sdsType(s)) - sizeof(slot), sizeof(slot));
    return slot;
}

static inline internHdr *internHdrOf(const_sds s) {
    if (unlikely(sdsGetAuxBit(s, SDS_AUX_LOAD_SLOT))) {
        uint16_t slot = loadHdrSlot(s);
        return &load_hdr_pages[slot / LOAD_HDR_SLOTS]->headers[slot % LOAD_HDR_SLOTS];
    }
    return (internHdr *)((char *)s - sdsHdrSize(sdsType(s)) - sizeof(internHdr));
}

static inline size_t internSize(const_sds s) {
    return internHdrOf(s)->size;
}

/*-----------------------------------------------------------------------------
 * Mixing for the hot cache. The searchable tables use the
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
    .rehash_one_entry = 1,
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
    if (!hotUsed(i) && intern_state.hot_count++ == 0)
        __atomic_store_n(&intern_state.parse_mode, PROTO_REQ_SHARED, __ATOMIC_RELAXED);
    __atomic_store_n(&hot_used[i >> 6], hot_used[i >> 6] | (1ull << (i & 63)), __ATOMIC_RELEASE);
}

static inline void hotForget(sds s) {
    size_t set = hotSet(hotMix(s, sdslen(s)));
    for (size_t i = set; i < set + 2; i++) {
        if (hotUsed(i) && hot[i].s == s) {
            __atomic_store_n(&hot[i].s, (sds)NULL, __ATOMIC_RELAXED);
            __atomic_store_n(&hot_used[i >> 6], hot_used[i >> 6] & ~(1ull << (i & 63)), __ATOMIC_RELAXED);
            if (--intern_state.hot_count == 0) __atomic_store_n(&intern_state.parse_mode, 0, __ATOMIC_RELAXED);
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
 * Probation: a set-associative table of singletons waiting for a second holder.
 *----------------------------------------------------------------------------*/

static inline probSlot *probSet(uint64_t h) {
    return prob + ((h >> 20) & (prob_nsets - 1)) * PROB_WAYS;
}

/* Fingerprints describe writes to the current keyspace. After FLUSHALL an
 * earlier private value is no longer evidence of a resident first copy. */
void internForgetFirstSightings(void) {
    if (!prob) return;
    for (size_t i = 0; i < PROB_SETS * PROB_WAYS; i++) prob[i].seen = 0;
}

static sds probTake(uint64_t h, const char *buf, size_t len) {
    probSlot *set = probSet(h);
    for (int w = 0; w < PROB_WAYS; w++) {
        sds c = set[w].s;
        if (c && set[w].hash == h && sdslen(c) == len && memcmp(c, buf, len) == 0) {
            set[w].s = NULL;
            prob_count--;
            probation_bytes -= internSize(c);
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
    }
    set[w].hash = h;
    set[w].s = s;
    prob_count++;
    probation_bytes += internSize(s);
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
    probation_bytes -= internSize(s);
    probSlot *slot = probFind(s, s);
    if (slot == NULL) return;
    slot->s = NULL;
    prob_count--;
}

static inline size_t allocClass(size_t size) {
#if defined(USE_JEMALLOC)
    return je_nallocx(size, 0);
#else
    /* There is no portable size-class query for a future allocation. */
    return size;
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
    return shareableSize(len) <= priv_size;
}

void internLoadBegin(void) {
    if (!intern_state.enabled) return;
    intern_loading = 1;
    load_dir_peak = load_filter_peak = load_scratch_peak = 0;
    load_growth_peak = load_growth + load_hdr_bytes;
}

void internLoadEnd(void) {
    if (!intern_loading) return;
    intern_loading = 0;
    if (!intern_load_busy) internLoadAbort();
    if (load_nodes) {
        load_nodes_tail->next = load_garbage;
        load_garbage = load_nodes;
    }
    load_root = load_raw_root = load_nodes = load_nodes_tail = NULL;
    load_saved = 0;
    load_singletons = load_private_bytes = load_key_holders = load_key_private = 0;
    zfree(load_seen);
    load_seen = NULL;
}

/*-----------------------------------------------------------------------------
 * Admission.
 *----------------------------------------------------------------------------*/

/* Includes evicted probation singletons and allocations awaiting IO collection.
 * Only freeShareable() frees a shareable allocation. */
static size_t live_allocations;
static bool walkPending(void);
static void createTables(void);

static void freeShareable(sds s) {
    if (sdsGetAuxBit(s, SDS_AUX_LOAD_SLOT)) {
        uint16_t slot = loadHdrSlot(s);
        unsigned page = slot / LOAD_HDR_SLOTS;
        loadHdrPage *p = load_hdr_pages[page];
        load_hdr_slots[page] |= UINT64_C(1) << (slot % LOAD_HDR_SLOTS);
        load_hdr_space |= UINT64_C(1) << page;
        if (load_hdr_slots[page] == UINT64_MAX) {
            load_hdr_pages[page] = NULL;
            load_hdr_bytes -= zmalloc_size(p);
            zfree(p);
        }
        zfree(s - sdsHdrSize(sdsType(s)) - sizeof(slot));
    } else {
        zfree(internHdrOf(s));
    }
    if (--live_allocations == 0 && !intern_state.enabled && !internIdSetLive() && !load_garbage && !walkPending())
        __atomic_store_n(&intern_state.active, 0, __ATOMIC_RELAXED);
}

static sds newShareable(const char *buf, size_t len) {
    char type = sdsReqType(len);
    if (type == SDS_TYPE_5) type = SDS_TYPE_8;
    int hdrlen = sdsHdrSize(type);
    size_t size = sizeof(internHdr) + hdrlen + len + 1;
    char *p = zmalloc(size);
    internHdr *h = (internHdr *)p;
    live_allocations++;
    h->refcount = 1;
    h->size = zmalloc_size(p);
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

/* Capture whether this DB already has owners on its first write after an
 * enable. A cold DB admits immediately. For a populated DB the first costly
 * miss in each group is admitted, with the group shrinking as writes accrue.
 * The deterministic live ramp is independent of resident-walk scheduling. */
#define LIVE_RAMP_FULL 2048
#define LIVE_RAMP_EMPTY UINT_MAX
static void internRampInitDb(serverDb *db) {
    db->intern_generation = intern_state.generation;
    db->intern_ramp_progress = kvstorePopulatedSince(db->keys, intern_state.generation) ? LIVE_RAMP_EMPTY : 0;
    db->intern_misses = 0;
}

bool internAllowLiveMiss(void) {
    if (!intern_state.generation || !server.current_client || intern_loading) return true;
    serverDb *db = server.current_client->db;
    if (!db) return true;
    if (db->intern_generation != intern_state.generation) internRampInitDb(db);
    if (db->intern_ramp_progress >= LIVE_RAMP_FULL) return true;
    unsigned mask = (1u << (3 - db->intern_ramp_progress / 512)) - 1;
    db->intern_ramp_progress += intern_state.ramp_speed;
    return !(db->intern_misses++ & mask);
}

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
    if (!internAllowLiveMiss()) return 0;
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

/* Allocation size of a private copy of a len-byte string made by sdsnewlen(). */
static inline size_t privateSize(size_t len) {
    return sdsHdrSize(sdsReqType(len)) + len + 1;
}

/* Charge a duplicate for the allocation its private SDS would have used.
 * Keep this measurement off the hit path by caching it in the indexed header. */
static size_t privateAllocSize(size_t len) {
    size_t bytes = privateSize(len);
#ifdef USE_JEMALLOC
    return allocClass(bytes);
#else
    void *p = zmalloc(bytes);
    size_t actual = zmalloc_size(p);
    zfree(p);
    return actual;
#endif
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
    ch->where = INTERN_IN_INDEX;
    ch->size = privateAllocSize(len);
    st.refs += ch->refcount;
    st.shared_bytes += internSharedAllocSize(cand);
    st.saved_bytes += (size_t)(ch->refcount - 1) * ch->size;
    st.promotions++;
    hotStore(buf, len, cand);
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

/* The next SDS is odd, so its address needs only 63 bits. Encoding into the
 * fields explicitly also works with big-endian bitfield layout. A detached
 * singleton can keep its old link: only chains reached from load_root are
 * traversed. No SDS flag visible to readers changes during promotion. */
static sds loadNext(sds s) {
    internHdr *hdr = internHdrOf(s);
    uint64_t bits = hdr->refcount | ((uint64_t)hdr->size << 32) | ((uint64_t)(hdr->where & ~INTERN_LOAD_LINK) << 56);
    return bits ? (sds)(uintptr_t)((bits << 1) | 1) : NULL;
}

static void loadSetNext(sds s, sds next) {
    internHdr *hdr = internHdrOf(s);
    uint64_t bits = (uintptr_t)next >> 1;
    hdr->refcount = bits;
    hdr->size = bits >> 32;
    hdr->where = INTERN_LOAD_LINK | (bits >> 56);
}

/* Only the prefix contributes extra bytes on an out-of-line miss. An inline
 * owner starting a separate allocation charges its full usable size. */
static size_t loadGrowth(sds s) {
    size_t base = sdsGetAuxBit(s, SDS_AUX_LOAD_EMBED) ? 0 : allocClass(privateSize(sdslen(s)));
    size_t actual = internSharedAllocSize(s);
    return actual > base ? actual - base : 0;
}

static bool loadCanSpend(size_t bytes) {
    /* Loaded keys include private first sightings. Standalone container
     * admission can instead substantiate the budget with its linked SDSes. */
    size_t budget = LOAD_BOOTSTRAP + min(max(load_singletons, load_key_holders) * 4,
                                         max(load_private_bytes, load_key_private) / 100);
    /* A directory of private owners uses more space per first sighting
     * than intrusive links. Verified savings can finance further entries. */
    if (load_raw_root || load_seen || load_saved) budget = max(budget, LOAD_OWNER_BOOTSTRAP);
    budget += min(load_saved, st.saved_bytes);
    return load_growth + load_hdr_bytes + load_dir_bytes + (load_seen ? LOAD_FILTER_BYTES : 0) + bytes <= budget;
}

void internLoadCountKey(robj *o) {
    if (intern_loading && o->type == OBJ_STRING && sdsEncodedObject(o)) {
        size_t len = sdslen(objectGetVal(o));
        if (len < INTERN_MIN_LEN || len > INTERN_MAX_LEN) return;
        load_key_holders++;
        if (!o->hasembval) load_key_private += allocClass(privateSize(len));
    }
}

static sds loadNewSlotString(const char *buf, size_t len, size_t base) {
    char type = sdsReqType(len);
    if (type == SDS_TYPE_5) type = SDS_TYPE_8;
    size_t bytes = sizeof(uint16_t) + sdsReqSize(len, type);
    if (!load_hdr_space || bytes > base) return NULL;
    char *allocation = ztrymalloc(bytes);
    if (!allocation || zmalloc_size(allocation) > base) {
        zfree(allocation);
        return NULL;
    }
    unsigned page = __builtin_ctzll(load_hdr_space);
    loadHdrPage *p = load_hdr_pages[page];
    if (!p) {
        if (!loadCanSpend(allocClass(sizeof(*p))) || !(p = ztrymalloc(sizeof(*p)))) {
            zfree(allocation);
            return NULL;
        }
        load_hdr_slots[page] = UINT64_MAX;
        load_hdr_pages[page] = p;
        load_hdr_bytes += zmalloc_size(p);
        load_growth_peak = max(load_growth_peak, load_hdr_bytes + load_growth);
    }
    unsigned index = __builtin_ctzll(load_hdr_slots[page]);
    load_hdr_slots[page] &= ~(UINT64_C(1) << index);
    if (!load_hdr_slots[page]) load_hdr_space &= ~(UINT64_C(1) << page);
    uint16_t slot = page * LOAD_HDR_SLOTS + index;
    memcpy(allocation, &slot, sizeof(slot));
    sds s = sdswrite(allocation + sizeof(slot), bytes - sizeof(slot), type, buf, len);
    sdsSetAuxBit(s, SDS_AUX_SHARED, 1);
    sdsSetAuxBit(s, SDS_AUX_LOAD_SLOT, 1);
    live_allocations++;
    return s;
}

static loadNode *loadNewNode(void) {
    if (!loadCanSpend(allocClass(sizeof(loadNode)))) return NULL;
    loadNode *node = ztrycalloc(sizeof(*node));
    if (!node) return NULL;
    node->next = load_nodes;
    if (!load_nodes) load_nodes_tail = node;
    load_nodes = node;
    load_dir_bytes += zmalloc_size(node);
    load_dir_peak = max(load_dir_peak, load_dir_bytes);
    return node;
}

static void loadDrainNode(void) {
    if (!load_garbage) return;
    loadNode *node = load_garbage;
    load_garbage = node->next;
    for (unsigned i = 0; i < LOAD_FANOUT; i++) {
        uintptr_t link = (uintptr_t)node->slots[i];
        if ((link & 3) == LOAD_OWNER_TAG) {
            loadOwner *owner = (void *)(link - LOAD_OWNER_TAG);
            load_dir_bytes -= zmalloc_size(owner);
            zfree(owner);
        }
    }
    load_dir_bytes -= zmalloc_size(node);
    zfree(node);
}

/* Limit the bytes hashed while redistributing one bounded chain. Only the
 * directory uses this hash; equality always checks the full string. */
static uint64_t loadHash(const char *s, size_t len) {
    if (len <= 256) return hashtableGenHashFunction(s, len);
    return mix(hashtableGenHashFunction(s, 128), hashtableGenHashFunction(s + len - 128, 128) ^ len);
}

static void **loadBucket(uint64_t hash, unsigned *shift) {
    loadNode *node = load_root;
    if (!node) return NULL;
    for (*shift = 0;; *shift += 2) {
        void **slot = &node->slots[(hash >> *shift) & (LOAD_FANOUT - 1)];
        if (!*slot || ((uintptr_t)*slot & 1)) return slot;
        node = *slot;
    }
}

static void loadUnlink(void **head, sds prev, sds s) {
    if (prev)
        loadSetNext(prev, loadNext(s));
    else
        *head = loadNext(s);
    load_singletons--;
    load_private_bytes -= allocClass(privateSize(sdslen(s)));
}

static void loadCounted(sds s) {
    *internHdrOf(s) = (internHdr){.refcount = 1, .size = internSharedAllocSize(s)};
}

static void loadDetach(sds s) {
    if (load_root) {
        unsigned shift;
        void **head = loadBucket(loadHash(s, sdslen(s)), &shift);
        sds prev = NULL;
        for (sds c = *head; c; c = loadNext(c)) {
            if (c == s) {
                loadUnlink(head, prev, c);
                break;
            }
            prev = c;
        }
    }
    loadCounted(s);
}

static bool loadSeen(uint64_t h) {
    if (!load_seen) {
        if (!loadCanSpend(LOAD_FILTER_BYTES) || !(load_seen = ztrycalloc(LOAD_FILTER_BYTES))) return false;
        load_filter_peak = zmalloc_size(load_seen);
    }
    bool seen = true;
    for (unsigned i = 0; i < 4; i++, h >>= 16) {
        unsigned bit = h & (LOAD_FILTER_BYTES * 8 - 1);
        unsigned mask = 1u << (bit % 8);
        if (!(load_seen[bit / 8] & mask)) seen = false;
        load_seen[bit / 8] |= mask;
    }
    return seen;
}

/* A tightly sized RAW cannot carry the directory link for free. Remember
 * its key until actual sharing can pay for prefixes. Resolve it afresh on
 * a hit: defrag, replacement and async flush can all detach the old value. */
static sds loadRawCandidate(serverDb *db, robj *owner, const char *buf, size_t len, uint64_t h) {
    if (!load_raw_root && (!owner || !(load_raw_root = loadNewNode()))) return NULL;
    loadNode *node = load_raw_root;
    for (unsigned shift = 0; shift < 64; shift += 2) {
        void **slot = &node->slots[(h >> shift) & (LOAD_FANOUT - 1)];
        uintptr_t link = (uintptr_t)*slot;
        if (!link) {
            if (owner) {
                sds key = objectGetKey(owner);
                size_t keylen = sdslen(key);
                char type = sdsReqType(keylen);
                size_t bytes = sdsReqSize(keylen, type);
                if (!loadCanSpend(sizeof(loadOwner) + bytes)) return NULL;
                loadOwner *entry = ztrymalloc(sizeof(*entry) + bytes);
                if (!entry) return NULL;
                entry->db = db;
                entry->hash = h;
                entry->key = sdswrite((char *)(entry + 1), bytes, type, key, keylen);
                *slot = (void *)((uintptr_t)entry | LOAD_OWNER_TAG);
                load_dir_bytes += zmalloc_size(entry);
                load_dir_peak = max(load_dir_peak, load_dir_bytes);
            }
            return NULL;
        }
        if (!(link & LOAD_OWNER_TAG)) {
            node = *slot;
            continue;
        }
        loadOwner *entry = (void *)(link - LOAD_OWNER_TAG);
        if (entry->hash == h) {
            int index = getKVStoreIndexForKey(entry->key);
            hashtable *ht = kvstoreGetHashtable(entry->db->keys, index);
            void **ref = ht ? hashtableFindRefNoRehash(ht, entry->key) : NULL;
            robj *first = ref ? *ref : NULL;
            if (!first || first == owner || first->type != OBJ_STRING || first->encoding != OBJ_ENCODING_RAW ||
                first->refcount != 1 || bgIteration_isEntryInuse(first)) return NULL;
            sds value = objectGetVal(first);
            if (sdsIsShared(value) || value == buf || sdslen(value) != len || memcmp(value, buf, len)) return NULL;
            sds sh = newShareable(buf, len);
            *slot = NULL;
            load_dir_bytes -= zmalloc_size(entry);
            zfree(entry);
            objectSetVal(first, sh);
            sdsfree(value);
            load_saved += internSize(sh);
            return promoteCand(sh, h, sh, len);
        }
        if (!owner || shift == 62 || !(node = loadNewNode())) return NULL;
        node->slots[(entry->hash >> (shift + 2)) & (LOAD_FANOUT - 1)] = *slot;
        *slot = node;
    }
    return NULL;
}

static sds loadAdmit(const char *buf, size_t len, size_t priv_size, serverDb *db, robj *owner) {
    uint64_t h = hashtableGenHashFunction(buf, len);
    sds found = indexFind(buf, len, h);
    if (found) {
        if (internHdrOf(found)->refcount == INTERN_REFS_MAX) return NULL;
        load_saved += internSize(found);
        return takeIndexed(found, NULL);
    }
    loadDrainNode();
    if (!load_root && !(load_root = loadNewNode())) return NULL;
    uint64_t route = len <= 256 ? h : loadHash(buf, len);
    unsigned shift, count = 0;
    void **head = loadBucket(route, &shift);
    sds prev = NULL;
    for (sds c = *head; c; c = loadNext(c)) {
        if (sdslen(c) == len && !memcmp(c, buf, len)) {
            loadUnlink(head, prev, c);
            loadCounted(c);
            load_saved += internSize(c);
            return promoteCand(c, h, buf, len);
        }
        prev = c;
        count++;
    }
    size_t base = priv_size;
    size_t size = allocClass(shareableSize(len));
    /* On allocators without a size-class query, the input SDS is the
     * reliable measurement. Keeping its owner also covers a tightly sized
     * allocator where no out-of-line first copy has space for the prefix. */
    bool keep_owner = owner && base && size > base && size - base <= sizeof(internHdr);
    bool remember_key = keep_owner && !load_saved;
    if (load_raw_root || remember_key) {
        found = loadRawCandidate(db, remember_key ? owner : NULL, buf, len, h);
        if (found || remember_key) return found;
    }
    if (size > base && !keep_owner && !loadSeen(h)) return NULL;
    if (count >= LOAD_CHAIN_LIMIT) {
        if (shift >= 62) return NULL;
        loadNode *node = loadNewNode();
        if (!node) return NULL;
        shift += 2;
        for (sds c = *head; c;) {
            sds next = loadNext(c);
            void **slot = &node->slots[(loadHash(c, sdslen(c)) >> shift) & (LOAD_FANOUT - 1)];
            loadSetNext(c, *slot);
            *slot = c;
            c = next;
        }
        *head = node;
        head = &node->slots[(route >> shift) & (LOAD_FANOUT - 1)];
    }
    sds sh = size > base ? loadNewSlotString(buf, len, base) : NULL;
    if (!sh) {
        if (size > base && !loadCanSpend(size - base)) return NULL;
        sh = newShareable(buf, len);
    }
    if (!sdsGetAuxBit(sh, SDS_AUX_LOAD_SLOT) && internSharedAllocSize(sh) > base) {
        sdsSetAuxBit(sh, SDS_AUX_LOAD_EMBED, !priv_size);
        size_t extra = loadGrowth(sh);
        if (!loadCanSpend(extra)) {
            sdsfree(sh);
            return NULL;
        }
        sdsSetAuxBit(sh, SDS_AUX_LOAD_GROWTH, 1);
        load_growth += extra;
        load_growth_peak = max(load_growth_peak, load_growth + load_hdr_bytes);
    }
    loadSetNext(sh, *head);
    *head = sh;
    load_singletons++;
    load_private_bytes += allocClass(privateSize(len));
    return sh;
}

static void indexHeld(sds s);

/* A first-sighting slot is weak. Only an equal string in an index can supply
 * bytes. An evicted singleton stays owned by its original holder. */
static sds admitBytes(const char *buf, size_t len, size_t private_size, serverDb *db, robj *owner) {
    if (unlikely(!intern_index)) createTables();
    st.sampled++;
    if (unlikely(intern_loading)) return loadAdmit(buf, len, private_size, db, owner);
    sds found = hotFind(buf, len);
    if (found) {
        if (internHdrOf(found)->refcount >= INTERN_REFS_MAX) return NULL;
        st.hot_hits++;
        return takeIndexed(found, NULL);
    }
    uint64_t h = hashtableGenHashFunction(buf, len);
    found = indexFind(buf, len, h);
    if (found) {
        if (internHdrOf(found)->refcount >= INTERN_REFS_MAX) return NULL;
        hotStore(buf, len, found);
        return takeIndexed(found, NULL);
    }
    found = promote(h, buf, len);
    if (found) return found;

    /* Budget the outstanding weak allocations, including evicted pointers
     * still owned by the dataset. Unique inputs beyond the budget retain
     * ordinary SDS ownership and can be freed directly by lazyfree. */
    probSlot *slot = &prob[h & (PROB_SETS * PROB_WAYS - 1)];
    bool repeated = slot->seen == h;
    slot->seen = h;
    /* A bounded first sighting can pay for its prefix when sharing a pair
     * will recover the cost. Check the actual allocation against both limits. */
    bool seed = private_size && probation_bytes + shareableSize(len) <= PROB_BYTES_MAX;
    if (!seed && !repeated) {
        private_first_sightings++;
        return NULL;
    }
    if (!internAllowLiveMiss()) return NULL;
    sds sh = newShareable(buf, len);
    size_t size = internSize(sh);
    if (!seed || probation_bytes + size > PROB_BYTES_MAX || size / 2 >= private_size) {
        if (!repeated) {
            freeShareable(sh);
            private_first_sightings++;
            return NULL;
        }
        indexHeld(sh);
        return sh;
    }
    probInsert(h, sh);
    return sh;
}

static bool eligible(size_t len) {
    return len >= INTERN_MIN_LEN && len <= (intern_loading ? INTERN_MAX_LEN : 4096);
}

sds internAdmitSlow(sds s) {
    if (!intern_state.enabled || !eligible(sdslen(s))) return s;
    sds sh = admitBytes(s, sdslen(s), zmalloc_size(sdsAllocPtr(s)), NULL, NULL);
    if (!sh) return s;
    sdsfree(s);
    return sh;
}

static sds internAdmitBufSlow(const char *buf, size_t len);

/* RDB reads may process events. Only the current reader owns the buffer. */
int intern_load_busy;

char *internLoadScratch(size_t len) {
    serverAssert(!intern_load_busy && len <= INTERN_LOAD_MAX);
    if (len > load_scratch_cap) {
        size_t usable;
        /* The previous reader released its bytes. Drop them before growing
         * so even the transitory allocation stays within INTERN_LOAD_MAX. */
        zfree(load_scratch);
        load_scratch_cap = 0;
        load_scratch = ztrymalloc_usable(len, &usable);
        if (!load_scratch) return NULL;
        load_scratch_cap = usable;
        load_scratch_peak = max(load_scratch_peak, usable);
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
    return internLoadReady(len) && shareableFits(len, allocClass(privateSize(len))) && (sds || !stringObjectWouldEmbed(len));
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
    if (!intern_state.enabled || !eligible(len)) return sdsnewlen(buf, len);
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
    }
    h->where = 0;
    memo_key = s;
    memo_hash = hash;
    int added = hashtableAdd(intern_index, s);
    memo_key = NULL;
    /* An equal copy is already indexed; this one stays outside. */
    if (!added) return;
    h->where = INTERN_IN_INDEX;
    h->size = privateAllocSize(len);
    st.refs += h->refcount;
    st.shared_bytes += internSharedAllocSize(s);
    st.saved_bytes += (size_t)(h->refcount - 1) * h->size;
    st.promotions++;
    hotStore(s, len, s);
}

__attribute__((noinline, cold)) sds internDupSds(const_sds s) {
    if (!intern_state.enabled || !intern_is_main) return sdsdup(s);
    if (sdsIsShared(s)) {
        internHdr *h = internHdrOf(s);
        if (h->where & INTERN_LOAD_LINK) loadDetach((sds)s);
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
    return internNewFrom(s, sdslen(s));
}

/*-----------------------------------------------------------------------------
 * Hooks called from hot command paths once their inline test passes. They are
 * cold and never inlined, so the callers keep the code they have without
 * interning and the interning code is placed away from them.
 *----------------------------------------------------------------------------*/

__attribute__((noinline, cold)) sds internOffer(sds s) {
    if (!s || sdsIsShared(s)) return s;
    return internAdmitSlow(s);
}

/* An inline hash value costs no separate SDS allocation until a verified
 * hit or a repeated fingerprint justifies storing an external pointer. */
sds internOfferInline(sds value) {
    if (sdsIsShared(value) || !eligible(sdslen(value))) return value;
    sds shared = admitBytes(value, sdslen(value), 0, NULL, NULL);
    if (!shared) return value;
    sdsfree(value);
    return shared;
}

/* Only exclusive RAW owners can replace an SDS in place. The caller installs
 * a new keyed object when an embedded value gains an external owner. */
sds internOfferStoredString(serverDb *db, robj *val) {
    if (val->type != OBJ_STRING || val->refcount != 1 || !sdsEncodedObject(val)) return NULL;
    sds s = objectGetVal(val);
    if (sdsIsShared(s) || !eligible(sdslen(s))) return NULL;
    size_t size = val->hasembval ? 0 : zmalloc_size(sdsAllocPtr(s));
    sds sh = admitBytes(s, sdslen(s), size, db, val);
    if (sh && !val->hasembval) {
        objectSetVal(val, sh);
        sdsfree(s);
        return NULL;
    }
    return sh;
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
    if (!intern_state.enabled || !eligible(len)) return sdsnewlen(buf, len);
#ifndef USE_JEMALLOC
    /* Measure the actual private allocation when the loader cannot query its
     * size in advance. The returned SDS remains the owner's copy on a miss. */
    if (intern_loading) return internAdmitSlow(sdsnewlen(buf, len));
#endif
    sds sh = admitBytes(buf, len, allocClass(privateSize(len)), NULL, NULL);
    return sh ? sh : sdsnewlen(buf, len);
}

/*-----------------------------------------------------------------------------
 * Release.
 *----------------------------------------------------------------------------*/

static uint64_t reads_inflight;
static void retire(sds s);

static void releaseOnMain(sds s, uint32_t n) {
    internHdr *h = internHdrOf(s);
    if (load_garbage) loadDrainNode();
    if (h->where & INTERN_LOAD_LINK) loadDetach(s);
    serverAssert(h->refcount >= n);
    if (h->where == INTERN_IN_INDEX) {
        size_t sz = internSize(s);
        uint32_t left = h->refcount - n;
        st.refs -= n;
        st.saved_bytes -= (size_t)(h->refcount - 1) * sz - (left ? (size_t)(left - 1) * sz : 0);
        if (left == 0) st.shared_bytes -= internSharedAllocSize(s);
    }
    if (h->where == INTERN_SHORT_SYMBOL) symbol_refs -= n;
    h->refcount -= n;
    if (h->refcount) return;
    if (h->where == INTERN_SHORT_SYMBOL) symbolForget(s);
    if (h->where == INTERN_IN_INDEX) {
        hotForget(s);
        uint64_t hash = hashtableGenHashFunction(s, sdslen(s));
        memo_key = s;
        memo_hash = hash;
        serverAssert(hashtableDelete(intern_index, s));
        memo_key = NULL;
        /* An IO thread may have read it from the hot cache. */
        if (reads_inflight) {
            retire(s);
            return;
        }
    } else if (h->where == INTERN_IN_PROBATION) {
        probRemove(s);

    } else if (h->where == INTERN_RETIRED) {
        return; /* freed by internEpochTick() */
    }
    if (sdsGetAuxBit(s, SDS_AUX_LOAD_GROWTH)) load_growth -= loadGrowth(s);
    freeShareable(s);
}

/* Releases made off the main thread are counted per string in a thread-local map
 * and published in bounded messages. The main thread pops all messages and applies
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
    deferMsg *msg = NULL;
    for (size_t i = 0; i < m->cap; i++) {
        if (!m->tab[i].s) continue;
        if (!msg) {
            msg = zmalloc(sizeof(deferMsg) + min(m->used, (size_t)DEFER_RUN_MAX) * sizeof(deferEntry));
            msg->count = 0;
        }
        msg->e[msg->count++] = m->tab[i];
        if (--m->used == 0 || msg->count == DEFER_RUN_MAX) {
            deferPush(msg);
            msg = NULL;
        }
    }
    zfree(m->tab);
    m->tab = NULL;
    m->cap = 0;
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
#define INTERN_DRAIN_SLICE 64
static deferMsg *drain_msg;
static size_t drain_pos;

size_t internDrainDeferred(void) {
    if (drain_msg == NULL) {
        if (atomic_load_explicit(&defer_head, memory_order_relaxed) == NULL) return 0;
        drain_msg = atomic_exchange_explicit(&defer_head, NULL, memory_order_acquire);
        drain_pos = 0;
    }
    size_t applied = 0, budget = INTERN_DRAIN_SLICE;
    while (drain_msg != NULL && budget > 0 && !internSliceExpired()) {
        deferMsg *msg = drain_msg;
        for (; drain_pos < msg->count && budget > 0 && !internSliceExpired(); drain_pos++, budget--) {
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

static bool retiredReady(void);

/* Elapsed time controls scheduling only. A cursor advances in the same order
 * at every speed. Credit is in thousandths of a microsecond, including debt
 * and fractions earned between busy event-loop turns. */
#define WALK_SLICE_US 200
#define WALK_MIN_US 24
static struct {
    bool running, reset, again, on_enable;
    int db, slot;
    hashtableWalk keys, members;
    hashtablePosition key_position;
    uintptr_t owner;
    unsigned encoding;
    int64_t credit;
    monotime start, last, due;
    unsigned rate;
    size_t units, passes, keys_visited;
    uint64_t wall_us, cpu_us, max_us, max_cpu_us, max_unit_us;
    const char *max_unit;
} walk;
/* Only one mixed owner is visited at a time. An empty source no longer
 * participates in user operations and outlives cancellation of its walk. */
static hashtable *walk_reclaim;
static size_t walk_reclaim_index;
static _Atomic bool walk_free_pending;

void internWalkReclaimTable(hashtable *ht) {
    serverAssert(!walk_reclaim && !hashtableSize(ht));
    walk_reclaim = ht;
    walk_reclaim_index = 0;
}

static void walkFreeTable(void *args[]) {
    hashtableRelease(args[0]);
    atomic_store_explicit(&walk_free_pending, false, memory_order_release);
}

static bool walkReclaimStep(void) {
    if (hashtablePruneEmptyStep(walk_reclaim, &walk_reclaim_index)) return true;
    if (hashtableBuckets(walk_reclaim) > 8192 / HASHTABLE_BUCKET_SIZE) {
        /* Page reclamation can block inside the kernel even for a single
         * madvise. Hand over only the empty native set's backing arrays.
         * Limit the outstanding asynchronous disposal to one table. */
        if (atomic_load_explicit(&walk_free_pending, memory_order_acquire)) return false;
        atomic_store_explicit(&walk_free_pending, true, memory_order_relaxed);
        bioCreateLazyFreeJob(walkFreeTable, 1, walk_reclaim);
    } else {
        hashtableRelease(walk_reclaim);
    }
    walk_reclaim = NULL;
    return true;
}

__attribute__((noinline, cold)) int internDrainPending(void) {
    return (walk_reclaim && !walk.running) || load_garbage || internIdSetPending() || retiredReady() || drain_msg != NULL || atomic_load_explicit(&defer_head, memory_order_relaxed) != NULL;
}

static bool walkPending(void) {
    return walk.running || walk.reset || walk_reclaim;
}
static bool walk_timer;
static monotime slice_deadline;

bool internSliceExpired(void) {
    return slice_deadline && getMonotonicUs() >= slice_deadline;
}

int64_t internWalkCredit(int64_t credit, uint64_t elapsed, unsigned rate) {
    return min((int64_t)max(WALK_SLICE_US, rate * 2u) * 1000, credit + (int64_t)min(elapsed, UINT64_C(1000000)) * rate);
}

static uint64_t walkCpuTime(void) {
#ifdef CLOCK_THREAD_CPUTIME_ID
    struct timespec ts;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) == 0) return (uint64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
#endif
    return getMonotonicUs();
}

static void walkDropKey(void) {
    walk.owner = 0;
    walk.members = (hashtableWalk){0};
}

static void walkRestart(void) {
    walkDropKey();
    internPackWalkCancel();
    internIdSetWalkCancel();
    walk.keys = (hashtableWalk){0};
    walk.slot = walk.db = 0;
}

void internWalkKeyspaceChanged(void) {
    if (walk.running) {
        walk.again = true;
        walk.on_enable = false;
    }
}

/* Only publish intent in a configuration setter. Cursor cleanup and initial
 * inspection of sparse DBs take place on the next event-loop turn. */
int internApplyConverge(const char **err) {
    UNUSED(err);
    if (!server.el || !server.db) return 1;
    walk.running = intern_state.enabled && intern_state.converge;
    walk.reset = true;
    walk.on_enable = false;
    __atomic_store_n(&intern_state.active, 1, __ATOMIC_RELAXED);
    return 1;
}

/* Arm a wakeup while idle. Busy loops earn the same credit without waiting
 * for the timer. The timer performs no conversions. */
static long long walkWake(aeEventLoop *el, long long id, void *arg) {
    UNUSED(el);
    UNUSED(id);
    UNUSED(arg);
    if (!walk.running) {
        walk_timer = false;
        return AE_NOMORE;
    }
    if (walk.credit >= WALK_MIN_US * 1000) return 0; /* Consume earned credit on a fresh event-loop turn. */
    return max(1, WALK_SLICE_US / (4 * intern_state.ramp_speed));
}

static monotime walkUnitEnd(monotime begin, const char *unit) {
    monotime now = getMonotonicUs();
    if (now - begin > walk.max_unit_us) {
        walk.max_unit_us = now - begin;
        walk.max_unit = unit;
    }
    return now;
}

static int walkOwner(serverDb *db, void **ref, monotime deadline, const char **unit) {
    robj *o = *ref;
    if (o->refcount != 1) return false;
    if (o->type == OBJ_STRING) {
        *unit = "string";
        dbInternResidentString(db, ref);
        return false;
    }
    if (o->type != OBJ_SET && o->type != OBJ_HASH) return false;
    if (o->encoding == OBJ_ENCODING_LISTPACK) {
        *unit = "listpack";
        return internPackWalk(o, deadline, &walk.units);
    }
    if (o->encoding == OBJ_ENCODING_INTERNPARTS) {
        *unit = "partition";
        return internPartsStep(o);
    }
    if (o->type == OBJ_SET) {
        *unit = "set";
        if (o->encoding == OBJ_ENCODING_HASHTABLE) internSetWrap(o);
        return o->encoding == OBJ_ENCODING_INTERNSET ? internIdSetWalk(o, &walk.members) : 0;
    }
    if (o->encoding == OBJ_ENCODING_HASHTABLE) {
        *unit = "hash";
        void **field;
        if (!hashtableWalkStep(objectGetVal(o), &walk.members, &field, NULL)) return false;
        if (field) {
            internHashAllowSymbols(objectGetVal(o));
            *field = entryInternResident(*field);
        }
        return true;
    }
    return false;
}

static void walkSlice(monotime deadline) {
    serverDb *db = NULL;
    void **ref = NULL;
    if (walk.owner) {
        db = server.db[walk.db];
        hashtable *keys = db ? kvstoreGetHashtable(db->keys, walk.slot) : NULL;
        ref = hashtableWalkCurrent(keys, &walk.keys, &walk.key_position);
        if (!ref || (uintptr_t)*ref != walk.owner || ((robj *)*ref)->encoding != walk.encoding) {
            internPackWalkCancel();
            walkDropKey();
            ref = NULL;
            walk.again = true;
        }
    }
    const char *unit = "key";
    for (monotime now = getMonotonicUs(); now < deadline; now = walkUnitEnd(now, unit)) {
        walk.units++;
        unit = "key";
        if (walk_reclaim) {
            unit = "reclaim";
            if (!walkReclaimStep()) break;
            continue;
        }
        if (!ref) {
            if (walk.db >= server.dbnum) {
                walk.passes++;
                walkRestart();
                walk.running = walk.again;
                walk.again = false;
                return;
            }
            db = server.db[walk.db];
            /* No pre-enable owners remain if the first populated slot in this
             * keyspace dates from this generation. Explicit requests visit it. */
            if (!db || (walk.on_enable && kvstorePopulatedSince(db->keys, intern_state.generation)) ||
                walk.slot >= kvstoreNumHashtables(db->keys)) {
                walk.db++;
                walk.slot = 0;
                continue;
            }
            hashtable *keys = kvstoreGetHashtable(db->keys, walk.slot);
            if (!hashtableWalkStep(keys, &walk.keys, &ref, &walk.key_position)) {
                walk.slot++;
                walk.keys = (hashtableWalk){0};
                continue;
            }
            if (!ref) continue;
            walk.keys_visited++;
            if (((robj *)*ref)->type == OBJ_STRING && sdslen(objectGetKey(*ref)) > 4096) {
                ref = NULL;
                continue;
            }
        }
        int result = walkOwner(db, ref, deadline, &unit);
        if (result < 0) break;
        if (!result) {
            walkDropKey();
            ref = NULL;
        }
    }
    if (ref) {
        robj *o = *ref;
        walk.owner = (uintptr_t)o;
        walk.encoding = o->encoding;
    }
}

static void walkTick(monotime now) {
    if (walk.reset) {
        walkRestart();
        walk.reset = walk.again = false;
        walk.start = walk.last = now;
        walk.credit = 0;
        walk.due = now;
        walk.rate = 0;
        walk.units = walk.keys_visited = walk.passes = 0;
        walk.wall_us = walk.cpu_us = walk.max_us = walk.max_cpu_us = 0;
        walk.max_unit_us = 0;
        walk.max_unit = NULL;
    }
    if (!walk.running) return;
    if (server.loading || server.in_fork_child || bgIteration_iterationActive()) {
        walk.credit = 0;
        walk.last = now;
        walk.rate = 0;
        walk.due = now + 1000;
        return;
    }
    if (!walk_timer) {
        walk_timer = aeCreateTimeEvent(server.el, 1, walkWake, NULL, NULL) != AE_ERR;
    }
    unsigned rate = intern_state.ramp_speed * 4;
    if (rate > 45 && getInstantaneousMetric(STATS_METRIC_COMMAND) >= 1000) rate = 45;
    /* Reach the configured duty over the first half second. */
    rate = max(1u, (unsigned)(rate * min(now - walk.start + 62500, UINT64_C(500000)) / 500000));
    walk.rate = rate;
    walk.credit = internWalkCredit(walk.credit, now - walk.last, rate);
    walk.last = now;
    if (walk.credit < WALK_MIN_US * 1000) return;
    monotime begin = getMonotonicUs();
    monotime end = min(slice_deadline, begin + walk.credit / 1000);
    if (begin >= end) return;
    walkSlice(end);
}

__attribute__((noinline, cold)) int internBeforeSleep(void) {
    monotime now = getMonotonicUs();
    /* Readers keep their epoch until collected. Advancing it and draining
     * releases on a scheduled turn keeps them safe without charging a
     * scheduler visit to every IO poll and exhausting the walk's credit. */
    if (walk.running && !walk.reset && now < walk.due) return internDrainPending();
    bool measuring = walk.running || walk.reset || internDrainPending();
    uint64_t cpu_start = measuring ? walkCpuTime() : 0;
    slice_deadline = now + WALK_SLICE_US;
    loadDrainNode();
    internIdSetDrain();
    internDrainDeferred();
    if (!internSliceExpired()) internEpochTick();
    if (measuring) {
        walkUnitEnd(now, "maintenance");
        while (!walk.running && walk_reclaim && !internSliceExpired() && walkReclaimStep()) {
        }
        walkTick(now);
        uint64_t cpu = walkCpuTime() - cpu_start;
        uint64_t elapsed = getMonotonicUs() - now;
        if (walk.running && walk.rate) {
            walk.credit -= (int64_t)cpu * 1000;
            int64_t needed = max(INT64_C(0), WALK_MIN_US * 1000 - walk.credit);
            walk.due = now + (needed + walk.rate - 1) / walk.rate;
        }
        walk.cpu_us += cpu;
        walk.wall_us += elapsed;
        walk.max_cpu_us = max(walk.max_cpu_us, cpu);
        walk.max_us = max(walk.max_us, elapsed);
    }
    slice_deadline = 0;
    if (!intern_state.enabled && !live_allocations && !internIdSetLive() && !load_garbage && !walkPending())
        __atomic_store_n(&intern_state.active, 0, __ATOMIC_RELAXED);
    return internDrainPending();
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

/* The parser can consume verified hot hits. The store handles misses once
 * it knows the final bytes, owner and encoding. */
static robj *parseArgIO(internPending **pp, const char *buf, size_t len) {
    if (len < INTERN_MIN_LEN || len > INTERN_MAX_LEN) return NULL;
    uint64_t m = hotMix(buf, len);
    size_t set = hotSet(m);
    /* A stale bit only misses a share or reads an empty slot. */
    uint64_t used = __atomic_load_n(&hot_used[set >> 6], __ATOMIC_ACQUIRE) >> (set & 63);
    if ((used & 3) == 0) return NULL;
    for (size_t i = set; i < set + 2; i++) {
        if (!(used & (1u << (i - set)))) continue;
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

bool internBulkCommand(robj *command) {
    const_sds name = objectGetVal(command);
    if (intern_is_main && intern_load_ready) return name[0] != 'z' && name[0] != 'Z';
    return internIOShares(name, sdslen(name));
}

__attribute__((noinline, cold)) robj *internParseBulk(client *c, int *flags) {
    const char *buf = c->querybuf + c->qb_pos;
    size_t len = c->bulklen;
    robj *arg = stringObjectWouldEmbed(len) ? NULL : internParseArg(c, buf, len);
    if (!arg) return createStringObject(buf, len);
    *flags |= READ_FLAGS_SHARED_ARGS;
    return arg;
}

__attribute__((noinline, cold)) void internParseInlineArgs(client *c, sds *argv, int argc) {
    for (c->argc = 0; c->argc < argc; c->argc++) {
        sds s = sdsRemoveFreeSpace(argv[c->argc], 1);
        size_t len = sdslen(s);
        c->argv_len_sum += len;
        robj *arg = c->argc && !stringObjectWouldEmbed(len) ? internParseArg(c, s, len) : NULL;
        if (arg) {
            c->read_flags |= READ_FLAGS_SHARED_ARGS;
            sdsfree(s);
        } else {
            arg = createObject(OBJ_STRING, s);
        }
        c->argv[c->argc] = arg;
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
    if (!intern_state.enabled || h->refcount >= INTERN_REFS_MAX) {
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

/* Retirement epochs are monotone. Appending and collecting a bounded block
 * avoids moving the outstanding reader backlog on the event loop. */
#define RETIRE_BLOCK 32
typedef struct retireBlock {
    struct retireBlock *next;
    unsigned first, end;
    retiredString items[RETIRE_BLOCK];
} retireBlock;
static retireBlock *retired_head, *retired_tail;

static bool retiredReady(void) {
    return retired_head && (!reads_inflight || retired_head->items[retired_head->first].epoch < read_oldest);
}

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
    if (!retired_tail || retired_tail->end == RETIRE_BLOCK) {
        retireBlock *block = zcalloc(sizeof(*block));
        if (retired_tail)
            retired_tail->next = block;
        else
            retired_head = block;
        retired_tail = block;
    }
    internHdrOf(s)->where = INTERN_RETIRED;
    retired_tail->items[retired_tail->end++] = (retiredString){s, read_epoch};
}

void internEpochTick(void) {
    if (!internSliceExpired() && intern_state.enabled && intern_index && hashtableIsRehashing(intern_index)) hashtableRehashOneBucket(intern_index);
    while (read_oldest < read_epoch && read_inflight[read_oldest % READ_EPOCHS] == 0) read_oldest++;
    if (read_inflight[(read_epoch + 1) % READ_EPOCHS] == 0) {
        read_epoch++;
        if (reads_inflight == 0) read_oldest = read_epoch;
    }
    for (unsigned i = 0; i < RETIRE_BLOCK && retiredReady() && !internSliceExpired(); i++) {
        retireBlock *b = retired_head;
        internHdr *h = internHdrOf(b->items[b->first++].s);
        if (h->refcount == 0) {
            sds s = b->items[b->first - 1].s;
            if (sdsGetAuxBit(s, SDS_AUX_LOAD_GROWTH)) load_growth -= loadGrowth(s);
            freeShareable(s);
        } else
            h->where = 0;
        if (b->first == b->end) {
            retired_head = b->next;
            if (!retired_head) retired_tail = NULL;
            zfree(b);
        }
    }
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
    if (sdsGetAuxBit(s, SDS_AUX_LOAD_SLOT)) return NULL;
    internHdr *h = internHdrOf(s);
    if (h->where & INTERN_LOAD_LINK) {
        /* Active chains retain their pointers. After teardown the stale link
         * can be discarded without looking up its successor. */
        if (load_root) return NULL;
        loadCounted(s);
    }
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
        size_t set = hotSet(hotMix(ns, sdslen(ns)));
        for (size_t i = set; i < set + 2; i++) {
            if (hot[i].s == s) __atomic_store_n(&hot[i].s, ns, __ATOMIC_RELEASE);
        }
    } else if (where == INTERN_IN_PROBATION) {
        /* The old copy is freed; hash the moved one. */
        probSlot *slot = probFind(ns, s);
        if (slot) slot->s = ns;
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

/* Makes the index and the probation table. They are kept when
 * interning is turned off, since the strings shared so far are still in them. */
static void createTables(void) {
    intern_index = hashtableCreate(&internIndexType);
    prob_nsets = PROB_SETS;
    prob = zcalloc(prob_nsets * PROB_WAYS * sizeof(probSlot));
}

/* Enable admission and scratch-buffer loading. */
static void startInterning(void) {
    __atomic_store_n(&intern_state.active, 1, __ATOMIC_RELAXED);
    intern_state.enabled = 1;
    intern_load_ready = 1;
}

/* Empties the hot cache. An IO thread may be reading it: a string it already
 * took from a slot stays allocated until its read is collected (see retire()). */
static void hotClear(void) {
    for (size_t w = 0; w < INTERN_HOT_SLOTS / 64; w++) __atomic_store_n(&hot_used[w], 0, __ATOMIC_RELEASE);
    intern_state.hot_count = 0;
    __atomic_store_n(&intern_state.parse_mode, 0, __ATOMIC_RELAXED);
}

void internInit(void) {
    if (!getMonotonicUs) monotonicInit();
    uint8_t *seed = hashtableGetHashFunctionSeed();
    uint64_t x;
    memcpy(&x, seed, sizeof(x));
    K1 = nextSecret(&x);
    K2 = nextSecret(&x);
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
        intern_state.generation = kvstoreAdvanceGeneration();
        startInterning();
    } else {
        /* Nothing is admitted or shared from now on. With the hot cache empty,
         * parsing shares no argument and later reads need no epoch. */
        intern_state.enabled = 0;
        intern_load_ready = 0;
        hotClear();
        zfree(symbol_names);
        zfree(symbol_values);
        symbol_names = symbol_values = NULL;
        if (!live_allocations && !internIdSetLive() && !load_garbage && !walkPending()) __atomic_store_n(&intern_state.active, 0, __ATOMIC_RELAXED);
    }
    internApplyConverge(NULL);
    walk.on_enable = enabled;
}

int internApplyConfig(const char **err) {
    UNUSED(err);
    internSetEnabled(intern_state.config_enabled);
    return 1;
}

/* Replacing the keyed allocation releases the space used by an embedded
 * first copy. Keep the DB and expiry tables pointing to the same owner. */
static void dbInternStringAt(serverDb *db, robj **valref, void **location) {
    robj *old = *valref;
    /* A queued command may have parsed a hot hit before CONFIG disabled
     * sharing. Its new database owner must receive private bytes. */
    if (!intern_state.enabled) {
        if (old->type == OBJ_STRING && old->encoding == OBJ_ENCODING_RAW && sdsIsShared(objectGetVal(old)))
            internUnshareStringObject(old);
        return;
    }
    sds name = objectGetKey(old);
    void **expiry = NULL;
    if (location && objectGetExpire(old) != EXPIRY_NONE) {
        int slot = getKVStoreIndexForKey(name);
        expiry = hashtableFindRefNoRehash(kvstoreGetHashtable(db->expires, slot), name);
        if (!expiry) return; /* An unusually long chain can keep its private owner. */
        serverAssert(*expiry == old);
    }
    sds shared = internOfferStoredString(db, old);
    if (!shared) return;
    robj *val = createObject(OBJ_STRING, shared);
    val = objectSetKeyAndExpire(val, objectGetKey(old), objectGetExpire(old));
    objectSetLRU(val, objectGetLRU(old));
    objectCopyMetadata(val, old);
    bgIteration_updateDbEntryPtr(old, val);
    int slot = getKVStoreIndexForKey(name);
    void **ref = location ? location : kvstoreHashtableFindRef(db->keys, slot, name);
    serverAssert(ref && *ref == old);
    *ref = val;
    if (objectGetExpire(old) != EXPIRY_NONE) {
        ref = location ? expiry : kvstoreHashtableFindRef(db->expires, slot, name);
        serverAssert(ref && *ref == old);
        *ref = val;
    }
    *valref = val;
    decrRefCount(old);
}

__attribute__((noinline, cold)) void dbInternStoredString(serverDb *db, robj **valref) {
    dbInternStringAt(db, valref, NULL);
}

void dbInternResidentString(serverDb *db, void **location) {
    robj *val = *location;
    dbInternStringAt(db, &val, location);
}

void internUnshareStringObject(robj *o) {
    sds s = objectGetVal(o);
    objectSetVal(o, sdsdup(s));
    sdsfree(s);
}

size_t internSharedAllocSize(const_sds s) {
    if (sdsGetAuxBit(s, SDS_AUX_LOAD_SLOT))
        return zmalloc_size((char *)s - sdsHdrSize(sdsType(s)) - sizeof(uint16_t)) + sizeof(internHdr);
    return zmalloc_size(internHdrOf(s));
}

uint32_t internSharedRefcount(const_sds s) {
    return (internHdrOf(s)->where & INTERN_LOAD_LINK) ? 1 : internHdrOf(s)->refcount;
}

void internGetInfo(internInfo *info) {
    /* The tables do not exist until interning is first turned on. */
    info->shared = intern_index ? hashtableSize(intern_index) : 0;
    info->singletons = prob_count + load_singletons;
    info->refs = st.refs;
    info->shared_bytes = st.shared_bytes;
    info->table_bytes = symbol_bucket_bytes;
    if (symbol_names) info->table_bytes += zmalloc_size(symbol_names);
    if (symbol_values) info->table_bytes += zmalloc_size(symbol_values);
    size_t index_bytes = intern_index ? hashtableMemUsage(intern_index) : 0;
    size_t load_tables = load_hdr_bytes + load_dir_bytes + (load_seen ? zmalloc_size(load_seen) : 0);
    info->table_bytes += index_bytes + load_tables;
    if (prob) info->table_bytes += prob_nsets * PROB_WAYS * sizeof(probSlot);
    /* The duplicate holders avoid full private allocations. The index, load
     * directory and any growing prefixes spend part of those savings. */
    size_t overhead = index_bytes + load_tables + load_growth;
    info->saved_bytes = st.saved_bytes - min(st.saved_bytes, overhead);
    info->hits = st.hits;
    info->hot_hits = st.hot_hits;
    info->promotions = st.promotions;
    info->sampled = st.sampled;
    info->deferred = st.deferred;
    info->level = 0;
    info->sel_level = 0;
    internIdSetStats(info);
}

sds internCatInfo(sds info) {
    internInfo ii;
    internGetInfo(&ii);
    info = sdscatprintf(info, "intern_converge_unit_max_us:%llu\r\nintern_converge_unit_max_kind:%s\r\n",
                        (unsigned long long)walk.max_unit_us, walk.max_unit ? walk.max_unit : "none");
    info = sdscatprintf(info, "intern_converge_running:%d\r\nintern_converge_passes:%zu\r\nintern_converge_keys:%zu\r\nintern_converge_units:%zu\r\nintern_converge_cpu_us:%llu\r\nintern_converge_wall_us:%llu\r\nintern_converge_step_max_us:%llu\r\nintern_converge_cpu_max_us:%llu\r\n", walk.running, walk.passes, walk.keys_visited, walk.units, (unsigned long long)walk.cpu_us, (unsigned long long)walk.wall_us, (unsigned long long)walk.max_us, (unsigned long long)walk.max_cpu_us);
    info = internIdSetInfo(info);
    info = sdscatprintf(info, "intern_load_directory_bytes:%zu\r\nintern_load_directory_peak:%zu\r\nintern_load_growth_peak:%zu\r\nintern_load_filter_peak:%zu\r\nintern_load_scratch_peak:%zu\r\n", load_dir_bytes, load_dir_peak, load_growth_peak, load_filter_peak, load_scratch_peak);
    info = sdscatprintf(info, "intern_weak_bytes:%zu\r\nintern_private_first_sightings:%zu\r\n", probation_bytes, private_first_sightings);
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
