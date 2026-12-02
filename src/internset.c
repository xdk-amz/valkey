/* Copyright Valkey Contributors. SPDX-License-Identifier: BSD-3-Clause */
#include "internset.h"
#include "intern.h"
#include "bio.h"
#include <stdatomic.h>
#include "mt19937-64.h"
#include "intset.h"
#include "endianconv.h"

/* A member ID names a slot in a 4 KiB page. All slots on a page have the
 * same length, so a literal needs only a reference count and its bytes.
 * Signed decimals which round-trip use eight bytes (including INT64_MIN).
 * Page addresses and slot offsets stay stable across hash bucket splits. */
#define PAGE_BYTES 4096
#define SLOT_BITS 9
#define GROUP_BITS 8
#define GROUP_SIZE (1u << GROUP_BITS)
#define GROUP_COUNT (1u << (32 - GROUP_BITS - SLOT_BITS))
#define NUMERIC (INTERN_MEMBER_MAX + 1)
#define NO_SLOT UINT16_MAX

typedef struct memberPage {
    struct memberPage *next, *prev;
    uint32_t number;
    uint16_t used, allocated, free_slot, capacity;
    uint8_t kind, stride;
    uint32_t data[];
} memberPage;

typedef struct pageGroup {
    struct pageGroup *next, *prev;
    uint16_t number, used, allocated, free_slot;
    union {
        memberPage *page;
        uint16_t next;
    } slots[GROUP_SIZE];
} pageGroup;

/* A resident insertion may split a leaf in each of the two indexes. Reserve
 * the allocations on BIO: even a small malloc on main can fault in allocator
 * metadata. A foreground insertion continues to use the ordinary allocator.
 * The worker only owns unpublished buffers and detached allocations. */
static const size_t walk_sizes[] = {32, 48, 64, 96, 128, 160, 192, 256, 320, 384, sizeof(pageGroup), PAGE_BYTES};
#define WALK_BINS (sizeof(walk_sizes) / sizeof(walk_sizes[0]))
enum {
    POOL_EMPTY,
    POOL_READY,
    POOL_FILLING,
    POOL_CLEARING
};
static struct {
    void *slots[WALK_BINS][8];
    uint8_t count[WALK_BINS];
    void *retired[64];
    unsigned num_retired;
    bool refill;
    _Atomic int state;
} walk_pool;
static bool using_pool;

static void serviceWalkPool(void *args[]) {
    bool clear = args[0] != NULL;
    while (walk_pool.num_retired) zfree(walk_pool.retired[--walk_pool.num_retired]);
    for (unsigned i = 0; i < WALK_BINS; i++) {
        unsigned count = walk_pool.count[i];
        if (clear) {
            while (count) zfree(walk_pool.slots[i][--count]);
        } else {
            unsigned capacity = i + 2 < WALK_BINS ? 8 : 1;
            while (count < capacity) {
                volatile unsigned char *p = zmalloc(walk_sizes[i]);
                p[0] = p[walk_sizes[i] - 1] = 0; /* Fault in both ends on the worker. */
                walk_pool.slots[i][count++] = (void *)p;
            }
        }
        walk_pool.count[i] = count;
    }
    walk_pool.refill = false;
    if (clear) {
        atomic_store_explicit(&walk_pool.state, POOL_EMPTY, memory_order_release);
    } else {
        /* Cancellation can already have queued a clear behind this job. */
        int filling = POOL_FILLING;
        atomic_compare_exchange_strong_explicit(&walk_pool.state, &filling, POOL_READY, memory_order_release, memory_order_relaxed);
    }
}

void internIdSetWalkCancel(void) {
    int state = atomic_load_explicit(&walk_pool.state, memory_order_acquire);
    if (state == POOL_EMPTY || state == POOL_CLEARING) return;
    atomic_store_explicit(&walk_pool.state, POOL_CLEARING, memory_order_relaxed);
    bioCreateLazyFreeJob(serviceWalkPool, 1, (void *)&walk_pool);
}

static bool walkPoolReady(void) {
    int state = atomic_load_explicit(&walk_pool.state, memory_order_acquire);
    if (state == POOL_FILLING || state == POOL_CLEARING) return false;
    if (state == POOL_READY && !walk_pool.refill) return true;
    atomic_store_explicit(&walk_pool.state, POOL_FILLING, memory_order_relaxed);
    bioCreateLazyFreeJob(serviceWalkPool, 1, (void *)NULL);
    return false;
}

static void *idAlloc(size_t size, bool zero) {
    if (!using_pool) return zero ? zcalloc(size) : zmalloc(size);
    unsigned bin = 0;
    while (walk_sizes[bin] < size) bin++;
    serverAssert(walk_pool.count[bin]);
    unsigned left = --walk_pool.count[bin];
    /* At most three allocations of a given small size per split: a branch,
     * a small child and its growth, or two children and one growth. */
    if (left < (bin + 2 < WALK_BINS ? 6u : 1u)) walk_pool.refill = true;
    void *ptr = walk_pool.slots[bin][left];
    if (zero) memset(ptr, 0, size);
    return ptr;
}

static void idFree(void *ptr) {
    if (!using_pool) {
        zfree(ptr);
        return;
    }
    serverAssert(walk_pool.num_retired < 64);
    walk_pool.retired[walk_pool.num_retired++] = ptr;
    if (walk_pool.num_retired >= 16) walk_pool.refill = true;
}

/* Vacant page numbers and record slots are recycled. Cold OFF never touches
 * these pages. Only populated groups have a second-level pointer table. */
static union {
    pageGroup *group;
    uint32_t next;
} groups[GROUP_COUNT];
static uint32_t group_high, free_group = UINT32_MAX;
static pageGroup *available_groups;
static memberPage *available_pages[NUMERIC + 1];
static size_t records, memberships, shared_refs, shared_records, shared_bytes, saved_bytes;
static size_t page_count, record_bytes, live_sets;

static memberPage *pageOf(uint32_t id) {
    uint32_t number = id >> SLOT_BITS;
    return groups[number >> GROUP_BITS].group->slots[number % GROUP_SIZE].page;
}

static uint32_t *recordOf(memberPage *p, uint32_t id) {
    return p->data + (id & ((1u << SLOT_BITS) - 1)) * (p->stride / 4);
}

/* Partial pages/groups form intrusive lists. Full ones cost no search when
 * inserting, and a last release can return the entire allocation at once. */
#define LINK(head, p)                 \
    do {                              \
        (p)->prev = NULL;             \
        (p)->next = (head);           \
        if (head) (head)->prev = (p); \
        (head) = (p);                 \
    } while (0)
#define UNLINK(head, p)                             \
    do {                                            \
        if ((p)->prev)                              \
            (p)->prev->next = (p)->next;            \
        else                                        \
            (head) = (p)->next;                     \
        if ((p)->next) (p)->next->prev = (p)->prev; \
    } while (0)

static memberPage *newPage(unsigned kind) {
    pageGroup *g = available_groups;
    if (!g) {
        uint32_t n = free_group;
        if (n != UINT32_MAX)
            free_group = groups[n].next;
        else if (group_high < GROUP_COUNT)
            n = group_high++;
        else
            return NULL;
        g = idAlloc(sizeof(*g), true);
        groups[n].group = g;
        g->number = n;
        g->free_slot = NO_SLOT;
        LINK(available_groups, g);
    }
    unsigned idx = g->free_slot;
    if (idx != NO_SLOT)
        g->free_slot = g->slots[idx].next;
    else
        idx = g->allocated++;
    memberPage *p = idAlloc(PAGE_BYTES, false);
    g->slots[idx].page = p;
    if (++g->used == GROUP_SIZE) UNLINK(available_groups, g);
    p->number = g->number * GROUP_SIZE + idx;
    p->kind = kind;
    p->stride = (4 + (kind == NUMERIC ? 8 : kind) + 3) & ~3u;
    p->capacity = min((PAGE_BYTES - sizeof(*p)) / p->stride, (1u << SLOT_BITS));
    p->free_slot = NO_SLOT;
    p->used = p->allocated = 0;
    LINK(available_pages[kind], p);
    page_count++;
    return p;
}

static void dropPage(memberPage *p) {
    unsigned number = p->number, idx = number % GROUP_SIZE;
    pageGroup *g = groups[number >> GROUP_BITS].group;
    UNLINK(available_pages[p->kind], p);
    zfree(p);
    page_count--;
    g->slots[idx].next = g->free_slot;
    g->free_slot = idx;
    if (g->used-- == GROUP_SIZE) LINK(available_groups, g);
    if (g->used == 0) {
        UNLINK(available_groups, g);
        groups[g->number].next = free_group;
        free_group = g->number;
        zfree(g);
    }
}

static bool makeRecord(const char *str, size_t len, uint32_t *id) {
    long long num;
    unsigned kind = len;
    /* string2ll accepts precisely the canonical signed-decimal spelling. */
    if (len >= sizeof(num) && string2ll(str, len, &num)) {
        char buf[LONG_STR_SIZE];
        if ((size_t)ll2string(buf, sizeof(buf), num) == len && !memcmp(str, buf, len)) kind = NUMERIC;
    }
    memberPage *p = available_pages[kind];
    if (!p && !(p = newPage(kind))) return false;
    unsigned slot = p->free_slot;
    if (slot != NO_SLOT)
        p->free_slot = *recordOf(p, slot);
    else
        slot = p->allocated++;
    *id = (p->number << SLOT_BITS) | slot;
    uint32_t *record = recordOf(p, *id);
    *record = 0;
    if (kind == NUMERIC)
        memcpy(record + 1, &num, sizeof(num));
    else
        memcpy(record + 1, str, len);
    if (++p->used == p->capacity) UNLINK(available_pages[kind], p);
    records++;
    record_bytes += p->stride;
    return true;
}

static void dropRecord(uint32_t id) {
    memberPage *p = pageOf(id);
    uint32_t *record = recordOf(p, id);
    *record = p->free_slot;
    p->free_slot = id & ((1u << SLOT_BITS) - 1);
    if (p->used-- == p->capacity) LINK(available_pages[p->kind], p);
    records--;
    record_bytes -= p->stride;
    if (!p->used) dropPage(p);
}

static void decode(uint32_t id, char **str, size_t *len, int64_t *num) {
    memberPage *p = pageOf(id);
    char *data = (char *)(recordOf(p, id) + 1);
    if (p->kind == NUMERIC) {
        memcpy(num, data, sizeof(*num));
        *str = NULL;
        *len = 0;
    } else {
        *str = data;
        *len = p->kind;
        *num = 0;
    }
}

static char *bytesOf(uint32_t id, char *buf, size_t *len) {
    char *str;
    int64_t num;
    decode(id, &str, len, &num);
    if (str) return str;
    *len = ll2string(buf, LONG_STR_SIZE, num);
    return buf;
}

/* Both indexes partition the keyed hash by successive high bits. A leaf is
 * a packed array of IDs followed by one fingerprint byte per slot. Splitting
 * visits at most 64 records, independently of dataset or set cardinality. */
#define LEAF_MAX 64
typedef struct idNode {
    uint32_t count;
    uint8_t capacity; /* zero marks a branch */
} idNode;
typedef struct {
    idNode hdr;
    uint32_t ids[];
} idLeaf;
typedef struct {
    idNode hdr;
    idNode *child[2];
} idBranch;
static idNode *directory;
static size_t index_bytes, directory_slots, membership_slots;

static void accountSlots(size_t *bytes, int delta) {
    if (bytes == &index_bytes)
        directory_slots += delta;
    else
        membership_slots += delta;
}

typedef struct internIdSetJob {
    idNode *root;
    hashtable *private;
    robj *source; /* The compact prefix, drained from the tail on live writes. */
    size_t index_bytes, payload_bytes;
    struct internIdSetJob *next;
} idSet;

static unsigned char *fingerprints(idLeaf *leaf) {
    return (unsigned char *)(leaf->ids + leaf->hdr.capacity);
}

static idLeaf *appendId(idLeaf *leaf, uint32_t id, uint8_t fp, size_t *bytes) {
    unsigned n = leaf ? leaf->hdr.count : 0;
    if (!leaf || n == leaf->hdr.capacity) {
        unsigned cap = n ? min(LEAF_MAX, n + max(2u, n / 4)) : 2;
        accountSlots(bytes, cap - n);
        if (leaf) *bytes -= zmalloc_size(leaf);
        if (using_pool) {
            idLeaf *old = leaf;
            leaf = idAlloc(sizeof(*leaf) + 5 * cap, false);
            if (old) {
                memcpy(leaf, old, sizeof(*old) + 5 * n);
                idFree(old);
            }
        } else {
            leaf = zrealloc(leaf, sizeof(*leaf) + 5 * cap);
        }
        *bytes += zmalloc_size(leaf);
        if (n) memmove(leaf->ids + cap, leaf->ids + n, n);
        leaf->hdr.capacity = cap;
    }
    leaf->ids[n] = id;
    fingerprints(leaf)[n] = fp;
    leaf->hdr.count = n + 1;
    return leaf;
}

static uint64_t recordHash(uint32_t id) {
    char buf[LONG_STR_SIZE];
    size_t len;
    char *str = bytesOf(id, buf, &len);
    return hashtableGenHashFunction(str, len);
}

static unsigned side(uint64_t h, unsigned depth) {
    return (h >> (63 - depth)) & 1;
}

/* Partition a full leaf with one allocation per child. Growing both children
 * one record at a time would put a succession of allocator calls in a single
 * resident-walk unit. The existing fingerprint survives the split. */
static idBranch *splitLeaf(idLeaf *leaf, unsigned depth, size_t *bytes) {
    unsigned counts[2] = {0};
    uint8_t sides[LEAF_MAX];
    for (unsigned i = 0; i < leaf->hdr.count; i++) {
        sides[i] = side(recordHash(leaf->ids[i]), depth);
        counts[sides[i]]++;
    }
    idBranch *branch = idAlloc(sizeof(*branch), true);
    branch->hdr.count = leaf->hdr.count;
    *bytes += zmalloc_size(branch);
    for (unsigned d = 0; d < 2; d++) {
        if (!counts[d]) continue;
        idLeaf *child = idAlloc(sizeof(*child) + 5 * counts[d], false);
        child->hdr = (idNode){.capacity = counts[d]};
        branch->child[d] = &child->hdr;
        *bytes += zmalloc_size(child);
    }
    for (unsigned i = 0; i < leaf->hdr.count; i++) {
        idLeaf *child = (idLeaf *)branch->child[sides[i]];
        unsigned pos = child->hdr.count++;
        child->ids[pos] = leaf->ids[i];
        fingerprints(child)[pos] = fingerprints(leaf)[i];
    }
    /* The old and new leaves have the same total slot capacity. */
    *bytes -= zmalloc_size(leaf);
    idFree(leaf);
    return branch;
}

static bool insertId(idNode **link, unsigned depth, uint64_t h, uint32_t id, size_t *bytes) {
    idNode *node = *link;
    if (!node || node->capacity) {
        if (!node || node->count < LEAF_MAX) {
            *link = (idNode *)appendId((idLeaf *)node, id, h, bytes);
            return true;
        }
        if (depth == 32) return false;
        idBranch *b = splitLeaf((idLeaf *)node, depth, bytes);
        *link = node = &b->hdr;
        /* A pathological prefix can require repeated splits. Limit this
         * insertion to one split, then use private storage on overflow. */
        idNode *child = b->child[side(h, depth)];
        if (child && child->count == LEAF_MAX) return false;
    }
    if (!insertId(&((idBranch *)node)->child[side(h, depth)], depth + 1, h, id, bytes)) return false;
    node->count++;
    return true;
}

static idLeaf *findLeaf(idNode *node, uint64_t h, unsigned *depth) {
    *depth = 0;
    while (node && !node->capacity) node = ((idBranch *)node)->child[side(h, (*depth)++)];
    return (idLeaf *)node;
}

static bool findId(idNode *root, uint64_t h, const char *str, size_t len, uint32_t *id) {
    unsigned depth;
    idLeaf *leaf = findLeaf(root, h, &depth);
    if (!leaf) return false;
    for (unsigned i = 0; i < leaf->hdr.count; i++) {
        if (fingerprints(leaf)[i] != (uint8_t)h) continue;
        char buf[LONG_STR_SIZE];
        size_t n;
        char *bytes = bytesOf(leaf->ids[i], buf, &n);
        if (len == n && !memcmp(bytes, str, n)) {
            *id = leaf->ids[i];
            return true;
        }
    }
    return false;
}

static void deleteId(idNode **link, unsigned depth, uint64_t h, uint32_t id, size_t *bytes) {
    idNode *node = *link;
    if (node->capacity) {
        idLeaf *leaf = (idLeaf *)node;
        unsigned i = 0;
        while (i < node->count && leaf->ids[i] != id) i++;
        serverAssert(i < node->count);
        leaf->ids[i] = leaf->ids[node->count - 1];
        fingerprints(leaf)[i] = fingerprints(leaf)[node->count - 1];
    } else {
        deleteId(&((idBranch *)node)->child[side(h, depth)], depth + 1, h, id, bytes);
    }
    if (!--node->count) {
        accountSlots(bytes, -(int)node->capacity);
        *bytes -= zmalloc_size(node);
        zfree(node);
        *link = NULL;
    }
}

static uint32_t rankedId(idNode *node, unsigned rank) {
    while (!node->capacity) {
        idBranch *branch = (idBranch *)node;
        unsigned left = branch->child[0] ? branch->child[0]->count : 0;
        if (rank < left)
            node = branch->child[0];
        else {
            node = branch->child[1];
            rank -= left;
        }
    }
    return ((idLeaf *)node)->ids[rank];
}

void internSetWrap(robj *o) {
    idSet *s = zcalloc(sizeof(*s));
    if (o->encoding == OBJ_ENCODING_HASHTABLE) {
        hashtable *old = objectGetVal(o);
        if (hashtableSize(old))
            s->private = old;
        else
            hashtableRelease(old);
    } else {
        s->source = createObject(OBJ_SET, objectGetVal(o));
        s->source->encoding = o->encoding;
    }
    objectSetVal(o, s);
    o->encoding = OBJ_ENCODING_INTERNSET;
    live_sets++;
}

static bool hasPrivate(idSet *s, char *str, size_t len, int is_sds, bool remove) {
    if (!s->private) return false;
    sds key = is_sds ? str : sdsnewlen(str, len);
    bool found = remove ? hashtableDelete(s->private, key) : hashtableFind(s->private, key, NULL);
    if (!is_sds) sdsfree(key);
    return found;
}

/* Returns -1 when private storage is needed. */
static int addId(idSet *s, const char *str, size_t len) {
    uint32_t id;
    if (len <= INTERN_MEMBER_MAX) {
        uint64_t h = hashtableGenHashFunction(str, len);
        if (findId(s->root, h, str, len, &id)) return 0;
        if (intern_state.enabled && s->root && s->root->count == UINT32_MAX) return -1;
        if (!intern_state.enabled || !intern_is_main || server.in_fork_child) return -1;
        bool existing = findId(directory, h, str, len, &id);
        if (!existing) {
            if (!internAllowLiveMiss()) return -1;
            if ((directory && directory->count == UINT32_MAX) || !makeRecord(str, len, &id)) return -1;
            if (!insertId(&directory, 0, h, id, &index_bytes)) {
                dropRecord(id);
                return -1;
            }
        }
        memberPage *p = pageOf(id);
        uint32_t *record = recordOf(p, id);
        if (*record == UINT32_MAX || !insertId(&s->root, 0, h, id, &s->index_bytes)) {
            if (!existing) {
                deleteId(&directory, 0, h, id, &index_bytes);
                dropRecord(id);
            }
            return -1;
        }
        if (++*record >= 2) {
            shared_refs++;
            saved_bytes += p->stride;
            if (*record == 2) {
                shared_refs++;
                shared_records++;
                shared_bytes += p->stride;
            }
        }
        s->payload_bytes += p->stride;
        memberships++;
        return 1;
    }
    return -1;
}

static int addMember(idSet *s, char *str, size_t len, int is_sds) {
    if (hasPrivate(s, str, len, is_sds, false)) return 0;
    int added = addId(s, str, len);
    if (added >= 0) return added;
    if (!s->private) s->private = hashtableCreate(&setHashtableType);
    sds copy = intern_state.enabled && intern_is_main && len > INTERN_MEMBER_MAX ? internNewMember(str, len, is_sds) : sdsnewlen(str, len);
    serverAssert(hashtableAdd(s->private, copy));
    return 1;
}

/* Migration never reallocates the native prefix. In particular shrinking a
 * multi-megabyte intset/listpack at a size-class boundary could copy all of
 * it. A packed block already has an independent, bounded allocation. */
static bool sourceStep(idSet *s) {
    robj *source = s->source;
    if (!source || !intern_state.enabled || !intern_is_main || server.in_fork_child) return false;
    internPart *part = NULL;
    robj *chunk = source;
    if (source->encoding == OBJ_ENCODING_INTERNPARTS) {
        part = ((internParts *)objectGetVal(source))->tail;
        if (part) chunk = part->object;
    }
    unsigned moved = 0;
    bool empty = true;
    char buf[LONG_STR_SIZE];
    if (chunk->encoding == OBJ_ENCODING_INTSET) {
        intset *is = objectGetVal(chunk);
        unsigned n = intsetLen(is);
        for (; moved < 8 && n && (!moved || !internSliceExpired()); moved++) {
            int64_t num;
            intsetGet(is, --n, &num);
            size_t len = ll2string(buf, sizeof(buf), num);
            serverAssert(addMember(s, buf, len, 0));
        }
        is->length = intrev32ifbe(n);
        empty = (n == 0);
    } else if (chunk->encoding == OBJ_ENCODING_LISTPACK) {
        unsigned char *lp = objectGetVal(chunk), *p;
        for (; moved < 8 && (!moved || !internSliceExpired()) && (p = lpLast(lp)); moved++) {
            int64_t len;
            unsigned char *str = lpGet(p, &len, (unsigned char *)buf);
            if (len > 1024) break;
            serverAssert(addMember(s, (char *)str, len, 0));
            lpTruncateTail(lp, p, 1);
        }
        empty = lpFirst(lp) == NULL;
    } else if (chunk->encoding == OBJ_ENCODING_INTERNPACK) {
        /* One G01 block contains at most sixteen members. */
        unsigned char *lp = objectGetVal(chunk), *last = lpLast(lp);
        if (last) {
            unsigned int size;
            unsigned char *data = lpGetValue(last, &size, NULL);
            internPackCursor it = {.block = last, .next = data + 1, .end = data + size};
            while (it.next != it.end) {
                serverAssert(internPackNext(chunk, &it));
                unsigned int len;
                unsigned char *member = internPackBytes(it.item, &len);
                serverAssert(addMember(s, (char *)member, len, 0));
                if (*it.item & 128) sdsfree((char *)member);
                moved++;
            }
            lpTruncateTail(lp, last, 1);
        }
        empty = lpFirst(lp) == NULL;
    }
    if (part) {
        internPartsCount(source, part, -(long)moved);
        internPartsRefresh(source, part);
        if (empty) internPartsDrop(source, part);
        empty = ((internParts *)objectGetVal(source))->head == NULL;
    }
    if (empty) {
        s->source = NULL;
        if ((source->encoding == OBJ_ENCODING_INTSET || source->encoding == OBJ_ENCODING_LISTPACK) &&
            zmalloc_size(objectGetVal(source)) > 8192)
            lazyfreeScheduleObject(source);
        else
            decrRefCount(source);
    }
    return moved != 0 || empty;
}

int internIdSetAdd(robj *o, char *str, size_t len, int is_sds) {
    idSet *s = objectGetVal(o);
    sourceStep(s);
    if (s->source && setTypeIsMemberAux(s->source, str, len, 0, is_sds)) return 0;
    return addMember(s, str, len, is_sds);
}

int internIdSetWalk(robj *o, hashtableWalk *walk) {
    idSet *s = objectGetVal(o);
    if (sourceStep(s)) return true;
    if (s->private && hashtableSize(s->private) && !walkPoolReady()) return -1;
    void **ref;
    hashtablePosition pos;
    if (hashtableWalkStep(s->private, walk, &ref, &pos)) {
        if (ref) {
            sds member = *ref;
            size_t len = sdslen(member);
            if (len <= INTERN_MEMBER_MAX) {
                using_pool = true;
                if (addId(s, member, len) == 1) {
                    hashtableWalkPop(s->private, &pos);
                    if (sdsIsShared(member))
                        sdsfree(member);
                    else
                        idFree(sdsAllocPtr(member));
                }
                using_pool = false;
            } else if (len > INTERN_MEMBER_MAX && len <= 4096 && !sdsIsShared(member)) {
                *ref = internOffer(member);
            }
        }
        return true;
    }
    if (s->private && !hashtableSize(s->private)) {
        internWalkReclaimTable(s->private);
        s->private = NULL;
    }
    return false;
}

static void releaseId(idSet *s, uint64_t h, uint32_t id) {
    memberPage *p = pageOf(id);
    uint32_t *record = recordOf(p, id);
    deleteId(&s->root, 0, h, id, &s->index_bytes);
    s->payload_bytes -= p->stride;
    memberships--;
    if (*record >= 2) {
        shared_refs--;
        saved_bytes -= p->stride;
        if (*record == 2) {
            shared_refs--;
            shared_records--;
            shared_bytes -= p->stride;
        }
    }
    if (--*record == 0) {
        deleteId(&directory, 0, h, id, &index_bytes);
        dropRecord(id);
    }
}

int internIdSetRemove(robj *o, char *str, size_t len, int is_sds) {
    idSet *s = objectGetVal(o);
    uint32_t id;
    if (len <= INTERN_MEMBER_MAX && s->root) {
        uint64_t h = hashtableGenHashFunction(str, len);
        if (findId(s->root, h, str, len, &id)) {
            releaseId(s, h, id);
            return 1;
        }
    }
    if (s->source && setTypeRemoveAux(s->source, str, len, 0, is_sds)) return 1;
    return hasPrivate(s, str, len, is_sds, true);
}

int internIdSetContains(robj *o, char *str, size_t len, int is_sds) {
    idSet *s = objectGetVal(o);
    uint32_t id;
    return (s->source && setTypeIsMemberAux(s->source, str, len, 0, is_sds)) || (len <= INTERN_MEMBER_MAX && s->root && findId(s->root, hashtableGenHashFunction(str, len), str, len, &id)) || hasPrivate(s, str, len, is_sds, false);
}

static size_t privateCount(idSet *s) {
    return s->private ? hashtableSize(s->private) : 0;
}
hashtable *internIdSetPrivateTable(const robj *o) {
    return ((idSet *)objectGetVal(o))->private;
}

/* The ID pages are shared across sets. The wrapper and its fallback table
 * belong to this set, and the caller can scan the latter like a native set. */
hashtable *internIdSetDefragTables(robj *o, void *(*move)(void *)) {
    idSet *s = objectGetVal(o);
    idSet *moved = move(s);
    if (moved) {
        objectSetVal(o, moved);
        s = moved;
    }
    if (s->private) {
        hashtable *ht = hashtableDefragTables(s->private, move);
        if (ht) s->private = ht;
    }
    return s->private;
}

size_t internIdSetSize(const robj *o) {
    idSet *s = objectGetVal(o);
    return (s->root ? s->root->count : 0) + privateCount(s) + (s->source ? setTypeSize(s->source) : 0);
}

size_t internIdSetMemUsage(const robj *o, size_t samples) {
    idSet *s = objectGetVal(o);
    size_t bytes = zmalloc_size(s) + s->index_bytes + s->payload_bytes;
    if (s->source) bytes += objectComputeSize(NULL, s->source, samples, 0);
    if (s->private) {
        size_t n = 0, size = 0;
        hashtableIterator it;
        hashtableInitIterator(&it, s->private, 0);
        void *entry;
        while (n < samples && hashtableNext(&it, &entry)) {
            size += internSdsMemUsage(entry);
            n++;
        }
        hashtableCleanupIterator(&it);
        bytes += hashtableMemUsage(s->private);
        if (n) bytes += (double)size / n * privateCount(s);
    }
    return bytes;
}

#define PREFIX_END (UINT64_C(1) << 32)
static idLeaf *scanLeaf(idSet *s, uint64_t *prefix) {
    unsigned depth;
    idLeaf *leaf = findLeaf(s->root, *prefix << 32, &depth);
    uint64_t width = PREFIX_END >> depth;
    *prefix = (*prefix & ~(width - 1)) + width;
    return leaf;
}

int internIdNext(const robj *o, internIdIterator *it, char **str, size_t *len, int64_t *num) {
    idSet *s = objectGetVal(o);
    if (!it->source_done && s->source) {
        if (!it->source_iter) it->source_iter = setTypeInitIterator(s->source);
        int enc = setTypeNext(it->source_iter, str, len, num);
        if (enc != -1) return enc;
        it->source_done = true;
    }
    const idLeaf *leaf = it->leaf;
    while (!leaf || it->pos == leaf->hdr.count) {
        if (it->prefix == PREFIX_END) {
            if (!s->private) return -1;
            if (!it->private_iter) it->private_iter = hashtableCreateIterator(s->private, 0);
            void *entry;
            if (!hashtableNext(it->private_iter, &entry)) return -1;
            *str = entry;
            *len = sdslen(entry);
            *num = 0;
            return OBJ_ENCODING_HASHTABLE;
        }
        it->leaf = leaf = scanLeaf(s, &it->prefix);
        it->pos = 0;
    }
    decode(leaf->ids[it->pos++], str, len, num);
    return OBJ_ENCODING_INTERNSET;
}

void internIdRandom(robj *o, char **str, size_t *len, int64_t *num) {
    idSet *s = objectGetVal(o);
    size_t rank = genrand64_int64() % internIdSetSize(o);
    if (s->source && rank >= privateCount(s) + (s->root ? s->root->count : 0)) {
        setTypeRandomElement(s->source, str, len, num);
        return;
    }
    if (s->root && rank < s->root->count)
        decode(rankedId(s->root, rank), str, len, num);
    else {
        void *entry;
        hashtableFairRandomEntry(s->private, &entry);
        *str = entry;
        *len = sdslen(entry);
        *num = 0;
    }
}

static sds sourceAt(robj *o, size_t rank) {
    if (o->encoding == OBJ_ENCODING_INTERNPARTS) {
        for (internPart *p = ((internParts *)objectGetVal(o))->head; p; p = p->next) {
            size_t n = setTypeSize(p->object);
            if (rank < n) return sourceAt(p->object, rank);
            rank -= n;
        }
    } else if (o->encoding == OBJ_ENCODING_INTSET) {
        int64_t num;
        serverAssert(intsetGet(objectGetVal(o), rank, &num));
        return sdsfromlonglong(num);
    } else if (o->encoding == OBJ_ENCODING_LISTPACK) {
        unsigned char buf[LP_INTBUF_SIZE];
        int64_t n;
        unsigned char *str = lpGet(lpSeek(objectGetVal(o), rank), &n, buf);
        return sdsnewlen(str, n);
    } else {
        internPackCursor it = {0};
        do {
            serverAssert(internPackNext(o, &it));
        } while (rank--);
        unsigned int len;
        char *str = (char *)internPackBytes(it.item, &len);
        return sdsnewlen(str, len);
    }
    serverPanic("Invalid source rank");
}

/* Even cursors identify the next hash prefix. Odd cursors scan the native
 * table. Snapshot one leaf because module callbacks can delete their member. */
uint64_t internIdScan(robj *o, uint64_t cursor, hashtableScanFunction fn, void *ctx) {
    idSet *s = objectGetVal(o);
    /* Native SSCAN cursors are bucket indexes. A native scan that crossed
     * the representation change can safely restart in the mixed owner. */
    const uint64_t marker = UINT64_C(1) << 62;
    cursor = cursor & marker ? cursor & ~marker : 0;
    /* Scan the shrinking compact source backwards, before the growing ID
     * table. A deletion can repeat a rank but cannot skip a surviving item. */
    if (!cursor || (cursor & 3) == 3) {
        size_t n = s->source ? setTypeSize(s->source) : 0;
        if (cursor) n = min(n, cursor >> 2);
        if (n) {
            sds items[16];
            unsigned count = min(n, 16);
            for (unsigned i = 0; i < count; i++) items[i] = sourceAt(s->source, --n);
            for (unsigned i = 0; i < count; i++) {
                fn(ctx, items[i]);
                sdsfree(items[i]);
            }
            return marker | (n ? ((uint64_t)n << 2) | 3 : 1);
        }
        cursor = 1;
    }
    if (cursor & 1) {
        size_t next = s->private ? hashtableScan(s->private, cursor >> 2, fn, ctx) : 0;
        if (next) return marker | ((uint64_t)next << 2) | 1;
        cursor = 2;
    }
    uint64_t prefix = (cursor >> 2) & UINT32_MAX;
    idLeaf *leaf = scanLeaf(s, &prefix);
    uint64_t next = prefix == PREFIX_END ? 0 : marker | (prefix << 2) | 2;
    if (leaf) {
        sds members[LEAF_MAX];
        unsigned n = leaf->hdr.count;
        for (unsigned i = 0; i < n; i++) {
            char buf[LONG_STR_SIZE];
            size_t len;
            char *str = bytesOf(leaf->ids[i], buf, &len);
            members[i] = sdsnewlen(str, len);
        }
        for (unsigned i = 0; i < n; i++) {
            fn(ctx, members[i]);
            sdsfree(members[i]);
        }
    }
    return next;
}

static _Atomic(idSet *) detached;
static idSet *draining;
static void finishSet(idSet *s) {
    zfree(s);
    live_sets--;
}

void internIdSetFree(robj *o) {
    idSet *s = objectGetVal(o);
    if (s->source) {
        if (intern_is_main && !server.in_fork_child)
            lazyfreeScheduleObject(s->source);
        else
            decrRefCount(s->source);
    }
    if (s->private) {
        if (intern_is_main && !server.in_fork_child && (privateCount(s) > LEAF_MAX || hashtableBuckets(s->private) > LEAF_MAX)) {
            robj *native = createObject(OBJ_SET, s->private);
            native->encoding = OBJ_ENCODING_HASHTABLE;
            lazyfreeScheduleObject(native);
        } else
            hashtableRelease(s->private);
    }
    if (server.in_fork_child) return;
    if (intern_is_main && (!s->root || s->root->count <= 16)) {
        while (s->root) {
            uint32_t id = rankedId(s->root, 0);
            releaseId(s, recordHash(id), id);
        }
        finishSet(s);
        return;
    }
    idSet *head = atomic_load_explicit(&detached, memory_order_relaxed);
    do {
        s->next = head;
    } while (!atomic_compare_exchange_weak_explicit(&detached, &head, s, memory_order_release, memory_order_relaxed));
}

size_t internIdSetLive(void) {
    return live_sets;
}
bool internIdSetPending(void) {
    return draining || atomic_load_explicit(&detached, memory_order_relaxed);
}
void internIdSetDrain(void) {
    if (!draining) draining = atomic_exchange_explicit(&detached, NULL, memory_order_acquire);
    for (unsigned i = 0; draining && i < 32 && !internSliceExpired(); i++) {
        if (draining->root) {
            uint32_t id = rankedId(draining->root, 0);
            releaseId(draining, recordHash(id), id);
        } else {
            idSet *done = draining;
            draining = done->next;
            finishSet(done);
        }
    }
}
void internIdSetStats(internInfo *info) {
    info->refs += shared_refs;
    info->shared += shared_records;
    info->shared_bytes += shared_bytes;
    info->saved_bytes += saved_bytes;
    info->table_bytes += index_bytes;
}
sds internIdSetInfo(sds info) {
    return sdscatprintf(info, "intern_member_records:%zu\r\nintern_member_refs:%zu\r\n"
                              "intern_member_pages:%zu\r\nintern_member_record_bytes:%zu\r\n"
                              "intern_member_index_bytes:%zu\r\nintern_directory_slots:%zu\r\n"
                              "intern_membership_slots:%zu\r\n",
                        records, memberships, page_count, record_bytes, index_bytes,
                        directory_slots, membership_slots);
}

static int internSetAddSingle(robj *set, char *str, size_t len, int64_t llval, int str_is_sds) {
    char buf[LONG_STR_SIZE];
    if (!str) {
        if (set->encoding == OBJ_ENCODING_INTSET) return setTypeAddNative(set, NULL, 0, llval, 0, intern_state.enabled);
        len = ll2string(buf, sizeof(buf), llval);
        str = buf;
        str_is_sds = 0;
    }
    if (set->encoding == OBJ_ENCODING_LISTPACK && intern_state.enabled &&
        len <= INTERN_PACK_MAX_STRING && len <= server.set_max_listpack_value &&
        server.set_max_listpack_entries) {
        if (!lpFirst(objectGetVal(set)))
            set->encoding = OBJ_ENCODING_INTERNPACK;
        else
            internPackTryEncode(set);
    }
    if (set->encoding == OBJ_ENCODING_INTERNPACK) {
        size_t limit = min(INTERN_PACK_MAX_ITEMS, server.set_max_listpack_entries);
        if (limit && !internPackExceeds(set, limit - 1) &&
            len <= INTERN_PACK_MAX_STRING && len <= server.set_max_listpack_value) {
            return !internPackSet(set, str, len, NULL);
        }
        internPackMaterialize(set);
    }
    if (set->encoding == OBJ_ENCODING_HASHTABLE && intern_state.enabled && intern_is_main && !server.in_fork_child && len <= INTERN_MEMBER_MAX)
        internSetWrap(set);
    if (set->encoding == OBJ_ENCODING_INTERNSET) return internIdSetAdd(set, str, len, str_is_sds);
    serverAssert(set->encoding == OBJ_ENCODING_INTSET || set->encoding == OBJ_ENCODING_LISTPACK || set->encoding == OBJ_ENCODING_HASHTABLE);
    return setTypeAddNative(set, str, len, llval, str_is_sds, intern_state.enabled);
}

int internSetAdd(robj *set, char *str, size_t len, int64_t llval, int str_is_sds) {
    if (unlikely(intern_state.enabled)) internPartsTryStart(set);
    if (set->encoding != OBJ_ENCODING_INTERNPARTS) return internSetAddSingle(set, str, len, llval, str_is_sds);
    char buf[LONG_STR_SIZE];
    if (!str) {
        len = ll2string(buf, sizeof(buf), llval);
        str = buf;
        str_is_sds = 0;
    }
    internPartsStep(set);
    if (internPartsFind(set, str, len)) return 0;
    if (internPartsLength(set) >= server.set_max_listpack_entries || len > server.set_max_listpack_value ||
        !internPartsSafeToAdd(set, len)) {
        setTypeConvert(set, OBJ_ENCODING_HASHTABLE);
        return internSetAddSingle(set, str, len, llval, str_is_sds);
    }
    internPart *p = internPartsAppend(set);
    int ret = internSetAddSingle(p->object, str, len, llval, str_is_sds);
    internPartsRefresh(set, p);
    internPartsCount(set, p, ret);
    return ret;
}

int internSetAddArgs(robj *set, robj **argv, int argc) {
    int added = 0;
    for (int i = 0; i < argc; i++) {
        sds member = objectGetVal(argv[i]);
        added += internSetAdd(set, member, sdslen(member), 0, 1);
    }
    return added;
}

void internSetCopyMembers(hashtable *ht, setTypeIterator *si) {
    sds element;
    while ((element = setTypeNextObject(si)) != NULL) serverAssert(hashtableAdd(ht, internOffer(element)));
}
