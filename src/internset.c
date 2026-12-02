/* Copyright Valkey Contributors. SPDX-License-Identifier: BSD-3-Clause */
#include "internset.h"
#include "intern.h"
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
        g = zcalloc(sizeof(*g));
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
    memberPage *p = zmalloc(PAGE_BYTES);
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
        leaf = zrealloc(leaf, sizeof(*leaf) + 5 * cap);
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

static bool insertId(idNode **link, unsigned depth, uint64_t h, uint32_t id, size_t *bytes) {
    idNode *node = *link;
    if (!node || node->capacity) {
        if (!node || node->count < LEAF_MAX) {
            *link = (idNode *)appendId((idLeaf *)node, id, h, bytes);
            return true;
        }
        if (depth == 32) return false;
        idLeaf *leaf = (idLeaf *)node;
        idBranch *b = zcalloc(sizeof(*b));
        *bytes += zmalloc_size(b);
        b->hdr.count = node->count;
        for (unsigned i = 0; i < node->count; i++) {
            uint64_t hash = recordHash(leaf->ids[i]);
            unsigned d = side(hash, depth);
            b->child[d] = (idNode *)appendId((idLeaf *)b->child[d], leaf->ids[i], hash, bytes);
        }
        accountSlots(bytes, -(int)node->capacity);
        *bytes -= zmalloc_size(node);
        zfree(node);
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

static int addMember(idSet *s, char *str, size_t len, int is_sds) {
    if (hasPrivate(s, str, len, is_sds, false)) return 0;
    uint32_t id;
    if (len <= INTERN_MEMBER_MAX) {
        uint64_t h = hashtableGenHashFunction(str, len);
        if (findId(s->root, h, str, len, &id)) return 0;
        if (intern_state.enabled && s->root && s->root->count == UINT32_MAX) goto private;
        if (!intern_state.enabled || !intern_is_main || server.in_fork_child) goto private;
        bool existing = findId(directory, h, str, len, &id);
        if (!existing) {
            if ((directory && directory->count == UINT32_MAX) || !makeRecord(str, len, &id)) goto private;
            if (!insertId(&directory, 0, h, id, &index_bytes)) {
                dropRecord(id);
                goto private;
            }
        }
        memberPage *p = pageOf(id);
        uint32_t *record = recordOf(p, id);
        if (*record == UINT32_MAX || !insertId(&s->root, 0, h, id, &s->index_bytes)) {
            if (!existing) {
                deleteId(&directory, 0, h, id, &index_bytes);
                dropRecord(id);
            }
            goto private;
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

  private:
    if (!s->private) s->private = hashtableCreate(&setHashtableType);
    sds copy = intern_state.enabled && intern_is_main && len > INTERN_MEMBER_MAX ? internNewMember(str, len, is_sds) : sdsnewlen(str, len);
    serverAssert(hashtableAdd(s->private, copy));
    return 1;
}

/* Migration never reallocates the native prefix. In particular shrinking a
 * multi-megabyte intset/listpack at a size-class boundary could copy all of
 * it. A packed block already has an independent, bounded allocation. */
static void sourceStep(idSet *s) {
    robj *source = s->source;
    if (!source || !intern_state.enabled || !intern_is_main || server.in_fork_child) return;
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
        for (; moved < 8 && n; moved++) {
            int64_t num;
            intsetGet(is, --n, &num);
            size_t len = ll2string(buf, sizeof(buf), num);
            serverAssert(addMember(s, buf, len, 0));
        }
        is->length = intrev32ifbe(n);
        empty = (n == 0);
    } else if (chunk->encoding == OBJ_ENCODING_LISTPACK) {
        unsigned char *lp = objectGetVal(chunk), *p;
        for (; moved < 8 && (p = lpLast(lp)); moved++) {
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
}

int internIdSetAdd(robj *o, char *str, size_t len, int is_sds) {
    idSet *s = objectGetVal(o);
    sourceStep(s);
    if (s->source && setTypeIsMemberAux(s->source, str, len, 0, is_sds)) return 0;
    return addMember(s, str, len, is_sds);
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
            return n ? ((uint64_t)n << 2) | 3 : 2;
        }
        cursor = 2;
    }
    if (cursor & 1) {
        size_t next = s->private ? hashtableScan(s->private, cursor >> 2, fn, ctx) : 0;
        return next ? ((uint64_t)next << 2) | 1 : 0;
    }
    uint64_t prefix = (cursor >> 2) & UINT32_MAX;
    idLeaf *leaf = scanLeaf(s, &prefix);
    uint64_t next = prefix == PREFIX_END ? (s->private != NULL) : (prefix << 2) | 2;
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
        if (intern_is_main && !server.in_fork_child && privateCount(s) > LEAF_MAX) {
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
    for (unsigned i = 0; draining && i < 32; i++) {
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
