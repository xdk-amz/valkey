/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "intern.h"

/* The owner supplies the arity. Each listpack entry starts with a count
 * (1..16, so the payload cannot be parsed as a decimal integer), followed
 * by that many members or field/value pairs. A token is a literal length
 * and bytes, or a high-bit-set two-byte symbol code. Nothing from this
 * representation is accepted from or written to the wire. */
#define BLOCK_ITEMS 16
#define BLOCK_BYTES (1 + BLOCK_ITEMS * 2 * (1 + INTERN_PACK_MAX_STRING))

static unsigned char *blockData(unsigned char *entry, unsigned int *size) {
    return lpGetValue(entry, size, NULL);
}

static uint16_t tokenId(const unsigned char *p) {
    return ((p[0] & 127) << 8) | p[1];
}

static unsigned char *tokenEnd(unsigned char *p) {
    return p + (*p & 128 ? 2 : 1 + *p);
}

unsigned char *internPackBytes(unsigned char *token, unsigned int *len) {
    if (*token & 128) {
        sds s = internSymbolString(tokenId(token));
        /* Every short symbol uses sdshdr8, including lengths below 32. */
        static_assert(INTERN_PACK_MAX_STRING < 256, "short symbol length must fit sdshdr8");
        *len = SDS_HDR(8, s)->len;
        return (unsigned char *)s;
    }
    *len = *token;
    return token + 1;
}

static size_t writeToken(unsigned char *p, const char *data, size_t len, bool name) {
    serverAssert(len <= INTERN_PACK_MAX_STRING);
    uint16_t id = internSymbolAcquire(data, len, name);
    if (id) {
        p[0] = 128 | (id >> 8);
        p[1] = id & 255;
        return 2;
    }
    *p = len;
    memcpy(p + 1, data, len);
    return len + 1;
}

static void releaseToken(unsigned char *p) {
    if (*p & 128) sdsfree(internSymbolString(tokenId(p)));
}

bool internPackNext(const robj *o, internPackCursor *c) {
    if (c->next == c->end) {
        unsigned char *lp = objectGetVal(o);
        unsigned char *block = c->block ? lpNext(lp, c->block) : lpFirst(lp);
        if (!block) return false;
        unsigned int size;
        unsigned char *data = blockData(block, &size);
        c->block = block;
        c->next = data + 1;
        c->end = data + size;
    }
    c->item = c->next;
    c->next = tokenEnd(c->item);
    if (o->type == OBJ_HASH) {
        c->value = c->next;
        c->next = tokenEnd(c->value);
    }
    return true;
}

bool internPackFind(const robj *o, const char *key, size_t len, internPackCursor *c) {
    unsigned char *lp = objectGetVal(o);
    bool hash = o->type == OBJ_HASH;
    for (unsigned char *p = lpFirst(lp); p; p = lpNext(lp, p)) {
        unsigned int size;
        unsigned char *block = blockData(p, &size);
        unsigned char *end = block + size;
        c->block = p; /* Appending after a miss may extend the last block. */
        for (unsigned char *item = block + 1; item < end;) {
            unsigned int n;
            unsigned char *s = internPackBytes(item, &n);
            unsigned char *after = tokenEnd(item);
            unsigned char *next = hash ? tokenEnd(after) : after;
            if (n == len && memcmp(s, key, len) == 0) {
                c->item = item;
                c->value = hash ? after : NULL;
                c->next = next;
                c->end = end;
                return true;
            }
            item = next;
        }
    }
    return false;
}

size_t internPackLength(const robj *o) {
    size_t count = 0;
    unsigned char *lp = objectGetVal(o);
    for (unsigned char *p = lpFirst(lp); p; p = lpNext(lp, p)) {
        unsigned int n;
        count += *blockData(p, &n);
    }
    return count;
}

/* Deletes can leave partially filled blocks. Their cached physical count
 * usually rules out crossing a threshold without visiting any block. */
bool internPackExceeds(const robj *o, size_t limit) {
    return lpCachedLength(objectGetVal(o)) > limit / BLOCK_ITEMS && internPackLength(o) > limit;
}

static size_t formatToken(char *dst, unsigned char *token) {
    unsigned int len;
    unsigned char *s = internPackBytes(token, &len);
    return formatBulkReply(dst, s, len);
}

/* A full hash or set reply emits consecutive tokens in wire order.
 * Only HKEYS and HVALS need to skip alternate tokens. */
void internPackReply(client *c, const robj *o, int flags) {
    unsigned char *lp = objectGetVal(o);
    bool all = o->type == OBJ_SET || flags == (OBJ_HASH_FIELD | OBJ_HASH_VALUE);
    /* Each string fits "$64\r\n", the payload and "\r\n". Leave the
     * formatter its full integer scratch space even at the last token. */
    char buf[BLOCK_ITEMS * 2 * (INTERN_PACK_MAX_STRING + 7) + LONG_STR_SIZE];
    static_assert(INTERN_PACK_MAX_STRING < 100, "two decimal digits in bulk length");
    for (unsigned char *p = lpFirst(lp); p; p = lpNext(lp, p)) {
        unsigned int size;
        unsigned char *block = blockData(p, &size);
        unsigned char *end = block + size;
        size_t used = 0;
        if (all) {
            for (unsigned char *s = block + 1; s < end; s = tokenEnd(s))
                used += formatToken(buf + used, s);
        } else {
            for (unsigned char *field = block + 1; field < end;) {
                unsigned char *value = tokenEnd(field);
                used += formatToken(buf + used, flags & OBJ_HASH_FIELD ? field : value);
                field = tokenEnd(value);
            }
        }
        addReplyProto(c, buf, used);
    }
}

/* Edit a single block. Rebuild it in scratch since lpReplace may move the
 * backing allocation. Untouched tokens transfer their references verbatim. */
bool internPackSet(robj *o, const char *key, size_t len, const_sds value) {
    internPackCursor c = {0};
    bool found = internPackFind(o, key, len, &c);
    if (found) {
        if (!value) return true;
        unsigned int n;
        unsigned char *old = internPackBytes(c.value, &n);
        if (n == sdslen(value) && memcmp(old, value, n) == 0) return true;
    }
    unsigned char buf[BLOCK_BYTES];
    unsigned int size = 0;
    unsigned char *data = c.block ? blockData(c.block, &size) : NULL;
    size_t pos;
    if (found) {
        pos = c.value - data;
        memcpy(buf, data, pos);
        pos += writeToken(buf + pos, value, sdslen(value), false);
        memcpy(buf + pos, c.next, c.end - c.next);
        pos += c.end - c.next;
        releaseToken(c.value);
    } else {
        if (data && *data < BLOCK_ITEMS) {
            memcpy(buf, data, size);
            buf[0]++;
            pos = size;
        } else {
            c.block = NULL;
            buf[0] = 1;
            pos = 1;
        }
        pos += writeToken(buf + pos, key, len, value != NULL);
        if (value) pos += writeToken(buf + pos, value, sdslen(value), false);
    }
    unsigned char *lp = objectGetVal(o);
    objectSetVal(o, c.block ? lpReplace(lp, &c.block, buf, pos) : lpAppend(lp, buf, pos));
    return found;
}

bool internPackDelete(robj *o, const char *key, size_t len) {
    internPackCursor c = {0};
    if (!internPackFind(o, key, len, &c)) return false;
    unsigned int size;
    unsigned char *data = blockData(c.block, &size);
    unsigned char *lp = objectGetVal(o);
    releaseToken(c.item);
    if (c.value) releaseToken(c.value);
    if (*data == 1) {
        lp = lpDelete(lp, c.block, NULL);
    } else {
        unsigned char buf[BLOCK_BYTES];
        size_t pos = c.item - data;
        memcpy(buf, data, pos);
        buf[0]--;
        memcpy(buf + pos, c.next, c.end - c.next);
        lp = lpReplace(lp, &c.block, buf, pos + (c.end - c.next));
    }
    objectSetVal(o, lp);
    return true;
}

unsigned char *internPackPlain(const robj *o) {
    if (o->encoding == OBJ_ENCODING_INTERNPARTS) return internPartsPlain(o);
    unsigned char *lp = lpNew(lpBytes(objectGetVal(o)));
    internPackCursor c = {0};
    while (internPackNext(o, &c)) {
        unsigned int n;
        unsigned char *p = internPackBytes(c.item, &n);
        lp = lpAppend(lp, p, n);
        if (c.value) {
            p = internPackBytes(c.value, &n);
            lp = lpAppend(lp, p, n);
        }
    }
    return lp;
}

void internPackFree(const robj *o) {
    internPackCursor c = {0};
    while (internPackNext(o, &c)) {
        releaseToken(c.item);
        if (c.value) releaseToken(c.value);
    }
    lpFree(objectGetVal(o));
}

void internPackMaterialize(robj *o) {
    unsigned char *lp = internPackPlain(o);
    internPackFree(o);
    objectSetVal(o, lp);
    objectSetEncoding(o, OBJ_ENCODING_LISTPACK);
}

size_t internPackMemUsage(const robj *o) {
    size_t bytes = zmalloc_size(objectGetVal(o));
    internPackCursor c = {0};
    while (internPackNext(o, &c)) {
        if (*c.item & 128) bytes += internSharedAllocSize(internSymbolString(tokenId(c.item)));
        if (c.value && (*c.value & 128)) bytes += internSharedAllocSize(internSymbolString(tokenId(c.value)));
    }
    return bytes;
}

/* Sequential construction for an ordinary listpack or COPY. The source has
 * already enforced uniqueness. Building one block at a time avoids a search
 * or a reallocation for each item. */
typedef struct {
    unsigned char buf[BLOCK_BYTES];
    size_t used;
    unsigned char *lp;
} packBuilder;

static void builderFlush(packBuilder *b) {
    if (b->used) b->lp = lpAppend(b->lp, b->buf, b->used);
    b->used = 0;
}

static void builderAdd(packBuilder *b, const unsigned char *key, size_t len, const unsigned char *value, size_t vlen) {
    if (b->used == 0) {
        b->used = 1;
        b->buf[0] = 0;
    }
    b->used += writeToken(b->buf + b->used, (const char *)key, len, value != NULL);
    if (value) b->used += writeToken(b->buf + b->used, (const char *)value, vlen, false);
    if (++b->buf[0] == BLOCK_ITEMS) builderFlush(b);
}

/* Bound the work before inspecting the first entry. Oversized native
 * listpacks stay native, including when configuration thresholds grow. */
void internPackTryEncode(robj *o) {
    unsigned char *lp = objectGetVal(o);
    if (lpBytes(lp) > 8192 || lpLength(lp) >= INTERN_PACK_MAX_ITEMS * (o->type == OBJ_HASH ? 2u : 1u) ||
        lpIsMetadata(lpStart(lp))) return;

    /* Check eligibility before taking references. Old RDBs can contain
     * literals longer than the current configured maximum. */
    unsigned char intbuf[LP_INTBUF_SIZE], valuebuf[LP_INTBUF_SIZE];
    for (unsigned char *p = lpFirst(lp); p; p = lpNext(lp, p)) {
        int64_t len;
        lpGet(p, &len, intbuf);
        if (len > INTERN_PACK_MAX_STRING || lpGetMetadata(lp, p)) return;
    }
    packBuilder b = {.lp = lpNew(0)};
    for (unsigned char *p = lpFirst(lp); p; p = lpNext(lp, p)) {
        int64_t len, vlen = 0;
        unsigned char *key = lpGet(p, &len, intbuf), *value = NULL;
        if (o->type == OBJ_HASH) {
            p = lpNext(lp, p);
            serverAssert(p);
            value = lpGet(p, &vlen, valuebuf);
        }
        builderAdd(&b, key, len, value, vlen);
    }
    builderFlush(&b);
    lpFree(lp);
    objectSetVal(o, b.lp);
    o->encoding = OBJ_ENCODING_INTERNPACK;
}

/* One resident listpack can span event-loop turns. Both the source bytes
 * and the partially built blocks belong to the walk. No pointer into the
 * keyspace or borrowed symbol reference survives a yield. */
typedef struct {
    packBuilder builder;
    size_t size;
    int type;
    unsigned char *next;
    unsigned char snapshot[8192];
} packWalk;
static packWalk *building;

void internPackWalkCancel(void) {
    if (!building) return;
    if (building->builder.lp) {
        builderFlush(&building->builder);
        robj *old = createObject(building->type, building->builder.lp);
        old->encoding = OBJ_ENCODING_INTERNPACK;
        lazyfreeScheduleObject(old);
    }
    zfree(building);
    building = NULL;
}

/* A true return keeps the logical key as the continuation. */
bool internPackWalk(robj *o, monotime deadline, size_t *units) {
    unsigned char *lp = objectGetVal(o);
    size_t size = lpBytes(lp);
    unsigned arity = o->type == OBJ_HASH ? 2 : 1;
    if (building && building->builder.lp && (building->type != o->type || size != building->size || memcmp(building->snapshot, lp, size))) {
        internPackWalkCancel();
        return true;
    }
    if (size > sizeof(building->snapshot) || lpCachedLength(lp) >= INTERN_PACK_MAX_ITEMS * arity) {
        internPartsTryStart(o);
        return o->encoding == OBJ_ENCODING_INTERNPARTS;
    }
    if (lpIsMetadata(lpStart(lp))) return false;
    if (!building) building = zcalloc(sizeof(*building));
    packBuilder *b = &building->builder;
    if (!b->lp) {
        memcpy(building->snapshot, lp, size);
        building->size = size;
        building->type = o->type;
        building->next = lpFirst(building->snapshot);
        b->lp = lpNew(0);
    }
    unsigned char kb[LP_INTBUF_SIZE], vb[LP_INTBUF_SIZE];
    while (building->next) {
        unsigned char *p = building->next;
        int64_t n, vn = 0;
        unsigned char *key = lpGet(p, &n, kb), *value = NULL;
        if (arity == 2) {
            p = lpNext(building->snapshot, p);
            value = lpGet(p, &vn, vb);
        }
        if (n > INTERN_PACK_MAX_STRING || vn > INTERN_PACK_MAX_STRING || lpGetMetadata(building->snapshot, p)) {
            internPackWalkCancel();
            return false;
        }
        builderAdd(b, key, n, value, vn);
        building->next = lpNext(building->snapshot, p);
        (*units)++;
        if (getMonotonicUs() >= deadline) return true;
    }
    builderFlush(b);
    lpFree(lp);
    objectSetVal(o, b->lp);
    o->encoding = OBJ_ENCODING_INTERNPACK;
    b->lp = NULL;
    return false;
}

robj *internPackDup(robj *o) {
    if (!intern_is_main || !intern_state.enabled || server.in_fork_child) {
        robj *dup = createObject(o->type, internPackPlain(o));
        dup->encoding = OBJ_ENCODING_LISTPACK;
        return dup;
    }
    packBuilder b = {.lp = lpNew(lpBytes(objectGetVal(o)))};
    internPackCursor c = {0};
    while (internPackNext(o, &c)) {
        unsigned int len, vlen = 0;
        unsigned char *key = internPackBytes(c.item, &len);
        unsigned char *value = c.value ? internPackBytes(c.value, &vlen) : NULL;
        builderAdd(&b, key, len, value, vlen);
    }
    builderFlush(&b);
    robj *dup = createObject(o->type, b.lp);
    dup->encoding = OBJ_ENCODING_INTERNPACK;
    return dup;
}

static size_t partPayloadBytes(robj *o) {
    if (o->encoding == OBJ_ENCODING_LISTPACK) return lpPayloadBytes(objectGetVal(o));
    size_t bytes = 0;
    internPackCursor c = {0};
    while (internPackNext(o, &c)) {
        unsigned int len;
        unsigned char *v = internPackBytes(c.item, &len);
        bytes += lpEntryBytes(v, len);
        if (c.value) {
            v = internPackBytes(c.value, &len);
            bytes += lpEntryBytes(v, len);
        }
    }
    return bytes;
}

void internPartsRefresh(robj *o, internPart *p) {
    internParts *parts = objectGetVal(o);
    parts->payload_bytes -= p->payload_bytes;
    p->payload_bytes = partPayloadBytes(p->object);
    parts->payload_bytes += p->payload_bytes;
}

static size_t partsPlainSize(const internParts *parts) {
    size_t size = LP_EMPTY_BYTES + parts->payload_bytes;
    if (parts->volatile_count) {
        unsigned char enc[LP_MAX_INT_ENCODING_LEN];
        uint64_t enclen;
        lpEncodeIntegerGetType(parts->volatile_count, enc, &enclen);
        size += 1 + enclen + 1; /* tag, integer and one-byte back length */
    }
    return size;
}

bool internPartsSafeToAdd(const robj *o, size_t add) {
    size_t size = partsPlainSize(objectGetVal(o));
    return add <= SIZE_MAX - size && lpSafeToAdd(NULL, size + add);
}

static internPart *insertPart(internParts *parts, internPart *prev, robj *partobj) {
    internPart *part = zmalloc(sizeof(*part));
    part->object = partobj;
    part->payload_bytes = partPayloadBytes(partobj);
    parts->payload_bytes += part->payload_bytes;
    part->prev = prev;
    part->next = prev ? prev->next : parts->head;
    if (part->next)
        part->next->prev = part;
    else
        parts->tail = part;
    if (prev)
        prev->next = part;
    else
        parts->head = part;
    return part;
}

void internPartsTryStart(robj *o) {
    if (!intern_is_main || !intern_state.enabled || server.in_fork_child) return;
    unsigned char *lp = objectGetVal(o);
    size_t count;
    if (o->encoding == OBJ_ENCODING_LISTPACK) {
        if (lpIsMetadata(lpStart(lp))) return;
        unsigned long n = lpCachedLength(lp);
        count = n == ULONG_MAX ? SIZE_MAX : n / (o->type == OBJ_HASH ? 2 : 1);
        if (lpBytes(lp) <= 8192 && count < INTERN_PACK_MAX_ITEMS) return;
    } else if (o->encoding == OBJ_ENCODING_INTERNPACK) {
        if (lpCachedLength(lp) < INTERN_PACK_MAX_ITEMS / BLOCK_ITEMS) return;
        count = internPackLength(o);
        if (count < INTERN_PACK_MAX_ITEMS) return;
    } else {
        return;
    }
    robj *old = createObject(o->type, lp);
    old->encoding = o->encoding;
    internParts *parts = zcalloc(sizeof(*parts));
    parts->unknown_count = count == SIZE_MAX;
    parts->count = parts->unknown_count ? 0 : count;
    internPart *part = insertPart(parts, NULL, old);
    if (old->encoding == OBJ_ENCODING_LISTPACK) parts->source = part;
    objectSetVal(o, parts);
    o->encoding = OBJ_ENCODING_INTERNPARTS;
}

size_t internPartsLength(const robj *o) {
    internParts *parts = objectGetVal(o);
    if (!parts->unknown_count) return parts->count;
    robj *src = parts->source->object;
    return parts->count + lpLength(objectGetVal(src)) / (o->type == OBJ_HASH ? 2 : 1);
}

void internPartsCount(robj *o, internPart *p, long delta) {
    internParts *parts = objectGetVal(o);
    if (!parts->unknown_count || p != parts->source) parts->count += delta;
}

void internPartsDrop(robj *o, internPart *part) {
    internParts *parts = objectGetVal(o);
    if (part->prev)
        part->prev->next = part->next;
    else
        parts->head = part->next;
    if (part->next)
        part->next->prev = part->prev;
    else
        parts->tail = part->prev;
    if (parts->source == part) {
        parts->source = NULL;
        parts->unknown_count = false;
    }
    if (parts->defrag == part) parts->defrag = part->next;
    parts->payload_bytes -= part->payload_bytes;
    if (part->object->encoding == OBJ_ENCODING_LISTPACK && intern_is_main && !server.in_fork_child &&
        zmalloc_size(objectGetVal(part->object)) > 8192)
        lazyfreeScheduleObject(part->object);
    else
        decrRefCount(part->object);
    zfree(part);
}

/* Detach at most one block, in place, and prepend it to the converted
 * suffix. Its original field order survives every intermediate state. */
bool internPartsStep(robj *o) {
    internParts *parts = objectGetVal(o);
    internPart *source = parts->source;
    if (!source || !intern_is_main || !intern_state.enabled || server.in_fork_child) return false;
    robj *src = source->object;
    unsigned char *lp = objectGetVal(src);
    if (src->encoding != OBJ_ENCODING_LISTPACK || lpIsMetadata(lpStart(lp))) return false;
    unsigned char *end = lpLast(lp), *first = end;
    unsigned int n = 0, arity = o->type == OBJ_HASH ? 2 : 1;
    unsigned char kbuf[LP_INTBUF_SIZE], vbuf[LP_INTBUF_SIZE];
    while (end && n < BLOCK_ITEMS) {
        if (n && internSliceExpired()) return true;
        int64_t len;
        lpGet(end, &len, vbuf);
        if (len > INTERN_PACK_MAX_STRING || lpGetMetadata(lp, end)) break;
        unsigned char *key = arity == 2 ? lpPrev(lp, end) : end;
        serverAssert(key);
        lpGet(key, &len, kbuf);
        if (len > INTERN_PACK_MAX_STRING) break;
        first = key;
        end = lpPrev(lp, key);
        n++;
    }
    if (!n) {
        /* A private field or member may be longer than a short token with
         * nondefault limits. Detach it in native form if its payload fits
         * one step, so it does not hide eligible items earlier in the LP. */
        if (!end || lpGetMetadata(lp, end)) return false;
        first = arity == 2 ? lpPrev(lp, end) : end;
        size_t size = lp + lpBytes(lp) - 1 - first;
        if (size > 8192) return false;
        unsigned char *literal = lpNew(size + LP_EMPTY_BYTES);
        for (unsigned char *e = first; e; e = lpNext(lp, e)) {
            int64_t len;
            unsigned char *s = lpGet(e, &len, kbuf);
            literal = lpAppend(literal, s, len);
        }
        robj *obj = createObject(o->type, literal);
        obj->encoding = OBJ_ENCODING_LISTPACK;
        insertPart(parts, source, obj);
        if (parts->unknown_count) parts->count++;
        lpTruncateTail(lp, first, arity);
        internPartsRefresh(o, source);
        if (!lpFirst(lp)) internPartsDrop(o, source);
        return true;
    }
    packBuilder b = {.lp = lpNew(0)};
    unsigned char *p = first;
    for (unsigned i = 0; i < n; i++) {
        int64_t len, vlen = 0;
        unsigned char *key = lpGet(p, &len, kbuf), *value = NULL;
        if (arity == 2) {
            p = lpNext(lp, p);
            value = lpGet(p, &vlen, vbuf);
        }
        builderAdd(&b, key, len, value, vlen);
        p = lpNext(lp, p);
    }
    builderFlush(&b);
    robj *block = createObject(o->type, b.lp);
    block->encoding = OBJ_ENCODING_INTERNPACK;
    insertPart(parts, source, block);
    if (parts->unknown_count) parts->count += n;
    lpTruncateTail(lp, first, n * arity);
    internPartsRefresh(o, source);
    if (!lpFirst(lp)) internPartsDrop(o, source);
    return true;
}

internPart *internPartsFind(const robj *o, const char *key, size_t len) {
    /* Native listpack searches take a 32-bit length. A larger query cannot
     * match any member and must not be truncated to a matching prefix. */
    if ((uint32_t)len != len) return NULL;
    internParts *parts = objectGetVal(o);
    for (internPart *p = parts->head; p; p = p->next) {
        robj *obj = p->object;
        if (obj->encoding == OBJ_ENCODING_INTERNPACK) {
            internPackCursor c = {0};
            if (internPackFind(obj, key, len, &c)) return p;
        } else {
            unsigned char *lp = objectGetVal(obj), *first = lpFirst(lp);
            if (first && lpFind(lp, first, (unsigned char *)key, len, o->type == OBJ_HASH)) return p;
        }
    }
    return NULL;
}

internPart *internPartsAppend(robj *o) {
    internParts *parts = objectGetVal(o);
    internPart *p = parts->tail;
    if (p && p != parts->source) {
        size_t n = o->type == OBJ_HASH ? hashTypeLength(p->object) : setTypeSize(p->object);
        if (n < BLOCK_ITEMS) return p;
    }
    robj *block = createObject(o->type, lpNew(0));
    block->encoding = OBJ_ENCODING_LISTPACK;
    return insertPart(parts, p, block);
}

unsigned char *internPartsPlain(const robj *o) {
    internParts *parts = objectGetVal(o);
    unsigned char *lp = lpNew(partsPlainSize(parts));
    for (internPart *p = parts->head; p; p = p->next) {
        robj *obj = p->object;
        unsigned char *part = obj->encoding == OBJ_ENCODING_INTERNPACK ? internPackPlain(obj) : objectGetVal(obj);
        lpAppendPayload(lp, part);
        if (obj->encoding == OBJ_ENCODING_INTERNPACK) lpFree(part);
    }
    if (parts->volatile_count) {
        unsigned char enc[LP_MAX_INT_ENCODING_LEN];
        uint64_t enclen;
        lpEncodeIntegerGetType(parts->volatile_count, enc, &enclen);
        lp = lpInsertMetadata(lp, enc, enclen, lpStart(lp), LP_BEFORE, NULL);
    }
    return lp;
}

void internPartsFree(const robj *o) {
    internParts *parts = objectGetVal(o);
    if (intern_is_main && !server.in_fork_child &&
        (parts->unknown_count || parts->count >= INTERN_PACK_MAX_ITEMS ||
         (parts->source && zmalloc_size(objectGetVal(parts->source->object)) > 8192))) {
        /* Drop the owner's header immediately. A large segmented allocation
         * has many leaf holders, even when deleted by synchronous DEL. */
        robj *work = createObject(o->type, objectGetVal(o));
        work->encoding = OBJ_ENCODING_INTERNPARTS;
        lazyfreeScheduleObject(work);
        return;
    }
    internPart *p = parts->head;
    while (p) {
        internPart *next = p->next;
        decrRefCount(p->object);
        zfree(p);
        p = next;
    }
    zfree(parts);
}

/* Defragment one owner node per visit. A source allocation still draining
 * its native tail can be arbitrarily large, so leave that allocation pinned. */
void internPartsDefrag(robj *o, void *(*move)(void *)) {
    internParts *parts = objectGetVal(o), *moved = move(parts);
    if (moved) {
        parts = moved;
        objectSetVal(o, parts);
    }
    internPart *p = parts->defrag ? parts->defrag : parts->head;
    if (!p) return;
    internPart *next = p->next, *prev = p->prev;
    bool source = p == parts->source;
    internPart *node = move(p);
    if (node) {
        if (next)
            next->prev = node;
        else
            parts->tail = node;
        if (prev)
            prev->next = node;
        else
            parts->head = node;
        if (source) parts->source = node;
        p = node;
    }
    parts->defrag = next;
    robj *obj = move(p->object);
    if (obj) p->object = obj;
    unsigned char *lp = objectGetVal(p->object);
    if (zmalloc_size(lp) <= 8192) {
        unsigned char *newlp = move(lp);
        if (newlp) objectSetVal(p->object, newlp);
    }
}

size_t internPartsMemUsage(const robj *o) {
    internParts *parts = objectGetVal(o);
    size_t size = zmalloc_size(parts);
    for (internPart *p = parts->head; p; p = p->next) {
        size += zmalloc_size(p) + zmalloc_size(p->object);
        size += p->object->encoding == OBJ_ENCODING_INTERNPACK ? internPackMemUsage(p->object) : zmalloc_size(objectGetVal(p->object));
    }
    return size;
}

robj *internPartsDup(robj *o) {
    if (!intern_is_main || !intern_state.enabled || server.in_fork_child) {
        robj *dup = createObject(o->type, internPartsPlain(o));
        dup->encoding = OBJ_ENCODING_LISTPACK;
        return dup;
    }
    internParts *from = objectGetVal(o), *to = zcalloc(sizeof(*to));
    robj *dup = createObject(o->type, to);
    dup->encoding = OBJ_ENCODING_INTERNPARTS;
    to->count = from->count;
    to->unknown_count = from->unknown_count;
    to->volatile_count = from->volatile_count;
    for (internPart *p = from->head; p; p = p->next) {
        robj *obj = o->type == OBJ_HASH ? hashTypeDup(p->object) : setTypeDup(p->object);
        internPart *node = insertPart(to, to->tail, obj);
        if (p == from->source) to->source = node;
    }
    return dup;
}

static int internHashSetSingle(robj *o, sds field, sds value, mstime_t expiry, int flags,
                               bool *expired_overwritten, bool offer_pack) {
    if ((o->encoding == OBJ_ENCODING_INTERNPACK || o->encoding == OBJ_ENCODING_LISTPACK) &&
        (sdslen(field) > server.hash_max_listpack_value || sdslen(value) > server.hash_max_listpack_value))
        hashTypeConvert(o, OBJ_ENCODING_HASHTABLE);
    if (o->encoding == OBJ_ENCODING_LISTPACK && unlikely(intern_state.enabled) && offer_pack &&
        expiry == EXPIRY_NONE && sdslen(field) <= INTERN_PACK_MAX_STRING &&
        sdslen(value) <= INTERN_PACK_MAX_STRING) {
        if (!lpFirst(objectGetVal(o)))
            o->encoding = OBJ_ENCODING_INTERNPACK;
        else
            internPackTryEncode(o);
    }
    if (o->encoding == OBJ_ENCODING_INTERNPACK &&
        (expiry != EXPIRY_NONE || sdslen(field) > INTERN_PACK_MAX_STRING ||
         sdslen(value) > INTERN_PACK_MAX_STRING || internPackExceeds(o, INTERN_PACK_MAX_ITEMS - 1))) {
        internPackMaterialize(o);
    }
    if (o->encoding == OBJ_ENCODING_INTERNPACK) {
        int update = internPackSet(o, field, sdslen(field), value);
        if (server.hash_max_listpack_entries < INTERN_PACK_MAX_ITEMS && internPackExceeds(o, server.hash_max_listpack_entries))
            hashTypeConvert(o, OBJ_ENCODING_HASHTABLE);
        if (flags & HASH_SET_TAKE_FIELD) sdsfree(field);
        if (flags & HASH_SET_TAKE_VALUE) sdsfree(value);
        if (expired_overwritten) *expired_overwritten = false;
        return update;
    }
    serverAssert(o->encoding == OBJ_ENCODING_LISTPACK || o->encoding == OBJ_ENCODING_HASHTABLE);
    return hashTypeSetNative(o, field, value, expiry, flags, expired_overwritten, offer_pack);
}

void internHashAllowSymbols(hashtable *ht) {
    hashtableType *type = hashtableGetType(ht);
    if (!type->entryGetKey) hashtableSetType(ht, &hashTableTypes[1][type->validateEntry != NULL]);
}

int internHashSet(robj *o, sds field, sds value, mstime_t expiry, int flags, bool *expired_overwritten) {
    if (unlikely(intern_state.enabled)) internPartsTryStart(o);
    if (o->encoding != OBJ_ENCODING_INTERNPARTS)
        return internHashSetSingle(o, field, value, expiry, flags, expired_overwritten, true);
    size_t count = internPartsLength(o);
    if (sdslen(field) > server.hash_max_listpack_value || sdslen(value) > server.hash_max_listpack_value ||
        count > server.hash_max_listpack_entries) {
        hashTypeConvert(o, OBJ_ENCODING_HASHTABLE);
        return internHashSetSingle(o, field, value, expiry, flags, expired_overwritten, true);
    }
    internPartsStep(o);
    internPart *p = internPartsFind(o, field, sdslen(field));
    if (!p) {
        if (count >= server.hash_max_listpack_entries) {
            hashTypeConvert(o, OBJ_ENCODING_HASHTABLE);
            return internHashSetSingle(o, field, value, expiry, flags, expired_overwritten, true);
        }
        p = internPartsAppend(o);
        internPartsCount(o, p, 1);
    }
    long long old = hashTypeVolatileCount(p->object);
    int ret = internHashSetSingle(p->object, field, value, expiry, flags, expired_overwritten,
                                p != ((internParts *)objectGetVal(o))->source);
    internPartsRefresh(o, p);
    ((internParts *)objectGetVal(o))->volatile_count += hashTypeVolatileCount(p->object) - old;
    return ret;
}

int internHashSetArgs(robj *o, robj **argv, int argc, int *expired_overwritten) {
    int created = 0;
    for (int i = 0; i < argc; i += 2) {
        bool expired;
        created += !internHashSet(o, objectGetVal(argv[i]), objectGetVal(argv[i + 1]), EXPIRY_NONE, HASH_SET_COPY, &expired);
        *expired_overwritten += expired;
    }
    return created;
}

int internHashNext(hashTypeIterator *hi) {
    if (hi->encoding == OBJ_ENCODING_INTERNPARTS) {
        while (hi->parts.part) {
            if (!hi->parts.iter) {
                hi->parts.iter = zmalloc(sizeof(*hi));
                hashTypeInitIterator(hi->parts.part->object, hi->parts.iter);
                ((hashTypeIterator *)hi->parts.iter)->iterator_type = hi->iterator_type;
            }
            if (hashTypeNext(hi->parts.iter) == C_OK) return C_OK;
            hashTypeResetIterator(hi->parts.iter);
            zfree(hi->parts.iter);
            hi->parts.iter = NULL;
            hi->parts.part = hi->parts.part->next;
        }
        return C_ERR;
    }
    if (hi->encoding == OBJ_ENCODING_INTERNPACK) {
        return hi->iterator_type != HASH_ITER_VOLATILE && internPackNext(hi->subject, &hi->pack) ? C_OK : C_ERR;
    }
    serverPanic("Unknown hash encoding");
}
