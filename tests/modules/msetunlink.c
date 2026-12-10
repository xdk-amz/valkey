/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "valkeymodule.h"

static ValkeyModuleType *type;
static int expirations_set;

/* Each value names the companion key that should expire when the value is unlinked. */
static void expireCompanion(ValkeyModuleKeyOptCtx *opt, const void *value) {
    ValkeyModuleCtx *ctx = ValkeyModule_GetThreadSafeContext(NULL);
    ValkeyModule_SelectDb(ctx, ValkeyModule_GetDbIdFromOptCtx(opt));
    ValkeyModuleKey *companion = ValkeyModule_OpenKey(ctx, (ValkeyModuleString *)value, VALKEYMODULE_WRITE);
    if (ValkeyModule_SetExpire(companion, 60000) == VALKEYMODULE_OK) expirations_set++;
    ValkeyModule_CloseKey(companion);
    ValkeyModule_FreeThreadSafeContext(ctx);
}

static void freeCompanion(void *value) {
    ValkeyModule_FreeString(NULL, value);
}

static int arm(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 3) return ValkeyModule_WrongArity(ctx);
    ValkeyModuleKey *key = ValkeyModule_OpenKey(ctx, argv[1], VALKEYMODULE_WRITE);
    ValkeyModuleString *companion = ValkeyModule_CreateStringFromString(NULL, argv[2]);
    ValkeyModule_Assert(ValkeyModule_ModuleTypeSetValue(key, type, companion) == VALKEYMODULE_OK);
    ValkeyModule_CloseKey(key);
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    /* Keep the callbacks mapped when a second load of this library fails. */
    if (argc == 0) return ValkeyModule_Init(ctx, "msetunlinkresident", 1, VALKEYMODULE_APIVER_1);
    if (ValkeyModule_Init(ctx, "msetunlink", 1, VALKEYMODULE_APIVER_1) != VALKEYMODULE_OK || (argc != 2 && argc != 3))
        return VALKEYMODULE_ERR;
    ValkeyModuleTypeMethods methods = {
        .version = VALKEYMODULE_TYPE_METHOD_VERSION,
        .free = freeCompanion,
        .unlink2 = expireCompanion,
    };
    type = ValkeyModule_CreateDataType(ctx, "msetunlnk", 0, &methods);
    if (!type || ValkeyModule_CreateCommand(ctx, "msetunlink.arm", arm, "write", 1, 2, 1) != VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;

    ValkeyModule_AutoMemory(ctx);
    ValkeyModuleCallReply *reply = ValkeyModule_Call(ctx, "msetunlink.arm", "ss", argv[0], argv[1]);
    ValkeyModule_Assert(reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_STRING);
    if (argc == 3) {
        /* Leave both the trigger and its control in the database after OnLoad fails. */
        reply = ValkeyModule_Call(ctx, "msetunlink.arm", "ss", argv[2], argv[1]);
        ValkeyModule_Assert(reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_STRING);
        return VALKEYMODULE_ERR;
    }
    reply = ValkeyModule_Call(ctx, "MSET", "scsc", argv[0], "first", argv[1], "second");
    ValkeyModule_Assert(reply && ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_STRING);
    return expirations_set == 1 ? VALKEYMODULE_OK : VALKEYMODULE_ERR;
}
