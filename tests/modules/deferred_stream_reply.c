/* Test module that holds a client whose stream command notified, so the
 * command's reply builds up in the client's deferred reply buffer.
 *
 * The module subscribes to NOTIFY_STREAM keyspace notifications. After
 * DEFERRED_STREAM.ARM <ms>, the next stream notification blocks the notifying
 * client and a thread unblocks it <ms> milliseconds later. The reply callback
 * replies +unblocked. XREADGROUP for a new consumer notifies before it emits
 * its entries, so the entries go into the deferred reply buffer. */

#include "valkeymodule.h"
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>

static int armed = 0;
static long long delay_ms = 0;

static void *UnblockThread(void *arg) {
    ValkeyModuleBlockedClient *bc = arg;
    usleep(delay_ms * 1000);
    ValkeyModule_UnblockClient(bc, NULL);
    return NULL;
}

static int ReplyCallback(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);
    ValkeyModule_ReplyWithSimpleString(ctx, "unblocked");
    return VALKEYMODULE_OK;
}

static int OnKeyspaceNotification(ValkeyModuleCtx *ctx, int type, const char *event, ValkeyModuleString *key) {
    VALKEYMODULE_NOT_USED(type);
    VALKEYMODULE_NOT_USED(event);
    VALKEYMODULE_NOT_USED(key);

    if (!armed) return VALKEYMODULE_OK;
    armed = 0;

    ValkeyModuleBlockedClient *bc = ValkeyModule_BlockClient(ctx, ReplyCallback, NULL, NULL, 0);
    if (!bc) return VALKEYMODULE_OK;

    pthread_t tid;
    if (pthread_create(&tid, NULL, UnblockThread, bc) != 0) {
        ValkeyModule_UnblockClient(bc, NULL);
    } else {
        pthread_detach(tid);
    }
    return VALKEYMODULE_OK;
}

/* DEFERRED_STREAM.ARM <ms> */
static int CmdArm(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    if (argc != 2) return ValkeyModule_WrongArity(ctx);
    long long ms;
    if (ValkeyModule_StringToLongLong(argv[1], &ms) != VALKEYMODULE_OK || ms < 0)
        return ValkeyModule_ReplyWithError(ctx, "ERR invalid delay");
    delay_ms = ms;
    armed = 1;
    ValkeyModule_ReplyWithSimpleString(ctx, "OK");
    return VALKEYMODULE_OK;
}

int ValkeyModule_OnLoad(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    VALKEYMODULE_NOT_USED(argv);
    VALKEYMODULE_NOT_USED(argc);

    if (ValkeyModule_Init(ctx, "deferred_stream", 1, VALKEYMODULE_APIVER_1) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_SubscribeToKeyspaceEvents(ctx, VALKEYMODULE_NOTIFY_STREAM, OnKeyspaceNotification) !=
        VALKEYMODULE_OK)
        return VALKEYMODULE_ERR;

    if (ValkeyModule_CreateCommand(ctx, "deferred_stream.arm", CmdArm, "", 0, 0, 0) == VALKEYMODULE_ERR)
        return VALKEYMODULE_ERR;

    return VALKEYMODULE_OK;
}
