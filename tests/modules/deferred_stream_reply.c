/* Test module that holds a client whose stream command notified, so the
 * command's reply builds up in the client's deferred reply buffer.
 *
 * The module subscribes to NOTIFY_STREAM keyspace notifications. After
 * DEFERRED_STREAM.ARM <ms>, the next stream notification blocks the notifying
 * client and a main-thread timer unblocks it <ms> milliseconds later. The
 * reply callback replies +unblocked. XREADGROUP for a new consumer notifies
 * before it emits its entries, so the entries go into the deferred reply
 * buffer.
 *
 * Each block gets its own timer, with the delay fixed when the timer is
 * created, so a later ARM cannot change it. No thread runs module code, and
 * the server refuses MODULE UNLOAD while a timer is pending or a client is
 * blocked, so a completed trial leaves nothing running in the module. */

#include "valkeymodule.h"

static int armed = 0;
static long long delay_ms = 0;

/* Main thread: the block's delay has passed. */
static void UnblockTimer(ValkeyModuleCtx *ctx, void *data) {
    VALKEYMODULE_NOT_USED(ctx);
    ValkeyModule_UnblockClient((ValkeyModuleBlockedClient *)data, NULL);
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

    /* The period is copied into the timer now, so this block keeps the delay
     * armed for it. */
    ValkeyModule_CreateTimer(ctx, delay_ms, UnblockTimer, bc);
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
