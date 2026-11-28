// SPDX-License-Identifier: MIT
/* Test-only plugin that tries to register an op from on_batch instead of its
 * factory. The scan-time host must refuse: registration is a load-time
 * concern, so an op registered here would land after ordering, the prune and
 * the planner, and whether a peer saw it would depend on worker timing. The
 * plugin records the refusal so the test can assert it was refused rather
 * than silently accepted.
 */

#include <plugins/c_api_plugin_parts.h>

#define OP_NAME "scan_registers_op.late"

/* Never called: the registration it belongs to is refused. Kept free of any
   engine symbol so this fixture needs no dataframe link. */
static int64_t late(const dftu_series* v) {
    (void)v;
    return 0;
}

static const dftu_op_desc g_op = {OP_NAME, DFTU_OP_SIG(I64, SERIES, NONE, NONE),
                                  (dftu_op_generic_fn)&late};

static int64_t g_refused;

static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                            const dftu_dataframe* df,
                            const dftu_plugin_host* host) {
    const dftu_svc_ops* ops =
        (const dftu_svc_ops*)host->get_service(host->h, DFTU_SVC_OPS);
    (void)df;
    if (ops && ops->register_op && ops->register_op(ctx, host->h, &g_op) < 0)
        *(int64_t*)slice = 1;
    return DFTU_OK;
}

static dftu_status merge(dftu_ctx* ctx, void* into, void* other) {
    (void)ctx;
    if (*(int64_t*)other) *(int64_t*)into = 1;
    return DFTU_OK;
}

DFTRACER_UTILS_TEST_FINALIZE_TOTAL("scan_register_refused", g_refused)

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("scan_registers_op", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    (void)ctx;
    (void)h;
    (void)config;
    return dftu_test_fold_plugin(&g_plugin, dftu_test_count_slice, on_batch,
                                 merge, on_finalize, dftu_test_free, out);
}
