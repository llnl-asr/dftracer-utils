// SPDX-License-Identifier: MIT
/* Test-only plugin whose factory registers a dataframe op at load and then
 * runs that op during the scan. Proves registration from the factory happens
 * early enough to matter: the op is in the registry before the first batch,
 * not after it.
 */

#include <plugins/c_api_plugin_parts.h>

#define OP_NAME "factory_registers_op.double_rows"

static int64_t double_rows(const dftu_series* v) {
    return 2 * (int64_t)dftu_series_length(v);
}

static const dftu_op_desc g_op = {OP_NAME, DFTU_OP_SIG(I64, SERIES, NONE, NONE),
                                  (dftu_op_generic_fn)&double_rows};

static int64_t g_total;

static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                            const dftu_dataframe* df,
                            const dftu_plugin_host* host) {
    const dftu_svc_ops* ops =
        (const dftu_svc_ops*)host->get_service(host->h, DFTU_SVC_OPS);
    dftu_series* dur = dftu_dataframe_column(df, "dur");
    dftu_scalar r;
    dftu_status st;
    if (!ops || !dur) return DFTU_OK;
    st = ops->run_aggregate(ctx, host->h, OP_NAME,
                            (const dftu_series* const*)&dur, 1, NULL, &r);
    if (st >= 0) *(int64_t*)slice += r.value.i;
    dftu_series_free(dur);
    return st;
}

DFTRACER_UTILS_TEST_FINALIZE_TOTAL("doubled_rows", g_total)

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("factory_registers_op", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    const dftu_svc_ops* ops;
    (void)config;
    ops = (const dftu_svc_ops*)h->get_service(h->h, DFTU_SVC_OPS);
    if (!ops || !ops->register_op)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no op registry at load");
    /* The op registry is process-global, so a second load of this plugin in
       the same process finds the name taken; either way it is registered. */
    if (ops->register_op(ctx, h->h, &g_op) < 0 && !ops->find(h->h, OP_NAME))
        return dftu_fail(ctx, DFTU_E_INVALID, "op registration refused");

    return dftu_test_fold_plugin(&g_plugin, dftu_test_count_slice, on_batch,
                                 dftu_test_sum_merge, on_finalize,
                                 dftu_test_free, out);
}
