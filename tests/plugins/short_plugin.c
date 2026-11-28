// SPDX-License-Identifier: MIT
/* Test-only plugin whose dftu_plugin record stops before the last optional
 * callback, transform. The host copies only the declared prefix into a zeroed
 * record, so transform stays NULL and the fold still runs through on_batch.
 */

#include <plugins/c_api_plugin_parts.h>
#include <stddef.h>

static int64_t g_total;

static dftu_status on_batch(dftu_ctx* ctx, void* slice,
                            const dftu_dataframe* df,
                            const dftu_plugin_host* host) {
    (void)ctx;
    (void)host;
    *(int64_t*)slice += dftu_dataframe_num_rows(df);
    return DFTU_OK;
}

DFTRACER_UTILS_TEST_FINALIZE_TOTAL("seen_rows", g_total)

static dftu_status transform_should_not_run(dftu_ctx* ctx, void* slice,
                                            const dftu_dataframe* df,
                                            const dftu_plugin_host* host,
                                            dftu_dataframe** out) {
    (void)ctx;
    (void)slice;
    (void)df;
    (void)host;
    (void)out;
    abort();
}

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("short_plugin", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    (void)ctx;
    (void)h;
    (void)config;
    dftu_test_fold_plugin(&g_plugin, dftu_test_count_slice, on_batch,
                          dftu_test_sum_merge, on_finalize, dftu_test_free,
                          out);
    g_plugin.struct_size = (uint32_t)offsetof(dftu_plugin, transform);
    /* Past the declared size: the host must read only the checked prefix. */
    g_plugin.transform = transform_should_not_run;
    return DFTU_OK;
}
