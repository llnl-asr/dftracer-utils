// SPDX-License-Identifier: MIT
/* Test-only plugin whose index extension has neither step nor step_column, so
 * the host refuses to register it and the plugin fails to load. */

#include <plugins/c_api_index_plugin.h>

static dftu_status make_builder(dftu_ctx* ctx, void* self, void** out) {
    (void)ctx;
    (void)self;
    *out = NULL;
    return DFTU_OK;
}
static dftu_status finish_granule(dftu_ctx* ctx, void* b, uint64_t granule,
                                  const dftu_index_out* out) {
    (void)ctx;
    (void)b;
    (void)granule;
    (void)out;
    return DFTU_OK;
}
static dftu_status compile(dftu_ctx* ctx, void* self,
                           const dftu_index_leaf* leaf, void** out) {
    (void)ctx;
    (void)self;
    (void)leaf;
    *out = NULL;
    return DFTU_OK;
}
static int may_match(void* h, const uint8_t* p, uint64_t n) {
    (void)h;
    (void)p;
    (void)n;
    return 1;
}

static dftu_index_extension g_ext;
static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("index_no_step", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    const dftu_svc_index* index = dftu_test_index_service(h);
    dftu_status st;
    (void)config;
    if (!index)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no index service at load");
    g_ext = dftu_test_index_extension(1, make_builder, finish_granule, compile,
                                      may_match);
    st = index->register_extension(ctx, h->h, "index_no_step.none", &g_ext,
                                   NULL);
    if (st < 0) return st;
    return dftu_test_bare_plugin(&g_plugin, NULL, out);
}
