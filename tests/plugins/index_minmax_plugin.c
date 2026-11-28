// SPDX-License-Identifier: MIT
/* Test-only plugin registering the index extension "index_minmax.range": per
 * chunk and per file, the min and max of the top-level number "v" (the key is
 * found by text, which the test data allows). Comparisons on "v" prune
 * through it. The config key "version" sets the extension version.
 */

#define DFTRACER_UTILS_TEST_RANGE_VALUE double
#include <plugins/c_api_range_index.h>

/* Set from the config "fail_step": step then fails, to show the host reports
   a failed step with the plugin's message. */
static int g_fail_step;

static dftu_status make_builder(dftu_ctx* ctx, void* self, void** out) {
    (void)self;
    return dftu_test_calloc(ctx, sizeof(dftu_test_ranges), out);
}

static dftu_status step(dftu_ctx* ctx, void* b, const dftu_bytes* lines,
                        uint64_t n) {
    dftu_test_ranges* r = (dftu_test_ranges*)b;
    if (g_fail_step)
        return dftu_fail(ctx, DFTU_E_PARSE, "index_minmax: refused a chunk");
    static const char KEY[] = "\"v\":";
    for (uint64_t i = 0; i < n; ++i) {
        const char* p = (const char*)lines[i].data;
        const char* end = p + lines[i].len;
        for (; p + sizeof(KEY) - 1 <= end; ++p) {
            if (memcmp(p, KEY, sizeof(KEY) - 1) != 0) continue;
            char* num_end;
            double v = strtod(p + sizeof(KEY) - 1, &num_end);
            if (num_end != p + sizeof(KEY) - 1) {
                dftu_test_range_add(r, v);
            }
            break;
        }
    }
    return DFTU_OK;
}

static dftu_status compile(dftu_ctx* ctx, void* self,
                           const dftu_index_leaf* leaf, void** out) {
    (void)self;
    *out = NULL;
    if (!dftu_test_leaf_on(leaf, "v") || (leaf->value->kind != DFTU_VAL_I64 &&
                                          leaf->value->kind != DFTU_VAL_F64))
        return DFTU_OK;
    return dftu_test_range_probe(ctx, leaf, dftu_as_f64(leaf->value, 0), out);
}

static dftu_index_extension g_ext;

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("index_minmax", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    const dftu_svc_index* index = dftu_test_index_service(h);
    dftu_status st;
    if (!index)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no index service at load");
    g_ext = dftu_test_index_extension(
        (uint32_t)dftu_as_i64(dftu_obj_get(config, "version"), 1), make_builder,
        dftu_test_range_granule, compile, dftu_test_range_may_match);
    g_fail_step = dftu_as_bool(dftu_obj_get(config, "fail_step"), 0);
    g_ext.step = step;
    g_ext.finish_file = dftu_test_range_file;
    g_ext.file_may_match = dftu_test_range_may_match;
    st = index->register_extension(ctx, h->h, "index_minmax.range", &g_ext,
                                   NULL);
    if (st < 0) return st;

    return dftu_test_fold_plugin(
        &g_plugin, dftu_test_byte_slice, dftu_test_ignore_batch,
        dftu_test_ignore_merge, dftu_test_ignore_finalize, dftu_test_free, out);
}
