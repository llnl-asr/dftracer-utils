// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_OPS_PLUGIN_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_OPS_PLUGIN_H

/* The load steps and value helpers of the C UDF and UDAF plugins. */
#include <plugins/c_api_plugin_parts.h>

/* A bind that accepts any argument and gives Int64. */
static inline dftu_status dftu_test_bind_i64(
    dftu_ctx* ctx, void* self, const dftu_type_info* args, uint32_t n,
    const dftu_scalar* const* consts, dftu_type_info* out, void** bound) {
    (void)ctx;
    (void)self;
    (void)args;
    (void)n;
    (void)consts;
    (void)bound;
    out->struct_size = sizeof(*out);
    out->id = DFTU_TYPE_INT64;
    return DFTU_OK;
}

/* Defines NAME to register `n` descriptors of type DESC with the ops service's
 * SLOT, failing the load with TEXT when there is none. */
#define DFTRACER_UTILS_TEST_REGISTER_DESCS(NAME, DESC, SLOT, TEXT)        \
    static inline dftu_status NAME(dftu_ctx* ctx, dftu_plugin_host* h,    \
                                   const DESC* descs, size_t n) {         \
        const dftu_svc_ops* ops =                                         \
            (const dftu_svc_ops*)h->get_service(h->h, DFTU_SVC_OPS);      \
        if (!ops || !ops->SLOT)                                           \
            return dftu_fail(ctx, DFTU_E_UNSUPPORTED, TEXT);              \
        for (size_t i = 0; i < n; ++i) {                                  \
            const dftu_status st = ops->SLOT(ctx, h->h, &descs[i], NULL); \
            if (st < 0) return st;                                        \
        }                                                                 \
        return DFTU_OK;                                                   \
    }

DFTRACER_UTILS_TEST_REGISTER_DESCS(dftu_test_register_udfs, dftu_udf_desc,
                                   register_udf, "no udf registry at load")
DFTRACER_UTILS_TEST_REGISTER_DESCS(dftu_test_register_udafs, dftu_udaf_desc,
                                   register_udaf, "no udaf registry at load")

/* Defines a plugin NAME that registers COUNT descriptors with REGISTER and has
 * no fold; DESTROY may be NULL. */
#define DFTRACER_UTILS_TEST_OPS_PLUGIN(NAME, REGISTER, DESCS, COUNT, DESTROY) \
    static dftu_plugin g_plugin;                                              \
    DFTU_PLUGIN_INFO(NAME, "1.0")                                             \
    DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(                           \
        dftu_ctx* ctx, dftu_plugin_host* h, const dftu_value* config,         \
        dftu_plugin** out) {                                                  \
        (void)config;                                                         \
        const dftu_status st = REGISTER(ctx, h, DESCS, COUNT);                \
        if (st < 0) return st;                                                \
        return dftu_test_bare_plugin(&g_plugin, DESTROY, out);                \
    }

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_OPS_PLUGIN_H
