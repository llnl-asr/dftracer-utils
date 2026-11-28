// SPDX-License-Identifier: MIT
/* Test-only plugin whose factory registers a UDF named like a built-in duql
 * function, which the host must refuse so the load fails with a message. */

#include <plugins/c_api_ops_plugin.h>

static dftu_status exec_none(dftu_ctx* ctx, void* bound,
                             const dftu_series* const* args, uint32_t n,
                             uint64_t rows, dftu_series** out) {
    (void)bound;
    (void)args;
    (void)n;
    (void)rows;
    (void)out;
    return dftu_fail(ctx, DFTU_E_INTERNAL, "never runs");
}

static const dftu_udf_desc CLASH = {sizeof(dftu_udf_desc), "abs",     0,   1, 1,
                                    dftu_test_bind_i64,    exec_none, NULL};

DFTRACER_UTILS_TEST_OPS_PLUGIN("udf_clash_plugin", dftu_test_register_udfs,
                               &CLASH, 1, NULL)
