// SPDX-License-Identifier: MIT
/* Test-only plugin whose factory registers a UDAF with a state that is not
 * plain bytes and has no serialize pair, which the host must refuse so the
 * load fails with a message. */

#include <plugins/c_api_ops_plugin.h>

static void init_none(void* bound, void* const* states, uint64_t n) {
    (void)bound;
    (void)states;
    (void)n;
}

static dftu_status update_none(dftu_ctx* ctx, void* bound, void* const* states,
                               const dftu_series* const* args, uint32_t nargs,
                               uint64_t rows) {
    (void)ctx;
    (void)bound;
    (void)states;
    (void)args;
    (void)nargs;
    (void)rows;
    return DFTU_OK;
}

static dftu_status combine_none(dftu_ctx* ctx, void* bound, void* const* into,
                                void* const* from, uint64_t n) {
    (void)ctx;
    (void)bound;
    (void)into;
    (void)from;
    (void)n;
    return DFTU_OK;
}

static dftu_status finalize_none(dftu_ctx* ctx, void* bound,
                                 void* const* states, uint64_t n,
                                 dftu_series** out) {
    (void)bound;
    (void)states;
    (void)n;
    (void)out;
    return dftu_fail(ctx, DFTU_E_INTERNAL, "never runs");
}

static void destroy_none(void* bound, void* const* states, uint64_t n) {
    (void)bound;
    (void)states;
    (void)n;
}

static const dftu_udaf_desc BAD = {sizeof(dftu_udaf_desc),
                                   "ubad",
                                   0,
                                   1,
                                   1,
                                   8,
                                   8,
                                   dftu_test_bind_i64,
                                   init_none,
                                   update_none,
                                   combine_none,
                                   finalize_none,
                                   destroy_none,
                                   NULL,
                                   NULL,
                                   NULL,
                                   NULL,
                                   NULL};

DFTRACER_UTILS_TEST_OPS_PLUGIN("udaf_bad_plugin", dftu_test_register_udafs,
                               &BAD, 1, NULL)
