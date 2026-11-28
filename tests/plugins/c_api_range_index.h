// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_RANGE_INDEX_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_RANGE_INDEX_H

/* A min/max index over values of DFTRACER_UTILS_TEST_RANGE_VALUE, which the
 * plugin defines before it includes this header. Its builder struct starts with
 * a dftu_test_ranges. */
#include <plugins/c_api_index_plugin.h>

typedef struct {
    DFTRACER_UTILS_TEST_RANGE_VALUE min;
    DFTRACER_UTILS_TEST_RANGE_VALUE max;
    uint64_t n;
} dftu_test_range;

typedef struct {
    dftu_test_range chunk;
    dftu_test_range file;
} dftu_test_ranges;

typedef struct {
    int32_t op;
    DFTRACER_UTILS_TEST_RANGE_VALUE value;
    uint64_t hash; /* for an equality probe by value hash */
} dftu_test_probe;

static inline void dftu_test_range_add(dftu_test_ranges* r,
                                       DFTRACER_UTILS_TEST_RANGE_VALUE v) {
    dftu_test_range* const both[] = {&r->chunk, &r->file};
    for (int i = 0; i < 2; ++i) {
        if (both[i]->n == 0 || v < both[i]->min) both[i]->min = v;
        if (both[i]->n == 0 || v > both[i]->max) both[i]->max = v;
        ++both[i]->n;
    }
}

static inline dftu_status dftu_test_range_granule(dftu_ctx* ctx, void* b,
                                                  uint64_t granule,
                                                  const dftu_index_out* out) {
    dftu_test_ranges* r = (dftu_test_ranges*)b;
    (void)ctx;
    (void)granule;
    out->append(out->self, &r->chunk, sizeof(r->chunk));
    memset(&r->chunk, 0, sizeof(r->chunk));
    return DFTU_OK;
}

static inline dftu_status dftu_test_range_file(dftu_ctx* ctx, void* b,
                                               const dftu_index_out* out) {
    const dftu_test_ranges* r = (const dftu_test_ranges*)b;
    (void)ctx;
    out->append(out->self, &r->file, sizeof(r->file));
    return DFTU_OK;
}

/* A probe for a comparison on the range; leaves *out NULL for other ops. */
static inline dftu_status dftu_test_range_probe(
    dftu_ctx* ctx, const dftu_index_leaf* leaf,
    DFTRACER_UTILS_TEST_RANGE_VALUE value, void** out) {
    dftu_status st;
    if (leaf->op != DFTU_INDEX_EQ && leaf->op != DFTU_INDEX_LT &&
        leaf->op != DFTU_INDEX_LE && leaf->op != DFTU_INDEX_GT &&
        leaf->op != DFTU_INDEX_GE)
        return DFTU_OK;
    st = dftu_test_calloc(ctx, sizeof(dftu_test_probe), out);
    if (st < 0) return st;
    ((dftu_test_probe*)*out)->op = leaf->op;
    ((dftu_test_probe*)*out)->value = value;
    return DFTU_OK;
}

static inline int dftu_test_range_may_match(void* h, const uint8_t* p,
                                            uint64_t n) {
    const dftu_test_probe* c = (const dftu_test_probe*)h;
    dftu_test_range r;
    if (n != sizeof(r)) return 1;
    memcpy(&r, p, sizeof(r));
    if (r.n == 0) return 0;
    switch (c->op) {
        case DFTU_INDEX_EQ:
            return r.min <= c->value && c->value <= r.max;
        case DFTU_INDEX_LT:
            return r.min < c->value;
        case DFTU_INDEX_LE:
            return r.min <= c->value;
        case DFTU_INDEX_GT:
            return r.max > c->value;
        case DFTU_INDEX_GE:
            return r.max >= c->value;
        default:
            return 1;
    }
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_RANGE_INDEX_H
