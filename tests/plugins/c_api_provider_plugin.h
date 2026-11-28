// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_PROVIDER_PLUGIN_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_PROVIDER_PLUGIN_H

/* A source of the rows id 1..DFTU_TEST_ROWS and v = 10 * id, a pass-through
 * node and the registration steps of the C provider plugins. */
#include <plugins/c_api_plugin_parts.h>
#include <string.h>

enum { DFTU_TEST_ROWS = 6, DFTU_TEST_MORSEL = 3 };

static const char* DFTU_TEST_ID_V[] = {"id", "v"};

static inline dftu_status dftu_test_id_v_schema(dftu_ctx* ctx, void* self,
                                                const char* const** out_names,
                                                int32_t* out_count) {
    (void)ctx;
    (void)self;
    *out_names = DFTU_TEST_ID_V;
    *out_count = 2;
    return DFTU_OK;
}

typedef struct {
    int64_t next_row;
    int64_t min_id; /* rows with id <= min_id are skipped */
    int counting;   /* counts `morsels` and `rows` */
    int n_columns;
    int columns[2];
} dftu_test_id_v_cursor;

static inline dftu_status dftu_test_id_v_next(dftu_ctx* ctx, void* self,
                                              int64_t max_rows,
                                              dftu_dataframe** out,
                                              dftu_task** pending) {
    dftu_test_id_v_cursor* cur = (dftu_test_id_v_cursor*)self;
    int64_t ids[DFTU_TEST_MORSEL];
    int64_t values[DFTU_TEST_MORSEL];
    const char* names[2];
    dftu_series* cols[2];
    int64_t n = 0;
    int c;
    (void)max_rows;
    (void)pending;
    while (n == 0 && cur->next_row < DFTU_TEST_ROWS) {
        const int64_t stop = cur->next_row + DFTU_TEST_MORSEL;
        while (cur->next_row < DFTU_TEST_ROWS && cur->next_row < stop) {
            const int64_t id = cur->next_row + 1;
            ++cur->next_row;
            if (id <= cur->min_id) continue;
            ids[n] = id;
            values[n] = id * 10;
            ++n;
        }
    }
    if (n == 0) {
        *out = NULL;
        return DFTU_END;
    }
    for (c = 0; c < cur->n_columns; ++c) {
        names[c] = DFTU_TEST_ID_V[cur->columns[c]];
        cols[c] = dftu_series_new_flat(
            DFTU_TYPE_INT64, cur->columns[c] == 0 ? ids : values, n, NULL);
    }
    *out = dftu_dataframe_new(names, cols, cur->n_columns);
    if (cur->counting) {
        dftu_counter(ctx, "morsels", 1);
        dftu_counter(ctx, "rows", n);
    }
    return DFTU_OK;
}

static const dftu_cursor_vt DFTU_TEST_ID_V_CURSOR = {
    sizeof(dftu_cursor_vt), dftu_test_id_v_next, dftu_test_free, NULL};

/* A cursor over the projection of `req`; the caller sets the other fields. */
static inline dftu_status dftu_test_id_v_open(dftu_ctx* ctx,
                                              const dftu_scan_request* req,
                                              const char* too_many,
                                              void** out_cursor_self,
                                              const dftu_cursor_vt** out_vt) {
    dftu_test_id_v_cursor* cur =
        (dftu_test_id_v_cursor*)calloc(1, sizeof(*cur));
    int c;
    if (!cur) return dftu_fail(ctx, DFTU_E_INTERNAL, "no memory");
    cur->n_columns = req->n_projection <= 0 ? 2 : req->n_projection;
    if (cur->n_columns > 2) {
        free(cur);
        return dftu_fail(ctx, DFTU_E_INVALID, too_many);
    }
    for (c = 0; c < cur->n_columns; ++c) {
        const char* want =
            req->n_projection <= 0 ? DFTU_TEST_ID_V[c] : req->projection[c];
        cur->columns[c] = strcmp(want, "id") == 0 ? 0 : 1;
    }
    *out_cursor_self = cur;
    *out_vt = &DFTU_TEST_ID_V_CURSOR;
    return DFTU_OK;
}

static inline void dftu_test_explain_add(const dftu_explain_out* out,
                                         const char* key, const char* value) {
    out->add(out->self, key, strlen(key), value, strlen(value));
}

/* The first member of a node's cursor struct. */
typedef struct {
    void* in_self;
    const dftu_cursor_vt* in_vt;
} dftu_test_node_cursor;

static inline void dftu_test_node_cursor_destroy(void* self) {
    dftu_test_node_cursor* nc = (dftu_test_node_cursor*)self;
    if (nc->in_vt->destroy) nc->in_vt->destroy(nc->in_self);
    free(nc);
}

static inline dftu_status dftu_test_same_schema(dftu_ctx* ctx, void* self,
                                                const dftu_schema* in,
                                                const dftu_op_arg* args,
                                                dftu_schema* out) {
    int32_t i;
    const int32_t n = dftu_schema_field_count(in);
    (void)ctx;
    (void)self;
    (void)args;
    for (i = 0; i < n; ++i) dftu_schema_copy_field(out, in, i);
    return DFTU_OK;
}

/* A zeroed node cursor struct of `size` bytes over the input cursor. */
static inline dftu_status dftu_test_open_node(
    dftu_ctx* ctx, size_t size, void* in_self, const dftu_cursor_vt* in_vt,
    const dftu_cursor_vt* vt, void** out_self, const dftu_cursor_vt** out_vt) {
    dftu_test_node_cursor* nc = (dftu_test_node_cursor*)calloc(1, size);
    if (!nc) return dftu_fail(ctx, DFTU_E_INTERNAL, "no memory");
    nc->in_self = in_self;
    nc->in_vt = in_vt;
    *out_self = nc;
    *out_vt = vt;
    return DFTU_OK;
}

typedef struct {
    const char* name;
    const dftu_source_vt* vt;
    void* self;
} dftu_test_source;

static inline dftu_status dftu_test_register_sources(
    dftu_ctx* ctx, dftu_plugin_host* h, const dftu_svc_providers* providers,
    const dftu_test_source* sources, size_t n) {
    for (size_t i = 0; i < n; ++i) {
        const dftu_status st = providers->register_provider(
            ctx, h->h, sources[i].name, sources[i].vt, sources[i].self);
        if (st < 0) return st;
    }
    return DFTU_OK;
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_PROVIDER_PLUGIN_H
