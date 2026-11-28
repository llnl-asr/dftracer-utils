// SPDX-License-Identifier: MIT
/* Test-only plugin that registers a provider, a pass-through node and a frame
 * op, and appends one byte to the file named by LIFETIME_PLUGIN_MARKER
 * whenever the host calls the provider's, the node's or the plugin's own
 * destroy ('s', 'n' or 'p'). The test unloads the plugin while a plan still
 * holds them and checks that the library stays mapped until the plan is gone.
 */

#include <plugins/c_api_provider_plugin.h>
#include <stdio.h>

static void mark(char c) {
    const char* path = getenv("LIFETIME_PLUGIN_MARKER");
    FILE* f = path ? fopen(path, "ab") : NULL;
    if (!f) return;
    fputc(c, f);
    fclose(f);
}

static const char* NAMES[] = {"id"};

static dftu_status src_schema(dftu_ctx* ctx, void* self,
                              const char* const** out_names,
                              int32_t* out_count) {
    (void)ctx;
    (void)self;
    *out_names = NAMES;
    *out_count = 1;
    return DFTU_OK;
}

typedef struct {
    int done;
} SrcCursor;

static dftu_status src_next(dftu_ctx* ctx, void* self, int64_t max_rows,
                            dftu_dataframe** out, dftu_task** pending) {
    SrcCursor* cur = (SrcCursor*)self;
    static const int64_t ids[] = {1, 2, 3};
    dftu_series* col;
    (void)ctx;
    (void)max_rows;
    (void)pending;
    if (cur->done) {
        *out = NULL;
        return DFTU_END;
    }
    cur->done = 1;
    col = dftu_series_new_flat(DFTU_TYPE_INT64, ids, 3, NULL);
    *out = dftu_dataframe_new(NAMES, &col, 1);
    return DFTU_OK;
}

static void src_cursor_destroy(void* self) { free(self); }

static const dftu_cursor_vt SRC_CURSOR_VT = {sizeof(dftu_cursor_vt), src_next,
                                             src_cursor_destroy, NULL};

static dftu_status src_scan(dftu_ctx* ctx, void* self,
                            const dftu_plugin_host* host,
                            const dftu_scan_request* req, int32_t* out_pushed,
                            void** out_cursor_self,
                            const dftu_cursor_vt** out_vt) {
    (void)self;
    (void)host;
    (void)req;
    (void)out_pushed;
    *out_cursor_self = calloc(1, sizeof(SrcCursor));
    if (!*out_cursor_self) return dftu_fail(ctx, DFTU_E_INTERNAL, "no memory");
    *out_vt = &SRC_CURSOR_VT;
    return DFTU_OK;
}

static void src_destroy(void* self) {
    (void)self;
    mark('s');
}

static const dftu_source_vt SRC_VT = {sizeof(dftu_source_vt),
                                      src_schema,
                                      src_scan,
                                      src_destroy,
                                      NULL,
                                      NULL,
                                      NULL,
                                      NULL,
                                      NULL};

static dftu_status node_next(dftu_ctx* ctx, void* self, int64_t max_rows,
                             dftu_dataframe** out, dftu_task** pending) {
    dftu_test_node_cursor* nc = (dftu_test_node_cursor*)self;
    return nc->in_vt->next(ctx, nc->in_self, max_rows, out, pending);
}

static const dftu_cursor_vt NODE_CURSOR_VT = {
    sizeof(dftu_cursor_vt), node_next, dftu_test_node_cursor_destroy, NULL};

static dftu_status node_open(dftu_ctx* ctx, void* self,
                             const dftu_plugin_host* host, void* in_self,
                             const dftu_cursor_vt* in_vt,
                             const dftu_op_arg* args, uint64_t budget,
                             void** out_self, const dftu_cursor_vt** out_vt) {
    (void)self;
    (void)host;
    (void)args;
    (void)budget;
    return dftu_test_open_node(ctx, sizeof(dftu_test_node_cursor), in_self,
                               in_vt, &NODE_CURSOR_VT, out_self, out_vt);
}

static void node_destroy(void* self) {
    (void)self;
    mark('n');
}

static const dftu_node_vt NODE_VT = {
    sizeof(dftu_node_vt), dftu_test_same_schema, node_open, node_destroy, NULL};

static dftu_dataframe* first_row(const dftu_dataframe* df) {
    return dftu_dataframe_head(df, 1);
}

static const dftu_op_desc FIRST_ROW_OP = {"lifetime_plugin.first_row",
                                          DFTU_OP_SIG(FRAME, FRAME, NONE, NONE),
                                          (dftu_op_generic_fn)&first_row};

static void destroy(void* self) {
    (void)self;
    mark('p');
}

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("lifetime_plugin", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    const dftu_svc_providers* providers;
    const dftu_svc_nodes* nodes;
    const dftu_svc_ops* ops;
    dftu_status st;
    (void)config;
    providers =
        (const dftu_svc_providers*)h->get_service(h->h, DFTU_SVC_PROVIDERS);
    nodes = (const dftu_svc_nodes*)h->get_service(h->h, DFTU_SVC_NODES);
    ops = (const dftu_svc_ops*)h->get_service(h->h, DFTU_SVC_OPS);
    if (!providers || !nodes || !ops)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no registry at load");
    st = providers->register_provider(ctx, h->h, "lifetime_plugin.src", &SRC_VT,
                                      NULL);
    if (st < 0) return st;
    st =
        nodes->register_node(ctx, h->h, "lifetime_plugin.pass", &NODE_VT, NULL);
    if (st < 0) return st;
    st = ops->register_op(ctx, h->h, &FIRST_ROW_OP);
    if (st < 0) return st;
    return dftu_test_bare_plugin(&g_plugin, destroy, out);
}
