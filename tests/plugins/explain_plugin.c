// SPDX-License-Identifier: MIT
/* Test-only plugin for the explain hooks and the run counters. It registers
 *
 *   explain_plugin.src    a source of ROWS rows (id 1..ROWS, v = 10 * id),
 * MORSEL rows to a frame, with an explain hook. It votes DFTU_PUSHED_INEXACT
 * for the first filter it is offered and DFTU_PUSHED_NO for the others, and
 * counts `scans`, `morsels` and `rows`. explain_plugin.quiet  the same rows
 * with no explain hook and no counter. explain_plugin.pass   a pass-through
 * node with an explain hook that counts `frames`. explain_plugin.fail is a
 * source whose scan always fails. explain_plugin.fail_next is a node that
 * counts `frames`, passes its first frame and fails the next one.
 */

#include <plugins/c_api_provider_plugin.h>
#include <stdio.h>

static dftu_status open_cursor(dftu_ctx* ctx, const dftu_scan_request* req,
                               int counting, int32_t* out_pushed,
                               void** out_cursor_self,
                               const dftu_cursor_vt** out_vt) {
    const dftu_status st = dftu_test_id_v_open(
        ctx, req, "explain_plugin: two columns", out_cursor_self, out_vt);
    if (st < 0) return st;
    ((dftu_test_id_v_cursor*)*out_cursor_self)->counting = counting;
    if (req->n_filters > 0) out_pushed[0] = DFTU_PUSHED_INEXACT;
    if (counting) dftu_counter(ctx, "scans", 1);
    return DFTU_OK;
}

/* A source registered with a non-NULL `self` counts. */
static dftu_status src_scan(dftu_ctx* ctx, void* self,
                            const dftu_plugin_host* host,
                            const dftu_scan_request* req, int32_t* out_pushed,
                            void** out_cursor_self,
                            const dftu_cursor_vt** out_vt) {
    (void)host;
    return open_cursor(ctx, req, self != NULL, out_pushed, out_cursor_self,
                       out_vt);
}

static dftu_status src_explain(dftu_ctx* ctx, void* self,
                               const dftu_scan_request* req,
                               const dftu_explain_out* out) {
    char text[64];
    (void)ctx;
    (void)self;
    snprintf(text, sizeof(text), "%d", (int)req->n_filters);
    dftu_test_explain_add(out, "filters_offered", text);
    dftu_test_explain_add(out, "filters_accepted",
                          req->n_filters > 0 ? "1" : "0");
    snprintf(text, sizeof(text), "%d",
             (int)(req->n_projection <= 0 ? 2 : req->n_projection));
    dftu_test_explain_add(out, "columns", text);
    return DFTU_OK;
}

static void src_destroy(void* self) { (void)self; }

static const dftu_source_vt SRC_VT = {sizeof(dftu_source_vt),
                                      dftu_test_id_v_schema,
                                      src_scan,
                                      src_destroy,
                                      NULL,
                                      NULL,
                                      src_explain,
                                      NULL,
                                      NULL};

static const dftu_source_vt QUIET_VT = {sizeof(dftu_source_vt),
                                        dftu_test_id_v_schema,
                                        src_scan,
                                        src_destroy,
                                        NULL,
                                        NULL,
                                        NULL,
                                        NULL,
                                        NULL};

static dftu_status fail_scan(dftu_ctx* ctx, void* self,
                             const dftu_plugin_host* host,
                             const dftu_scan_request* req, int32_t* out_pushed,
                             void** out_cursor_self,
                             const dftu_cursor_vt** out_vt) {
    (void)self;
    (void)host;
    (void)req;
    (void)out_pushed;
    (void)out_cursor_self;
    (void)out_vt;
    dftu_counter(ctx, "scans", 1);
    return dftu_fail(ctx, DFTU_E_IO, "explain_plugin: the scan fails");
}

static const dftu_source_vt FAIL_VT = {sizeof(dftu_source_vt),
                                       dftu_test_id_v_schema,
                                       fail_scan,
                                       src_destroy,
                                       NULL,
                                       NULL,
                                       NULL,
                                       NULL,
                                       NULL};

typedef struct {
    dftu_test_node_cursor input;
    int frames;
    int fail_after;
} NodeCursor;

static dftu_status node_next(dftu_ctx* ctx, void* self, int64_t max_rows,
                             dftu_dataframe** out, dftu_task** pending) {
    NodeCursor* nc = (NodeCursor*)self;
    dftu_status st;
    if (nc->fail_after > 0 && nc->frames >= nc->fail_after)
        return dftu_fail(ctx, DFTU_E_IO, "explain_plugin: next fails");
    st = nc->input.in_vt->next(ctx, nc->input.in_self, max_rows, out, pending);
    if (st >= 0 && *out) {
        dftu_counter(ctx, "frames", 1);
        ++nc->frames;
    }
    return st;
}

static const dftu_cursor_vt NODE_CURSOR_VT = {
    sizeof(dftu_cursor_vt), node_next, dftu_test_node_cursor_destroy, NULL};

static dftu_status node_open(dftu_ctx* ctx, void* self,
                             const dftu_plugin_host* host, void* in_self,
                             const dftu_cursor_vt* in_vt,
                             const dftu_op_arg* args, uint64_t budget,
                             void** out_self, const dftu_cursor_vt** out_vt) {
    (void)host;
    (void)args;
    (void)budget;
    const dftu_status st =
        dftu_test_open_node(ctx, sizeof(NodeCursor), in_self, in_vt,
                            &NODE_CURSOR_VT, out_self, out_vt);
    if (st < 0) return st;
    ((NodeCursor*)*out_self)->fail_after = self != NULL ? 1 : 0;
    return DFTU_OK;
}

static dftu_status node_explain(dftu_ctx* ctx, void* self,
                                const dftu_op_arg* args,
                                const dftu_explain_out* out) {
    (void)ctx;
    (void)self;
    (void)args;
    dftu_test_explain_add(out, "mode", "pass");
    return DFTU_OK;
}

static void node_destroy(void* self) { (void)self; }

static int fail_next_marker;
static int counting_marker;

static const dftu_node_vt NODE_VT = {sizeof(dftu_node_vt),
                                     dftu_test_same_schema, node_open,
                                     node_destroy, node_explain};

static dftu_plugin g_plugin;

DFTU_PLUGIN_INFO("explain_plugin", "1.0")

DFTU_PLUGIN_EXPORT dftu_status dftracer_plugin(dftu_ctx* ctx,
                                               dftu_plugin_host* h,
                                               const dftu_value* config,
                                               dftu_plugin** out) {
    const dftu_svc_providers* providers;
    const dftu_svc_nodes* nodes;
    dftu_status st;
    (void)config;
    providers =
        (const dftu_svc_providers*)h->get_service(h->h, DFTU_SVC_PROVIDERS);
    nodes = (const dftu_svc_nodes*)h->get_service(h->h, DFTU_SVC_NODES);
    if (!providers || !nodes)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no registry at load");
    const dftu_test_source sources[] = {
        {"explain_plugin.src", &SRC_VT, &counting_marker},
        {"explain_plugin.quiet", &QUIET_VT, NULL},
        {"explain_plugin.fail", &FAIL_VT, NULL}};
    st = dftu_test_register_sources(ctx, h, providers, sources, 3);
    if (st < 0) return st;
    st = nodes->register_node(ctx, h->h, "explain_plugin.pass", &NODE_VT, NULL);
    if (st < 0) return st;
    st = nodes->register_node(ctx, h->h, "explain_plugin.fail_next", &NODE_VT,
                              &fail_next_marker);
    if (st < 0) return st;
    return dftu_test_bare_plugin(&g_plugin, dftu_test_keep, out);
}
