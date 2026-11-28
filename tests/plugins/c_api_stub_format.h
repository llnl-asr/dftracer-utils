// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_STUB_FORMAT_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_STUB_FORMAT_H

/* A file format of one chunk with an int64 column "id" that claims files by
 * their suffix; a plugin that provides only the scan registers it. */
#include <plugins/c_api_row_format.h>

/* `self` is the suffix the format claims. */
static inline int32_t dftu_test_suffix_probe(void* self, const uint8_t* head,
                                             uint64_t n, const char* path) {
    const char* suffix = (const char*)self;
    const size_t len = path ? strlen(path) : 0;
    const size_t want = strlen(suffix);
    (void)head;
    (void)n;
    return len >= want && strcmp(path + len - want, suffix) == 0 ? 100 : 0;
}

static inline dftu_status dftu_test_stub_open(dftu_ctx* ctx, void* self,
                                              const char* path, void** file) {
    (void)ctx;
    (void)path;
    *file = self;
    return DFTU_OK;
}

static inline dftu_status dftu_test_id_schema(dftu_ctx* ctx, void* file,
                                              dftu_schema* out) {
    (void)ctx;
    (void)file;
    return dftu_schema_add_field(out, "id", DFTU_TYPE_INT64, 0,
                                 DFTU_TIME_UNIT_MICRO, NULL, 0, 0, 0);
}

static inline dftu_status dftu_test_one_chunk(dftu_ctx* ctx, void* file,
                                              uint64_t* count) {
    (void)ctx;
    (void)file;
    *count = 1;
    return DFTU_OK;
}

/* Fills `vt` and `plugin`, a record with no fold, and registers the format as
 * `name` with `suffix`. */
static inline dftu_status dftu_test_register_stub(
    dftu_ctx* ctx, dftu_plugin_host* h, const char* name, char* suffix,
    dftu_status (*scan)(dftu_ctx*, void*, uint64_t, const dftu_plugin_host*,
                        const dftu_scan_request*, int32_t*, void**,
                        const dftu_cursor_vt**),
    dftu_file_format_vt* vt, dftu_plugin* plugin, dftu_plugin** out) {
    const dftu_svc_file_formats* formats = dftu_test_file_formats(h);
    if (!formats)
        return dftu_fail(ctx, DFTU_E_UNSUPPORTED, "no file format registry");
    memset(vt, 0, sizeof(*vt));
    vt->struct_size = sizeof(*vt);
    vt->probe = dftu_test_suffix_probe;
    vt->open = dftu_test_stub_open;
    vt->schema = dftu_test_id_schema;
    vt->chunks = dftu_test_one_chunk;
    vt->scan = scan;
    vt->close = dftu_test_keep;
    dftu_test_bare_plugin(plugin, NULL, out);
    return formats->register_format(ctx, h->h, name, vt, suffix);
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_STUB_FORMAT_H
