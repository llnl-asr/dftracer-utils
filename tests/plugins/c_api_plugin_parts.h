// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_PLUGIN_PARTS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_PLUGIN_PARTS_H

/* Callbacks and load steps the C test plugins share. Nothing here calls an
 * engine symbol, so a fixture needs no dataframe link for it. */
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/plugins/abi.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static inline dftu_status dftu_test_calloc(dftu_ctx* ctx, size_t size,
                                           void** out) {
    *out = calloc(1, size);
    if (!*out) return dftu_fail(ctx, DFTU_E_NO_MEMORY, "out of memory");
    return DFTU_OK;
}

static inline void dftu_test_free(void* p) { free(p); }
static inline void dftu_test_keep(void* p) { (void)p; }

static inline dftu_status dftu_test_null_slice(dftu_ctx* ctx, void* self,
                                               void** slice) {
    (void)ctx;
    (void)self;
    *slice = NULL;
    return DFTU_OK;
}

static inline dftu_status dftu_test_byte_slice(dftu_ctx* ctx, void* self,
                                               void** slice) {
    (void)self;
    return dftu_test_calloc(ctx, 1, slice);
}

static inline dftu_status dftu_test_count_slice(dftu_ctx* ctx, void* self,
                                                void** slice) {
    (void)self;
    return dftu_test_calloc(ctx, sizeof(int64_t), slice);
}

static inline dftu_status dftu_test_ignore_batch(dftu_ctx* ctx, void* slice,
                                                 const dftu_dataframe* df,
                                                 const dftu_plugin_host* host) {
    (void)ctx;
    (void)slice;
    (void)df;
    (void)host;
    return DFTU_OK;
}

static inline dftu_status dftu_test_ignore_merge(dftu_ctx* ctx, void* into,
                                                 void* other) {
    (void)ctx;
    (void)into;
    (void)other;
    return DFTU_OK;
}

static inline dftu_status dftu_test_sum_merge(dftu_ctx* ctx, void* into,
                                              void* other) {
    (void)ctx;
    *(int64_t*)into += *(int64_t*)other;
    return DFTU_OK;
}

static inline dftu_status dftu_test_ignore_finalize(
    dftu_ctx* ctx, void* slice, const dftu_plugin_host* host,
    dftu_task** pending) {
    (void)ctx;
    (void)slice;
    (void)host;
    (void)pending;
    return DFTU_OK;
}

/* Copies the int64 of `slice` into `total`, which must outlive the run, and
 * emits it as the bytes result `name`. */
static inline dftu_status dftu_test_emit_total(dftu_ctx* ctx, const void* slice,
                                               const dftu_plugin_host* host,
                                               const char* name,
                                               int64_t* total) {
    const dftu_svc_result* res =
        (const dftu_svc_result*)host->get_service(host->h, DFTU_SVC_RESULT);
    dftu_result_value v;
    *total = *(const int64_t*)slice;
    if (!res) return DFTU_OK;
    memset(&v, 0, sizeof(v));
    v.kind = DFTU_RESULT_KIND_BYTES;
    v.u.bytes.data = total;
    v.u.bytes.len = sizeof(*total);
    return res->emit(ctx, host->h, name, &v);
}

/* Defines on_finalize to emit the slice's int64 as NAME through TOTAL. */
#define DFTRACER_UTILS_TEST_FINALIZE_TOTAL(NAME, TOTAL)                \
    static dftu_status on_finalize(dftu_ctx* ctx, void* slice,         \
                                   const dftu_plugin_host* host,       \
                                   dftu_task** pending) {              \
        (void)pending;                                                 \
        return dftu_test_emit_total(ctx, slice, host, NAME, &(TOTAL)); \
    }

/* A plugin record with no fold; `destroy` may be NULL. */
static inline dftu_status dftu_test_bare_plugin(dftu_plugin* plugin,
                                                void (*destroy)(void*),
                                                dftu_plugin** out) {
    memset(plugin, 0, sizeof(*plugin));
    plugin->struct_size = sizeof(*plugin);
    plugin->destroy = destroy;
    *out = plugin;
    return DFTU_OK;
}

/* A plugin record with a fold; `on_finalize` may be NULL. */
static inline dftu_status dftu_test_fold_plugin(
    dftu_plugin* plugin, dftu_status (*make_slice)(dftu_ctx*, void*, void**),
    dftu_status (*on_batch)(dftu_ctx*, void*, const dftu_dataframe*,
                            const dftu_plugin_host*),
    dftu_status (*merge)(dftu_ctx*, void*, void*),
    dftu_status (*on_finalize)(dftu_ctx*, void*, const dftu_plugin_host*,
                               dftu_task**),
    void (*destroy_slice)(void*), dftu_plugin** out) {
    dftu_test_bare_plugin(plugin, dftu_test_keep, out);
    plugin->make_slice = make_slice;
    plugin->on_batch = on_batch;
    plugin->merge = merge;
    plugin->on_finalize = on_finalize;
    plugin->destroy_slice = destroy_slice;
    return DFTU_OK;
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_PLUGIN_PARTS_H
