// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_API_INDEX_PLUGIN_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_API_INDEX_PLUGIN_H

/* The load steps the C index extension plugins share. */
#include <plugins/c_api_plugin_parts.h>

static inline const dftu_svc_index* dftu_test_index_service(
    const dftu_plugin_host* h) {
    return (const dftu_svc_index*)h->get_service(h->h, DFTU_SVC_INDEX);
}

/* An extension that frees its builder and compiled leaf with free(). */
static inline dftu_index_extension dftu_test_index_extension(
    uint32_t version, dftu_status (*make_builder)(dftu_ctx*, void*, void**),
    dftu_status (*finish_granule)(dftu_ctx*, void*, uint64_t,
                                  const dftu_index_out*),
    dftu_status (*compile)(dftu_ctx*, void*, const dftu_index_leaf*, void**),
    int (*may_match)(void*, const uint8_t*, uint64_t)) {
    dftu_index_extension ext;
    memset(&ext, 0, sizeof(ext));
    ext.struct_size = sizeof(ext);
    ext.version = version;
    ext.make_builder = make_builder;
    ext.finish_granule = finish_granule;
    ext.destroy_builder = dftu_test_free;
    ext.compile = compile;
    ext.may_match = may_match;
    ext.release = dftu_test_free;
    return ext;
}

/* Whether `leaf` tests the one column `path`. */
static inline int dftu_test_leaf_on(const dftu_index_leaf* leaf,
                                    const char* path) {
    return !leaf->any && strcmp(leaf->path, path) == 0;
}

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_API_INDEX_PLUGIN_H
