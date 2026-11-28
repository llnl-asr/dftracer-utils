// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_SLICE_CALLBACKS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_SLICE_CALLBACKS_H
// The callbacks of a test plugin record that its test does not care about.

#include <dftracer/utils/plugins/abi.h>

namespace dftracer::utils::plugin_test {

inline dftu_status make_empty_slice(dftu_ctx*, void*, void** out) {
    *out = new int(0);
    return DFTU_OK;
}
inline void destroy_empty_slice(void* slice) {
    delete static_cast<int*>(slice);
}
inline dftu_status no_merge(dftu_ctx*, void*, void*) { return DFTU_OK; }
inline void no_destroy(void*) {}
inline dftu_status no_finalize(dftu_ctx*, void*, const dftu_plugin_host*,
                               dftu_task**) {
    return DFTU_OK;
}

// A fold that keeps nothing; the caller sets what it tests.
inline dftu_plugin make_bare_plugin(void* self = nullptr) {
    dftu_plugin p{};
    p.struct_size = sizeof(p);
    p.self = self;
    p.make_slice = make_empty_slice;
    p.merge = no_merge;
    p.on_finalize = no_finalize;
    p.destroy_slice = destroy_empty_slice;
    p.destroy = no_destroy;
    return p;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_SLICE_CALLBACKS_H
