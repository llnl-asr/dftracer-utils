// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_FIXTURE_CURSOR_H
#define DFTRACER_UTILS_TESTS_PLUGINS_FIXTURE_CURSOR_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>

#include <cstdint>

namespace dftracer::utils::plugin_test {

// A cursor that gives the one frame it holds, which it owns until then.
struct CursorState {
    dftu_dataframe* frame;
    bool done = false;
};

inline dftu_status fixture_cursor_next(dftu_ctx*, void* self, std::int64_t,
                                       dftu_dataframe** out,
                                       dftu_task** pending) {
    auto* cs = static_cast<CursorState*>(self);
    *pending = nullptr;
    if (cs->done) {
        *out = nullptr;
        return DFTU_END;
    }
    *out = cs->frame;
    cs->frame = nullptr;
    cs->done = true;
    return DFTU_OK;
}

inline void fixture_cursor_destroy(void* self) {
    auto* cs = static_cast<CursorState*>(self);
    if (cs->frame) dftu_dataframe_free(cs->frame);
    delete cs;
}

inline const dftu_cursor_vt FIXTURE_CURSOR_VT = {
    sizeof(dftu_cursor_vt), fixture_cursor_next, fixture_cursor_destroy,
    nullptr};

// Hands a scan() answer a cursor that gives `frame` once.
inline void give_frame(dftu_dataframe* frame, void** out_cursor_self,
                       const dftu_cursor_vt** out_vt) {
    *out_cursor_self = new CursorState{frame};
    *out_vt = &FIXTURE_CURSOR_VT;
}

using NameArray = const char* const*;

// The schema() answer of a provider that lists its column names. The names
// stay valid until the next call on this thread.
inline dftu_status fixture_names(dstd::Span<const dstd::String> names,
                                 NameArray* out_names,
                                 std::int32_t* out_count) {
    static thread_local dstd::Vector<const char*> t_storage;
    t_storage.clear();
    for (const dstd::String& n : names) t_storage.push_back(n.c_str());
    *out_names = t_storage.data();
    *out_count = static_cast<std::int32_t>(t_storage.size());
    return DFTU_OK;
}

// schema() of a provider whose state `S` has a `names` member.
template <class S>
dftu_status names_schema(dftu_ctx*, void* self, NameArray* out_names,
                         std::int32_t* out_count) {
    return fixture_names(static_cast<S*>(self)->names, out_names, out_count);
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_FIXTURE_CURSOR_H
