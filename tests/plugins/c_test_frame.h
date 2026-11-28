// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_TEST_FRAME_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_TEST_FRAME_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/abi.h>

#include <cstdint>

namespace dftracer::utils::plugin_test {

// Owning wrapper for a hand-built test dataframe (freed on scope exit).
struct TestFrame {
    dftu_dataframe* df = nullptr;
    ~TestFrame() {
        if (df) dftu_dataframe_free(df);
    }
    TestFrame(const TestFrame&) = delete;
    TestFrame& operator=(const TestFrame&) = delete;
    TestFrame() = default;
    TestFrame(TestFrame&& o) noexcept : df(o.df) { o.df = nullptr; }
};

inline dftu_series* string_column(dstd::Span<const dstd::String> vals) {
    dstd::Vector<std::int32_t> offsets(vals.size() + 1, 0);
    dstd::String data;
    for (std::size_t i = 0; i < vals.size(); ++i) {
        data += vals[i];
        offsets[i + 1] = static_cast<std::int32_t>(data.size());
    }
    return dftu_series_new_string(DFTU_TYPE_STRING, offsets.data(), data.data(),
                                  static_cast<std::int64_t>(vals.size()),
                                  nullptr);
}

inline dftu_series* u64_column(dstd::Span<const std::uint64_t> vals) {
    return dftu_series_new_flat(DFTU_TYPE_UINT64, vals.data(),
                                static_cast<std::int64_t>(vals.size()),
                                nullptr);
}

inline dftu_series* i64_column(dstd::Span<const std::int64_t> vals) {
    return dftu_series_new_flat(DFTU_TYPE_INT64, vals.data(),
                                static_cast<std::int64_t>(vals.size()),
                                nullptr);
}

// A [cat, name] string-column frame; only the columns dftu_svc_duql's tests
// need.
inline TestFrame cat_name_frame(dstd::Vector<dstd::String> cats,
                                dstd::Vector<dstd::String> names) {
    const char* col_names[2] = {"cat", "name"};
    dftu_series* cols[2] = {string_column(cats), string_column(names)};
    TestFrame f;
    f.df = dftu_dataframe_new(col_names, cols, 2);
    return f;
}

// A [cat, name, ph, pid, tid, ts, dur] frame with the columns trace_write
// reads (see serialize_row in fold_adapter.cpp): N complete events on one
// pid and tid.
inline TestFrame trace_test_frame(std::uint32_t n) {
    dstd::Vector<dstd::String> cats(n, "POSIX"), names(n, "write");
    dstd::Vector<std::uint64_t> pid(n, 7), tid(n, 9), ts(n), dur(n, 3);
    dstd::Vector<std::int64_t> ph(n, DFTU_PH_COMPLETE);
    for (std::uint32_t i = 0; i < n; ++i) ts[i] = 1000000 + i * 100;
    const char* col_names[7] = {"cat", "name", "ph", "pid", "tid", "ts", "dur"};
    dftu_series* cols[7] = {string_column(cats), string_column(names),
                            i64_column(ph),      u64_column(pid),
                            u64_column(tid),     u64_column(ts),
                            u64_column(dur)};
    TestFrame f;
    f.df = dftu_dataframe_new(col_names, cols, 7);
    return f;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_TEST_FRAME_H
