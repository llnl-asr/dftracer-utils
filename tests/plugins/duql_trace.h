// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_DUQL_TRACE_H
#define DFTRACER_UTILS_TESTS_PLUGINS_DUQL_TRACE_H
// Indexed trace files for duql queries that call plugins, and their results.

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::plugin_test {

// Event `i`: name op<i % names>, ts 1000 + 100 i, dur 10 + i, no args.
inline dstd::String op_event(int i, int names) {
    return R"({"ph":1,"name":"op)" + dstd::to_string(i % names) +
           R"(","cat":"POSIX","pid":1,"tid":1,"ts":)" +
           dstd::to_string(1000 + 100 * i) + R"(,"dur":)" +
           dstd::to_string(10 + i) + R"(,"args":{}})";
}

// Writes `lines` as the gzip trace `pfw` + ".gz" and indexes it.
inline trace::views::ViewFile indexed_trace(
    dstd::PathView pfw, dstd::Span<const dstd::String> lines) {
    {
        dftu_utils_test::FileOut o(pfw);
        for (const auto& l : lines) o << l << "\n";
    }
    const dstd::Path gz{dstd::fmt<"{}.gz">(pfw)};
    dftu_utils_test::compress_file_to_gzip(pfw, gz);
    dstd::fs::remove(pfw).discard();
    dftu_utils_test::ok(dftu_utils_test::ok(trace::index::Indexer::open(
                                                {dstd::String(gz.str())}))
                            .build());
    trace::views::ViewFile f;
    f.file_path = gz;
    f.index_path = trace::internal::determine_index_path(gz);
    return f;
}

// Events `first` to `first + rows - 1` of `op_event` in an indexed trace under
// the new directory `dir`.
inline trace::views::ViewFile op_trace(dstd::StringView under, int first,
                                       int rows, int names) {
    const dstd::String dir(under);
    REQUIRE(dstd::fs::create_directories(dir).has_value());
    dstd::Vector<dstd::String> lines;
    for (int i = first; i < first + rows; ++i)
        lines.push_back(op_event(i, names));
    const dftracer::utils::dstd::Path pfw =
        dftracer::utils::dstd::PathView(dir) / "trace.pfw";
    return indexed_trace(pfw, lines);
}

inline dstd::Result<dataframe::DataFrame> collect(const trace::views::View& v) {
    return default_runtime().submit(v.collect()).get();
}

// The failure message of the query, from building the view or running it.
inline dstd::String failure(const trace::views::View& v,
                            dstd::StringView query) {
    const trace::views::View q = v.duql(query);
    if (const auto kept = q.status(); !kept.has_value())
        return kept.error().c_str();
    const auto got = collect(q);
    if (!got.has_value()) return got.error().c_str();
    return {};
}

// The text of each cell of column `name`: a number, or `null`.
inline dstd::Vector<dstd::String> cells(const dataframe::DataFrame& f,
                                        dstd::CStringView name) {
    std::size_t c = 0;
    while (c < f.names.size() && f.names[c] != name) ++c;
    REQUIRE(c < f.names.size());
    const dataframe::Series col = f.columns[c].materialize();
    dstd::Vector<dstd::String> out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r) {
        if (col.is_null(r)) {
            out.emplace_back("null");
            continue;
        }
        switch (col.type()) {
            case dataframe::TypeId::Int64:
                out.push_back(dstd::to_string(col.data<std::int64_t>()[r]));
                break;
            case dataframe::TypeId::Uint64:
                out.push_back(dstd::to_string(col.data<std::uint64_t>()[r]));
                break;
            case dataframe::TypeId::Float64:
                out.push_back(dstd::to_string(col.data<double>()[r]));
                break;
            case dataframe::TypeId::Bool:
                out.emplace_back((col.data<std::uint8_t>()[r >> 3] >> (r & 7)) &
                                         1
                                     ? "true"
                                     : "false");
                break;
            default:
                out.emplace_back(col.string_at(r));
        }
    }
    return out;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_DUQL_TRACE_H
