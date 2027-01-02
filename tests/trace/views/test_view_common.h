// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_VIEW_COMMON_H
#define DFTRACER_UTILS_TESTS_VIEW_COMMON_H
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/json/json_value.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/schemas/dft/chunk_statistics.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_agg_engine.h>
#include <dftracer/utils/trace/views/view_aggregate.h>
#include <dftracer/utils/trace/views/view_plan_ops.h>
#include <doctest/doctest.h>
#include <index_test_helpers.h>
#include <task_result.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/gzip_member_helpers.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <thread>

namespace test_view_common {

// `pfw` compressed to `<pfw>.gz`, which replaces it.
inline dftracer::utils::dstd::Path gzip_pfw(
    dftracer::utils::dstd::PathView pfw) {
    dftracer::utils::dstd::Path gz{dftracer::utils::dstd::fmt<"{}.gz">(pfw)};
    REQUIRE(dftu_utils_test::compress_file_to_gzip(pfw, gz));
    dftracer::utils::dstd::fs::remove(pfw).discard();
    return gz;
}

// Appends `text` to `out` as one gzip member.
inline void append_gzip_member(dftracer::utils::dstd::Vector<std::uint8_t>& out,
                               dftracer::utils::dstd::StringView text) {
    const auto member = gzip_member_helpers::gzip_member(text);
    out.insert(out.end(), member.begin(), member.end());
}

// Whether `is_done` came true in time.
inline bool wait_until_done(auto&& is_done) {
    const auto end =
        dftracer::utils::dstd::steady_now() + std::chrono::seconds(60);
    while (!is_done() && dftracer::utils::dstd::steady_now() < end)
        std::this_thread::yield();
    return is_done();
}

// `pfw` compressed to `<pfw>.gz`, which replaces it, and indexed.
inline dftracer::utils::dstd::Path gzip_pfw_and_index(
    dftracer::utils::dstd::PathView pfw) {
    const dftracer::utils::dstd::Path gz = gzip_pfw(pfw);
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dftracer::utils::dstd::String(gz.str())}))
            .build());
    return gz;
}

// The aggregation of `p` by a full scan, the tier bypassed.
inline dftracer::utils::dataframe::DataFrame full_scan_frame(
    const dftracer::utils::trace::views::detail::scan::ScanPlan& p) {
    dftracer::utils::dataframe::DataFrame out;
    dftu_utils_test::block_on_scope(
        "scan-only",
        [&](dftracer::utils::coro::Scope&)
            -> dftracer::utils::coro::CoroTask<void> {
            auto st =
                dftu_utils_test::ok(co_await dftracer::utils::trace::views::
                                        detail::build_engine_agg_state(*p));
            out = dftu_utils_test::ok(
                dftracer::utils::trace::views::detail::finalize_engine_result(
                    *st, *p));
        });
    return dftu_utils_test::ok(
        dftracer::utils::trace::views::detail::apply_agg_post_ops(
            std::move(out), *p));
}

template <class T>
T run(dftracer::utils::coro::CoroTask<T> task) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(task)).get());
}

// `v` collected with every column flat.
inline dftracer::utils::dataframe::DataFrame flat_frame(
    const dftracer::utils::trace::views::View& v) {
    dftracer::utils::dataframe::DataFrame f =
        dftu_utils_test::ok(run(v.lazy().collect()));
    for (auto& c : f.columns)
        if (!c.is_flat()) c = c.materialize();
    return f;
}

template <class T>
T run(dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<T>> task) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(task)).get());
}

// The error a View, a plan or a result kept, as a Result<void>: success when
// it holds none.
inline dftracer::utils::dstd::Result<void> status_of(
    const dftracer::utils::trace::views::View& v) {
    return v.status();
}
inline dftracer::utils::dstd::Result<void> status_of(
    const dftracer::utils::dataframe::LazyFrame& lf) {
    return lf.status();
}
template <class T>
dftracer::utils::dstd::Result<void> status_of(
    const dftracer::utils::dataframe::LazyResult<T>& result) {
    return result.plans().front().status();
}
template <class T>
dftracer::utils::dstd::Result<void> status_of(
    const dftracer::utils::dstd::Result<T>& result) {
    if (result.has_value()) return {};
    return result.error();
}

// Checks that `what` kept or returned an error of `code` whose message holds
// `text`.
template <class T>
void expect_refused(const T& what, dftracer::utils::dstd::StringView text,
                    dftracer::utils::common::ErrorCode code =
                        dftracer::utils::common::ErrorCode::InvalidArgument) {
    const auto status = status_of(what);
    REQUIRE_MESSAGE(!status.has_value(), "expected an error");
    const dftracer::utils::dstd::String message(status.error().message());
    CAPTURE(message);
    CHECK(dftracer::utils::common::errorcode_of(status.error()) == code);
    CHECK(message.find(text) != dftracer::utils::dstd::String::npos);
}

// A trace mixing POSIX and STDIO events so filters have something to cut.
inline dftracer::utils::dstd::Path create_mixed_trace(
    dftu_utils_test::TestEnvironment& env, int posix_n, int stdio_n) {
    dftracer::utils::dstd::Path pfw = env.dir() / "mixed.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < posix_n; ++i) {
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":)" << (10 + i) << R"(,"args":{}})"
            << "\n";
    }
    for (int i = 0; i < stdio_n; ++i) {
        ofs << R"({"ph":1,"name":"fwrite","cat":"STDIO","pid":1,"tid":1,"ts":)"
            << (5000 + i * 100) << R"(,"dur":)" << (20 + i) << R"(,"args":{}})"
            << "\n";
    }
    ofs.close();
    return gzip_pfw(pfw);
}

// A multi-member gzip trace: `n` events framed into gzip members of about
// `member_bytes` each, so the scan must cross member boundaries. Each member's
// last event straddles into the next member (content here, terminating newline
// there), which is exactly the case that must not drop events.
inline dftracer::utils::dstd::Path create_multimember_trace(
    dftu_utils_test::TestEnvironment& env, int n, std::size_t member_bytes) {
    dftracer::utils::dstd::Path pfw = env.dir() / "mm.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < n; ++i) {
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":)" << (10 + i) << R"(,"args":{}})"
            << "\n";
    }
    ofs.close();
    dftracer::utils::dstd::Path gz{dftracer::utils::dstd::fmt<"{}.gz">(pfw)};
    dftu_utils_test::compress_file_to_gzip_multimember(pfw, gz, member_bytes);
    dftracer::utils::dstd::fs::remove(pfw).discard();
    return gz;
}

// A trace with ph=1 events plus ph=2 counter events (aggregator style).
inline dftracer::utils::dstd::Path create_trace_with_counters(
    dftu_utils_test::TestEnvironment& env) {
    dftracer::utils::dstd::Path pfw = env.dir() / "ctr.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < 10; ++i)
        ofs << R"({"ph":1,"name":"read","cat":"POSIX","pid":1,"tid":1,"ts":)"
            << (1000 + i * 100) << R"(,"dur":10,"args":{}})" << "\n";
    // Two counter events reporting cpu percentages.
    ofs << R"({"ph":2,"name":"cpu","cat":"sys","pid":0,"tid":0,"ts":1000,"args":{"user_pct":40,"idle_pct":60}})"
        << "\n";
    ofs << R"({"ph":2,"name":"cpu","cat":"sys","pid":0,"tid":0,"ts":2000,"args":{"user_pct":80,"idle_pct":20}})"
        << "\n";
    ofs.close();
    return gzip_pfw(pfw);
}

// Many ph=2 counter events over two names (cpu, gpu), enough to span several
// scan batches so a tiny memory budget forces multiple spills of each group.
inline dftracer::utils::dstd::Path create_bulk_counters(
    dftu_utils_test::TestEnvironment& env, int n) {
    dftracer::utils::dstd::Path pfw = env.dir() / "bulk.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    for (int i = 0; i < n; ++i) {
        const char* nm = (i % 2 == 0) ? "cpu" : "gpu";
        ofs << R"({"ph":2,"name":")" << nm
            << R"(","cat":"sys","pid":0,"tid":0,"ts":)" << (1000 + i * 100)
            << R"(,"args":{"util":)" << (i % 100) << R"(}})" << "\n";
    }
    ofs.close();
    return gzip_pfw(pfw);
}

// A file of cpu counter events with the given user_pct readings (one per
// event).
inline dftracer::utils::dstd::Path create_counter_file(
    dftu_utils_test::TestEnvironment& env,
    dftracer::utils::dstd::StringView tag,
    dftracer::utils::dstd::Vector<int> user_pcts) {
    // Each shard gets its own dir so its index (keyed off the parent dir) does
    // not collide with the other shard's.
    const dftracer::utils::dstd::Path dir = env.dir() / tag;
    REQUIRE(dftracer::utils::dstd::fs::create_directories(dir).has_value());
    dftracer::utils::dstd::Path pfw = dir / "ctr.pfw";
    dftu_utils_test::FileOut ofs(pfw);
    int ts = 1000;
    for (int v : user_pcts) {
        ofs << R"({"ph":2,"name":"cpu","cat":"sys","pid":0,"tid":0,"ts":)" << ts
            << R"(,"args":{"user_pct":)" << v << R"(}})" << "\n";
        ts += 1000;
    }
    ofs.close();
    return gzip_pfw(pfw);
}

// A view over `gz` and the index next to it; a non-empty `schema` records it.
inline dftracer::utils::trace::views::View view_of(
    dftracer::utils::dstd::PathView gz,
    dftracer::utils::dstd::StringView schema = "") {
    auto v = dftracer::utils::trace::views::View::from_file(
        dftracer::utils::dstd::Path(gz),
        dftracer::utils::trace::internal::determine_index_path(gz));
    return schema.empty()
               ? v
               : v.record_schema(dftracer::utils::dstd::String(schema));
}

// Gzips `plain` into `<plain>.gz` over members of about `member_bytes`,
// removes `plain`, builds the index of the gz and returns its path.
inline dftracer::utils::dstd::Path gzip_and_index(
    dftracer::utils::dstd::PathView plain, std::size_t member_bytes) {
    const dftracer::utils::dstd::Path gz{
        dftracer::utils::dstd::fmt<"{}.gz">(plain)};
    REQUIRE(dftu_utils_test::compress_file_to_gzip_multimember(plain, gz,
                                                               member_bytes));
    dftracer::utils::dstd::fs::remove(plain).discard();
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dftracer::utils::dstd::String(gz.str())}))
            .build());
    return gz;
}

// Collects every streamed line.
struct StringSink : dftracer::utils::trace::views::ExportSink {
    dftracer::utils::dstd::String buffer;
    void write(dftracer::utils::dstd::StringView data) override {
        buffer.append(data);
    }

    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> lines() const {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
        std::size_t start = 0;
        while (start < buffer.size()) {
            auto nl = buffer.find('\n', start);
            if (nl == dftracer::utils::dstd::String::npos) break;
            out.emplace_back(buffer.substr(start, nl - start));
            start = nl + 1;
        }
        return out;
    }
};

// A view of `gz` whose index is built by a first pass over it.
inline dftracer::utils::trace::views::View indexed_view(
    dftracer::utils::dstd::PathView gz_path) {
    using dftracer::utils::trace::views::View;
    const dftracer::utils::dstd::Path gz{gz_path};
    const dftracer::utils::dstd::Path idx =
        dftracer::utils::trace::internal::determine_index_path(gz);
    {
        StringSink index_build;
        dftu_utils_test::ok(
            View::from_file(gz, idx).sink_json(index_build).get());
    }
    return View::from_file(gz, idx);
}

inline std::size_t count_containing(
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> lines,
    dftracer::utils::dstd::StringView needle) {
    std::size_t n = 0;
    for (const auto& l : lines)
        if (l.find(needle) != dftracer::utils::dstd::String::npos) ++n;
    return n;
}

// Helpers for reading a collect() result, now a columnar
// dftracer::utils::dataframe::DataFrame. A DataFrame stores names + typed
// columns with no group/value/text category, so tests address columns by name.
inline std::int64_t bcol(const dftracer::utils::dataframe::DataFrame& b,
                         dftracer::utils::dstd::StringView name) {
    for (std::size_t i = 0; i < b.names.size(); ++i)
        if (b.names[i] == name) return static_cast<std::int64_t>(i);
    return -1;
}

// Index of the first row whose first column is the text `key`, or -1.
inline std::int64_t brow(const dftracer::utils::dataframe::DataFrame& b,
                         dftracer::utils::dstd::StringView key) {
    for (std::int64_t i = 0; i < b.num_rows(); ++i)
        if (b.columns[0].string_at(i) == key) return i;
    return -1;
}

inline bool bhas(const dftracer::utils::dataframe::DataFrame& b,
                 dftracer::utils::dstd::StringView name) {
    return bcol(b, name) >= 0;
}

// Numeric value at `row` of the column named `name`, widened to double
// regardless of the column's stored width (Int64/Uint64/Float64).
inline double bnum(const dftracer::utils::dataframe::DataFrame& b,
                   std::int64_t row, dftracer::utils::dstd::StringView name) {
    const auto c =
        b.columns[static_cast<std::size_t>(bcol(b, name))].materialize();
    using T = dftracer::utils::dataframe::TypeId;
    if (c.type() == T::Int64)
        return static_cast<double>(c.data<std::int64_t>()[row]);
    if (c.type() == T::Uint64)
        return static_cast<double>(c.data<std::uint64_t>()[row]);
    if (c.type() == T::Int32)
        return static_cast<double>(c.data<std::int32_t>()[row]);
    if (c.type() == T::Uint32)
        return static_cast<double>(c.data<std::uint32_t>()[row]);
    REQUIRE(c.type() == T::Float64);  // a text column reads with bstr
    return c.data<double>()[row];
}

inline dftracer::utils::dstd::String bstr(
    const dftracer::utils::dataframe::DataFrame& b, std::int64_t row,
    dftracer::utils::dstd::StringView name) {
    return dftracer::utils::dstd::String(
        b.columns[static_cast<std::size_t>(bcol(b, name))].string_at(row));
}

// Row `r` of column `name` as text: `null`, a string, or a number.
inline dftracer::utils::dstd::String cell_text(
    const dftracer::utils::dataframe::DataFrame& f, std::int64_t r,
    dftracer::utils::dstd::StringView name) {
    const auto i = bcol(f, name);
    REQUIRE(i >= 0);
    const auto& c = f.columns[static_cast<std::size_t>(i)];
    if (c.is_null(r)) return "null";
    if (c.type() == dftracer::utils::dataframe::TypeId::String)
        return bstr(f, r, name);
    const double d = bnum(f, r, name);
    if (d == static_cast<double>(static_cast<long long>(d)))
        return dftracer::utils::dstd::to_string(static_cast<long long>(d));
    return dftracer::utils::dstd::to_string(d);
}

// The cells of column `name` as text, row by row.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>
column_texts(const dftracer::utils::dataframe::DataFrame& f,
             dftracer::utils::dstd::StringView name) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        out.push_back(cell_text(f, r, name));
    return out;
}

// Column `value_col` by the text of column `key_col`, per row.
inline dftracer::utils::dstd::Map<dftracer::utils::dstd::String, double>
number_by_key(const dftracer::utils::dataframe::DataFrame& f,
              dftracer::utils::dstd::StringView key_col,
              dftracer::utils::dstd::StringView value_col) {
    dftracer::utils::dstd::Map<dftracer::utils::dstd::String, double> out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        out[bstr(f, r, key_col)] = bnum(f, r, value_col);
    return out;
}

// Likewise with a text column as the value.
inline dftracer::utils::dstd::Map<dftracer::utils::dstd::String,
                                  dftracer::utils::dstd::String>
text_by_key(const dftracer::utils::dataframe::DataFrame& f,
            dftracer::utils::dstd::StringView key_col,
            dftracer::utils::dstd::StringView value_col) {
    dftracer::utils::dstd::Map<dftracer::utils::dstd::String,
                               dftracer::utils::dstd::String>
        out;
    for (std::int64_t r = 0; r < f.num_rows(); ++r)
        out[bstr(f, r, key_col)] = bstr(f, r, value_col);
    return out;
}

// A DataFrame rendered row by row (String columns are the group keys, numeric
// columns the values), sorted, for order-independent comparison.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> canon_rows(
    const dftracer::utils::dataframe::DataFrame& df) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> rows;
    for (std::int64_t i = 0; i < df.num_rows(); ++i) {
        dftracer::utils::dstd::String s;
        for (const auto& c : df.columns) {
            if (c.type() == dftracer::utils::dataframe::TypeId::String) {
                s += dftracer::utils::dstd::String(c.string_at(i)) + "|";
            } else if (c.type() == dftracer::utils::dataframe::TypeId::Int64) {
                s += dftracer::utils::dstd::to_string(
                         static_cast<double>(c.data<std::int64_t>()[i])) +
                     "|";
            } else if (c.type() == dftracer::utils::dataframe::TypeId::Uint64) {
                s += dftracer::utils::dstd::to_string(
                         static_cast<double>(c.data<std::uint64_t>()[i])) +
                     "|";
            } else {
                s +=
                    dftracer::utils::dstd::to_string(c.data<double>()[i]) + "|";
            }
        }
        rows.push_back(std::move(s));
    }
    std::sort(rows.begin(), rows.end());
    return rows;
}

// One text key per row over the named columns, in the order given, sorted, so
// two results compare as multisets of rows when their row order is
// unspecified. A null cell has its own key.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>
sorted_row_keys(
    const dftracer::utils::dataframe::DataFrame& b,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> cols) {
    using T = dftracer::utils::dataframe::TypeId;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> keys;
    dftracer::utils::dstd::Vector<dftracer::utils::dataframe::Series> mat;
    for (const auto& name : cols)
        mat.push_back(
            b.columns[static_cast<std::size_t>(bcol(b, name))].materialize());
    for (std::int64_t r = 0; r < b.num_rows(); ++r) {
        dftracer::utils::dstd::String key;
        for (const auto& col : mat) {
            if (col.is_null(r)) {
                key += "\x01null";
            } else if (col.type() == T::Float64) {
                char buf[40];
                const char* const end = dftracer::utils::dstd::to_chars_general(
                    buf, buf + sizeof buf, col.data<double>()[r], 17);
                key.append(buf, end != nullptr
                                    ? static_cast<std::size_t>(end - buf)
                                    : 0);
            } else {
                key += dftracer::utils::dataframe::cell_to_string(col, r);
            }
            key += '\x1f';
        }
        keys.push_back(std::move(key));
    }
    std::sort(keys.begin(), keys.end());
    return keys;
}

inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>
sorted_row_keys(const dftracer::utils::dataframe::DataFrame& b) {
    auto cols = dftracer::utils::dstd::to_strings(b.names);
    std::sort(cols.begin(), cols.end());
    return sorted_row_keys(b, cols);
}

// A mixed(30 POSIX "read", 20 STDIO "fwrite") trace whose index is built once
// and shared read-only across query cases. Building an index per case is
// very slow under Valgrind, so read-only cases reuse this instead of rebuilding
// the same data. doctest runs cases serially, so concurrent access is not a
// concern.
struct SharedIndexedTrace {
    dftu_utils_test::TestEnvironment env{200};
    dftracer::utils::dstd::Path gz;
    dftracer::utils::dstd::Path idx;
    SharedIndexedTrace() {
        gz = create_mixed_trace(env, 30, 20);
        idx = dftracer::utils::trace::internal::determine_index_path(gz);
        StringSink sink;
        dftu_utils_test::ok(
            dftracer::utils::trace::views::View::from_file(gz, idx)
                .sink_json(sink)
                .get());
    }
};

// 50-event fixture (30 POSIX "read" + 20 STDIO "fwrite"), indexed once.
inline const SharedIndexedTrace& shared_trace() {
    static SharedIndexedTrace t;
    return t;
}

// The partials as a contiguous array a call can borrow, in place of a braced
// list, which does not convert to a Span.
template <class... S>
std::array<dftracer::utils::dstd::StringView, sizeof...(S)> partial_views(
    const S&... partials) {
    return {dftracer::utils::dstd::StringView(partials)...};
}

// The `n` of every row of `df`, keyed by the time bucket the row is in.
inline dftracer::utils::dstd::Map<std::int64_t, std::int64_t> bucket_counts_of(
    const dftracer::utils::dataframe::DataFrame& df) {
    dftracer::utils::dstd::Map<std::int64_t, std::int64_t> out;
    const auto& b = df.columns[df.column_index("time_bucket")];
    const auto& n = df.columns[df.column_index("n")];
    for (std::int64_t i = 0; i < n.length(); ++i)
        out[dftu_utils_test::to_number<long long>(dftracer::utils::dstd::String(
            b.string_at(i)))] += n.values<std::int64_t>()[i];
    return out;
}

}  // namespace test_view_common

#endif  // DFTRACER_UTILS_TESTS_VIEW_COMMON_H
