// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/ints_series.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/view_builder.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dataframe/kernels/sort.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;

namespace {

dstd::Vector<dataframe::ColumnReader> views(
    std::initializer_list<const dataframe::Series*> s) {
    dstd::Vector<dataframe::ColumnReader> out;
    for (const dataframe::Series* c : s) out.emplace_back(*c);
    return out;
}

dstd::Vector<std::int64_t> order_of(
    dstd::Span<const dataframe::ColumnReader> keys, std::int64_t n) {
    const auto order = dataframe::order_rows(keys, n);
    return {order->begin(), order->end()};
}

}  // namespace

TEST_CASE("order_rows sorts nulls last and ties by row") {
    const dataframe::Series a = ints({3, 1, 2, 1, 9}, {1, 1, 1, 1, 0});
    const auto keys = views({&a});
    const dstd::Vector<std::int64_t> want = {1, 3, 2, 0, 4};
    CHECK(order_of(keys, 5) == want);
}

TEST_CASE("order_rows orders by several keys") {
    const dataframe::Series a = ints({1, 1, 0, 1});
    const dataframe::Series b = ints({5, 4, 9, 4});
    const auto keys = views({&a, &b});
    const dstd::Vector<std::int64_t> want = {2, 1, 3, 0};
    CHECK(order_of(keys, 4) == want);
    CHECK(order_of({}, 3) == dstd::Vector<std::int64_t>{0, 1, 2});
}

TEST_CASE("order_rows orders strings, unsigned and floats") {
    const dataframe::Series s = dataframe::Series::strings(
        dstd::Vector<dstd::String>{"b", "a", "ab", "b"});
    CHECK(order_of(views({&s}), 4) == dstd::Vector<std::int64_t>{1, 2, 0, 3});

    const std::uint64_t u[] = {5, 1, std::numeric_limits<std::uint64_t>::max()};
    const dataframe::Series us =
        dataframe::Series::flat(dataframe::TypeId::Uint64, u, 3);
    CHECK(order_of(views({&us}), 3) == dstd::Vector<std::int64_t>{1, 0, 2});

    const double f[] = {1.5, std::nan(""), -2.0, std::nan("")};
    const dataframe::Series fs = dataframe::Series::flat_f64(f, 4);
    CHECK(order_of(views({&fs}), 4) == dstd::Vector<std::int64_t>{2, 0, 1, 3});
}

TEST_CASE("run_end finds the run of equal keys, nulls equal nulls") {
    const dataframe::Series a = ints({1, 1, 2, 0, 0}, {1, 1, 1, 0, 0});
    const auto keys = views({&a});
    const auto order = order_of(keys, 5);
    CHECK(dataframe::run_end(keys, order, 0) == 2);
    CHECK(dataframe::run_end(keys, order, 2) == 3);
    CHECK(dataframe::run_end(keys, order, 3) == 5);
    CHECK(dataframe::same_keys(keys, 3, 4));
    CHECK_FALSE(dataframe::same_keys(keys, 0, 3));
}

TEST_CASE("a column view supports ordered types only") {
    CHECK(dataframe::ColumnReader::supports(dataframe::TypeId::Int64));
    CHECK_FALSE(dataframe::ColumnReader::supports(dataframe::TypeId::List));
}

TEST_CASE("every float order in the library is the order of compare_doubles") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const dstd::Vector<double> base = {nan, 1.0,  -0.0, 0.0, -inf,
                                       inf, -1.0, nan,  0.0};
    dstd::Vector<double> x;
    dstd::Vector<float> xf;
    dstd::Vector<std::int64_t> row;
    for (int rep = 0; rep < 200; ++rep)
        for (double v : base) {
            row.push_back(static_cast<std::int64_t>(x.size()));
            x.push_back(v);
            xf.push_back(static_cast<float>(v));
        }
    const auto n = static_cast<std::int64_t>(x.size());

    // The reference: a stable sort by compare_doubles.
    dstd::Vector<std::int64_t> want(x.size());
    for (std::size_t i = 0; i < want.size(); ++i)
        want[i] = static_cast<std::int64_t>(i);
    dstd::stable_sort(
        want.begin(), want.end(), [&](std::int64_t a, std::int64_t b) {
            return dataframe::compare_doubles(x[static_cast<std::size_t>(a)],
                                              x[static_cast<std::size_t>(b)]) <
                   0;
        });
    const auto order_of = [&](const dataframe::Series& s) {
        dstd::Vector<std::int64_t> got;
        for (std::int64_t i = 0; i < s.length(); ++i)
            got.push_back(s.data<std::int64_t>()[i]);
        return got;
    };
    const dataframe::Series f64 = dataframe::Series::flat_f64(x.data(), n);
    const dataframe::Series f32 =
        dataframe::Series::flat(dataframe::TypeId::Float32, xf.data(), n);

    // The sort kernels.
    CHECK(order_of(dataframe::argsort(f64, false).materialize()) == want);
    CHECK(order_of(dataframe::argsort(f32, false).materialize()) == want);

    // The column view the window kernels and the spill merge read through.
    const dataframe::ColumnReader view(f64);
    for (std::int64_t a = 0; a < 20; ++a)
        for (std::int64_t b = 0; b < 20; ++b) {
            const int c = view.compare(a, b);
            const int w = dataframe::compare_doubles(
                x[static_cast<std::size_t>(a)], x[static_cast<std::size_t>(b)]);
            CHECK(((c > 0) - (c < 0)) == ((w > 0) - (w < 0)));
        }

    // The eager sorts, and the lazy sort that spills its runs and merges them
    // through KeyData.
    dataframe::DataFrame frame;
    frame.names = dstd::make_shared_strings({"x", "row"});
    frame.columns.push_back(f64.share());
    frame.columns.push_back(dataframe::Series::flat_i64(row.data(), n));
    CHECK(order_of(dftu_utils_test::ok(frame.sort_by("x", false))
                       .column("row")
                       .materialize()) == want);
    CHECK(
        order_of(dftu_utils_test::ok(
                     frame.sort_by_multi(
                         dftu_utils_test::span_of<dstd::String>({"x"}), false))
                     .column("row")
                     .materialize()) == want);
    dataframe::DataFrame spilled =
        dftu_utils_test::ok(dftracer::utils::default_runtime()
                                .submit(frame.lazy()
                                            .memory_budget(4096)
                                            .sort_by("x", false)
                                            .collect(64))
                                .get());
    CHECK(order_of(spilled.column("row").materialize()) == want);
}

TEST_CASE(
    "a float column with NaN and nulls sorts values, then NaN, then nulls") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const dstd::Vector<double> base = {nan, 1.0,  -0.0, 0.0, -inf,
                                       inf, -1.0, nan,  0.0};
    const std::int64_t n = 900;
    dstd::Vector<double> x(static_cast<std::size_t>(n));
    dstd::Vector<std::int64_t> row(static_cast<std::size_t>(n));
    dstd::Vector<std::uint8_t> valid(static_cast<std::size_t>((n + 7) / 8), 0);
    const auto is_null = [](std::int64_t i) { return i % 7 == 0; };
    for (std::int64_t i = 0; i < n; ++i) {
        const auto z = static_cast<std::size_t>(i);
        x[z] = base[z % base.size()];
        row[z] = i;
        if (!is_null(i))
            valid[z >> 3] |= static_cast<std::uint8_t>(1U << (z & 7));
    }
    dstd::Vector<std::int64_t> want(row);
    dstd::stable_sort(
        want.begin(), want.end(), [&](std::int64_t a, std::int64_t b) {
            if (is_null(a) || is_null(b)) return !is_null(a) && is_null(b);
            return dataframe::compare_doubles(x[static_cast<std::size_t>(a)],
                                              x[static_cast<std::size_t>(b)]) <
                   0;
        });
    const auto order_of = [](const dataframe::Series& s) {
        dstd::Vector<std::int64_t> got;
        for (std::int64_t i = 0; i < s.length(); ++i)
            got.push_back(s.data<std::int64_t>()[i]);
        return got;
    };
    dataframe::DataFrame frame;
    frame.names = dstd::make_shared_strings({"x", "row"});
    frame.columns.push_back(
        dataframe::Series::flat_f64(x.data(), n, valid.data()));
    frame.columns.push_back(dataframe::Series::flat_i64(row.data(), n));
    CHECK(order_of(dataframe::argsort(frame.columns[0], false).materialize()) ==
          want);
    CHECK(order_of(dftu_utils_test::ok(frame.sort_by("x", false))
                       .column("row")
                       .materialize()) == want);
    CHECK(order_of(dftu_utils_test::ok(
                       frame.sort_by_multi(
                           dftu_utils_test::span_of<dstd::String>({"x", "row"}),
                           false))
                       .column("row")
                       .materialize()) == want);
    const dataframe::DataFrame spilled =
        dftu_utils_test::ok(dftracer::utils::default_runtime()
                                .submit(frame.lazy()
                                            .memory_budget(4096)
                                            .sort_by("x", false)
                                            .collect(64))
                                .get());
    CHECK(order_of(spilled.column("row").materialize()) == want);
}

TEST_CASE("a column view of a nested type ends the process" * doctest::skip()) {
    fresh_process::announce_abort();
    dstd::Vector<std::int64_t> leaf{1, 2, 3};
    const dataframe::Series nested = dataframe::Series::list(
        dftu_utils_test::span_of<std::int32_t>({0, 1, 3}),
        dataframe::Series::flat_i64(leaf.data(), 3));
    const dataframe::ColumnReader view(nested);
    (void)view;
}

TEST_CASE("a column view of a nested type is fatal") {
    CHECK_FALSE(dataframe::ColumnReader::supports(dataframe::TypeId::List));
    auto result =
        fresh_process::run("a column view of a nested type ends the process");
    CHECK(result.aborted_with("has no order"));
}

TEST_CASE("an inline view row over 12 bytes ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    dataframe::ViewBuilder builder;
    builder.append_inline("thirteen bytes");
}

TEST_CASE("an inline view row over 12 bytes is fatal") {
    auto result =
        fresh_process::run("an inline view row over 12 bytes ends the process");
    CHECK(result.aborted_with("inline value over 12 bytes"));
}

TEST_CASE("planted keys past the end" * doctest::skip()) {
    dstd::Vector<double> keys(64, 1.0);
    dataframe::touch_keys(keys.data(), keys.size() + 1);
}

TEST_CASE("planted keys beside a write" * doctest::skip()) {
    dstd::Vector<double> keys(64, 1.0);
    dstd::Thread writer([&] { keys.back() = 2.0; });
    dataframe::touch_keys(keys.data(), keys.size());
    writer.join();
}
