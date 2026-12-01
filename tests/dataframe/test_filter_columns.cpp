// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/expr_ok.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <initializer_list>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;

using namespace dftracer::utils::dataframe;

namespace {

DataFrame run(dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    DataFrame out = dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
    for (Series& c : out.columns) c = c.materialize();
    return out;
}

DataFrame two_ints(std::initializer_list<std::int64_t> a,
                   std::initializer_list<std::uint8_t> av,
                   std::initializer_list<std::int64_t> b,
                   std::initializer_list<std::uint8_t> bv) {
    DataFrame d;
    d.names = dstd::make_shared_strings({"a", "b"});
    const auto n = static_cast<std::int64_t>(a.size());
    d.columns.push_back(
        Series::flat_i64(a.begin(), n, av.size() == 0 ? nullptr : av.begin()));
    d.columns.push_back(
        Series::flat_i64(b.begin(), n, bv.size() == 0 ? nullptr : bv.begin()));
    return d;
}

dstd::Vector<std::int64_t> column_of(const DataFrame& d,
                                     dstd::StringView name) {
    const Series& s = d.column(name);
    return {s.data<std::int64_t>(), s.data<std::int64_t>() + s.length()};
}

}  // namespace

TEST_CASE("filter keeps the rows where a column is at least another") {
    DataFrame d = two_ints({1, 5, 3}, {}, {2, 4, 3}, {});
    DataFrame out = run(
        d.lazy().filter(expr_cmp_expr(CmpOp::Ge, col(0), col(1))).collect(2));
    CHECK(column_of(out, "a") == dstd::Vector<std::int64_t>{5, 3});
    CHECK(column_of(out, "b") == dstd::Vector<std::int64_t>{4, 3});
}

TEST_CASE("a null on either side leaves the row out") {
    // a = 1, null, 3 and b = 2, 4, null; only row 0 has both sides.
    DataFrame d = two_ints({1, 0, 3}, {0x05}, {2, 4, 0}, {0x03});
    DataFrame out = run(
        d.lazy().filter(expr_cmp_expr(CmpOp::Lt, col(0), col(1))).collect(2));
    REQUIRE(out.num_rows() == 1);
    CHECK(column_of(out, "a")[0] == 1);
}

TEST_CASE("columns that cannot compare fail with an error naming both types") {
    DataFrame d;
    d.names = dstd::make_shared_strings({"s", "i"});
    dstd::Vector<dstd::StringView> words{"a", "b"};
    dstd::Vector<std::int64_t> ints{1, 2};
    d.columns.push_back(
        Series::strings(dstd::Span<const dstd::StringView>(words)));
    d.columns.push_back(Series::flat_i64(ints.data(), 2));
    const auto collected =
        dftracer::utils::default_runtime()
            .submit(d.lazy()
                        .filter(expr_cmp_expr(CmpOp::Lt, col(0), col(1)))
                        .collect(2))
            .get();
    REQUIRE_FALSE(collected.has_value());
    const dstd::String msg = collected.error().c_str();
    CHECK(msg.find("string") != dstd::String::npos);
    CHECK((msg.find("int64") != dstd::String::npos ||
           msg.find("integer") != dstd::String::npos));
}

TEST_CASE("the lazy filter equals the eager filter of the same mask") {
    DataFrame d = two_ints({1, 5, 3, 9, 2}, {}, {2, 4, 3, 1, 8}, {});
    const Expr pred = expr_cmp_expr(CmpOp::Gt, col(0), col(1));
    dstd::Vector<const Series*> inputs{&d.columns[0], &d.columns[1]};
    DataFrame eager = d.filter(dftu_utils_test::eval_ok(pred, inputs));
    DataFrame lazy = run(d.lazy().filter(pred).collect(2));
    CHECK(column_of(lazy, "a") == column_of(eager, "a"));
    CHECK(column_of(lazy, "b") == column_of(eager, "b"));
    CHECK(column_of(lazy, "a") == dstd::Vector<std::int64_t>{5, 9});
}

TEST_CASE("a mask longer than the frame gives no view past its rows") {
    constexpr std::int64_t N = std::int64_t{1} << 16;
    dstd::Vector<std::int64_t> values(static_cast<std::size_t>(N));
    for (std::size_t i = 0; i < values.size(); ++i)
        values[i] = static_cast<std::int64_t>(i);
    DataFrame d;
    d.names = dstd::make_shared_strings({"a"});
    d.columns.push_back(Series::flat_i64(values.data(), N));
    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>(N / 8 + 1), 0xFF);
    const Series mask = Series::flat(TypeId::Bool, bits.data(), N + 1);
    // The gather refuses a position past the rows: the column is invalid.
    const DataFrame out = d.filter(mask);
    for (const Series& c : out.columns) CHECK_FALSE(c.valid());
}
