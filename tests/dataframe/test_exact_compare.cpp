// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/expr_ok.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/expr_handle.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::f64s;
using test_types::i64s;
using test_types::ints;

namespace {

// 2^53 is the last whole number before a double skips one.
constexpr std::int64_t TWO_53 = std::int64_t{1} << 53;
constexpr std::int64_t I64_MAX = std::numeric_limits<std::int64_t>::max();
constexpr std::uint64_t U64_MAX = std::numeric_limits<std::uint64_t>::max();

using Rows = dstd::Vector<std::int64_t>;

Series u64s(dstd::Vector<std::uint64_t> v) {
    return Series::flat(TypeId::Uint64, v.data(),
                        static_cast<std::int64_t>(v.size()));
}

Series times(dstd::Vector<std::int64_t> v, TimeUnit unit) {
    return test_types::make_temporal<std::int64_t>(TypeId::Timestamp, v, unit);
}

Rows rows_of(const Series& s) {
    REQUIRE(s.valid());
    return ints(s.cast(TypeId::Int64).materialize());
}

Rows bits_of(const Series& mask) {
    REQUIRE(mask.valid());
    REQUIRE(mask.type() == TypeId::Bool);
    Rows out;
    const std::uint8_t* bits = mask.data<std::uint8_t>();
    for (std::int64_t i = 0; i < mask.length(); ++i)
        out.push_back((bits[i >> 3] >> (i & 7)) & 1);
    return out;
}

Rows compared(const Series& a, const Series& b, dftu_cmp_op op) {
    return bits_of(
        Series{dftu_series_compare_series(a.handle(), b.handle(), op)});
}

// `fn(expr of a, expr of b)` over the two columns.
template <class Fn>
dstd::Result<Series> evaluated(const Series& a, const Series& b, Fn fn) {
    const Series* const inputs[] = {&a, &b};
    return eval(fn(expr_col(0), expr_col(1)), inputs);
}

dstd::Result<Series> compared_expr(const Series& a, const Series& b, CmpOp op) {
    return evaluated(a, b,
                     [op](Expr x, Expr y) { return expr_cmp_expr(op, x, y); });
}

struct TimePair {
    dstd::String name;
    Series a;
    Series b;
};

// Two columns of the same kind of time each, the second with a null, and the
// middle row equal in both.
dstd::Vector<TimePair> time_pairs() {
    using test_types::make_date32;
    using test_types::make_date64;
    using test_types::make_duration;
    using test_types::make_time32;
    using test_types::make_time64;
    using test_types::make_timestamp;
    constexpr std::int64_t DAY_MS = 86'400'000;
    const dstd::Vector<std::int64_t> milli{1500, 2000, 2500, 0};
    const dstd::Vector<std::int64_t> second{2, 2, 2, 9};
    const dstd::Vector<std::int32_t> milli32{1500, 2000, 2500, 0};
    const dstd::Vector<std::int32_t> second32{2, 2, 2, 9};
    const dstd::Vector<std::int64_t> micro{2'000'000, 2'000'000, 2'000'000, 9};
    const dstd::Vector<std::int32_t> days{1, 2, 3, 0};
    const dstd::Vector<std::int64_t> day_ms{2 * DAY_MS, 2 * DAY_MS, 2 * DAY_MS,
                                            9 * DAY_MS};
    dstd::Vector<TimePair> out;
    const dstd::Vector<std::int64_t> same_unit{2000, 2000, 2000, 9};
    const dstd::Vector<std::int32_t> day{2, 2, 2, 9};
    const auto add = [&out](dstd::String name, Series a, Series b) {
        const std::uint8_t valid[] = {0x07};
        test_types::set_validity(b.handle(), valid, b.length());
        out.push_back({std::move(name), std::move(a), std::move(b)});
    };
    add("one unit", make_timestamp(milli, TimeUnit::Milli),
        make_timestamp(same_unit, TimeUnit::Milli));
    add("two units", make_timestamp(milli, TimeUnit::Milli),
        make_timestamp(second, TimeUnit::Second));
    add("two zones", make_timestamp(milli, TimeUnit::Milli),
        make_timestamp(second, TimeUnit::Second, "America/New_York"));
    add("dates", make_date32(days), make_date32(day));
    add("dates of two types", make_date32(days), make_date64(day_ms));
    add("a date and a moment", make_date32(days),
        make_timestamp(day_ms, TimeUnit::Milli, ""));
    add("durations", make_duration(milli, TimeUnit::Milli),
        make_duration(second, TimeUnit::Second));
    add("times of day", make_time32(milli32, TimeUnit::Milli),
        make_time32(second32, TimeUnit::Second));
    add("times of day of two types", make_time32(milli32, TimeUnit::Milli),
        make_time64(micro, TimeUnit::Micro));
    return out;
}

}  // namespace

TEST_CASE("search_sorted reads no value under a null") {
    // Row 0 is valid; the nulls hide values in descending order.
    const std::uint8_t first[] = {0x01};
    const std::uint8_t none[] = {0x00};
    const std::int64_t whole[] = {1, 9, 5, 3};
    const std::int64_t whole_needle[] = {6};
    const double real[] = {1, 9, 5, 3};
    const double real_needle[] = {6};
    const Series columns[] = {Series::flat(TypeId::Int64, whole, 4, first),
                              Series::flat(TypeId::Float64, real, 4, first)};
    const Series needles[] = {
        Series::flat(TypeId::Int64, whole_needle, 1, none),
        Series::flat(TypeId::Float64, real_needle, 1, none)};
    for (const Series& column : columns)
        for (const Series& needle : needles) {
            CHECK(rows_of(column.search_sorted(needle)) == Rows{1});
            CHECK(rows_of(column.search_sorted(needle, true)) == Rows{4});
        }
}

TEST_CASE("search_sorted places integers that share a double") {
    const Series sorted = i64s({TWO_53 - 1, TWO_53, TWO_53 + 1, TWO_53 + 2});
    const Series needles = i64s({TWO_53, TWO_53 + 1, TWO_53 + 2, TWO_53 + 3});
    CHECK(rows_of(sorted.search_sorted(needles)) == Rows{1, 2, 3, 4});
    CHECK(rows_of(sorted.search_sorted(needles, true)) == Rows{2, 3, 4, 4});

    const Series large = u64s({U64_MAX - 2, U64_MAX - 1, U64_MAX});
    CHECK(rows_of(large.search_sorted(u64s({U64_MAX - 1, U64_MAX}))) ==
          Rows{1, 2});
}

TEST_CASE("search_sorted compares an integer and another type by value") {
    const Series sorted = i64s({-1, TWO_53, TWO_53 + 1});
    const double at = static_cast<double>(TWO_53);
    CHECK(rows_of(sorted.search_sorted(f64s({at, at + 2, -1.5, -0.5}))) ==
          Rows{1, 3, 0, 1});
    CHECK(rows_of(sorted.search_sorted(f64s({at}), true)) == Rows{2});
    CHECK(rows_of(f64s({-0.5, at, at + 2})
                      .search_sorted(i64s({0, TWO_53 + 1, TWO_53 + 2}))) ==
          Rows{1, 2, 2});
    CHECK(rows_of(sorted.search_sorted(u64s({U64_MAX, 0}))) == Rows{3, 1});
    CHECK(rows_of(u64s({1, U64_MAX}).search_sorted(i64s({-5, I64_MAX}))) ==
          Rows{0, 1});
}

TEST_CASE("search_sorted puts a NaN after every number") {
    const double nan = std::nan("");
    CHECK(rows_of(f64s({1, 2, nan}).search_sorted(f64s({nan, 3, 1.5}))) ==
          Rows{2, 2, 1});
    CHECK(rows_of(f64s({1, 2, nan}).search_sorted(f64s({nan}), true)) ==
          Rows{3});
    CHECK(rows_of(i64s({1, 2}).search_sorted(f64s({nan}))) == Rows{2});
}

TEST_CASE("cut compares integers with edges of another type by value") {
    const double at = static_cast<double>(TWO_53);
    const Series values = i64s({TWO_53 - 1, TWO_53, TWO_53 + 1, TWO_53 + 2});
    CHECK(rows_of(values.cut(f64s({at, at + 2}))) == Rows{0, 1, 1, 2});
    CHECK(rows_of(values.cut(f64s({at, at + 2}), DFTU_CUT_RIGHT)) ==
          Rows{0, 0, 1, 1});
    CHECK(rows_of(u64s({0, U64_MAX - 1, U64_MAX}).cut(u64s({U64_MAX}))) ==
          Rows{0, 0, 1});
    CHECK(rows_of(u64s({0, U64_MAX}).cut(i64s({-1, 5}))) == Rows{1, 2});
}

TEST_CASE("a compare of two columns of number types is by value") {
    const double at = static_cast<double>(TWO_53);
    const Series a = i64s({TWO_53, TWO_53 + 1, -1});
    CHECK(compared(a, f64s({at, at, -1}), DFTU_CMP_EQ) == Rows{1, 0, 1});
    CHECK(compared(a, f64s({at, at, -1}), DFTU_CMP_GT) == Rows{0, 1, 0});
    CHECK(compared(a, u64s({1u << 3, U64_MAX, U64_MAX}), DFTU_CMP_LT) ==
          Rows{0, 1, 1});
    CHECK(compared(u64s({U64_MAX}), f64s({18446744073709551616.0}),
                   DFTU_CMP_LT) == Rows{1});
}

TEST_CASE("is_duplicated keeps integers that share a double apart") {
    CHECK(bits_of(i64s({TWO_53, TWO_53 + 1, 7, 7}).is_duplicated()) ==
          Rows{0, 0, 1, 1});
    CHECK(bits_of(u64s({U64_MAX, U64_MAX - 1}).is_unique()) == Rows{1, 1});
}

TEST_CASE("times of two units meet as moments") {
    const Series milli = times({1000, 1500, 2000}, TimeUnit::Milli);
    const Series second = times({1, 2}, TimeUnit::Second);
    CHECK(rows_of(milli.search_sorted(second)) == Rows{0, 2});
    CHECK(rows_of(second.search_sorted(milli)) == Rows{0, 1, 1});
    CHECK(rows_of(milli.cut(second)) == Rows{1, 1, 2});
    CHECK(bits_of(milli.is_in(second)) == Rows{1, 0, 1});
    CHECK(compared(milli, times({1, 1, 3}, TimeUnit::Second), DFTU_CMP_EQ) ==
          Rows{1, 0, 0});
    // A time past the range of the finer unit is no wrong answer.
    CHECK_FALSE(times({1}, TimeUnit::Nano)
                    .search_sorted(times({I64_MAX / 1000}, TimeUnit::Second))
                    .valid());
}

TEST_CASE("an expression compares two columns of times as a Series does") {
    struct Case {
        CmpOp op;
        dftu_cmp_op code;
        Rows want;
    };
    const Case cases[] = {{CmpOp::Lt, DFTU_CMP_LT, {1, 0, 0}},
                          {CmpOp::Le, DFTU_CMP_LE, {1, 1, 0}},
                          {CmpOp::Gt, DFTU_CMP_GT, {0, 0, 1}},
                          {CmpOp::Ge, DFTU_CMP_GE, {0, 1, 1}},
                          {CmpOp::Eq, DFTU_CMP_EQ, {0, 1, 0}},
                          {CmpOp::Ne, DFTU_CMP_NE, {1, 0, 1}}};
    for (const TimePair& p : time_pairs()) {
        CAPTURE(p.name);
        for (const Case& c : cases) {
            CAPTURE(c.code);
            const auto got = compared_expr(p.a, p.b, c.op);
            REQUIRE(got.has_value());
            REQUIRE(got->length() == 4);
            CHECK(got->is_null(3));
            CHECK(bits_of(got->slice(0, 3).materialize()) == c.want);
            CHECK(bits_of(Series{dftu_series_compare_series(
                                     p.a.handle(), p.b.handle(), c.code)}
                              .slice(0, 3)
                              .materialize()) == c.want);
        }
    }
}

TEST_CASE("an expression compares a Bool and a number as a Series does") {
    const Series flag{dftu_series_compare_series(
        i64s({1, 0, 1, 0}).handle(), i64s({0, 0, 0, 0}).handle(), DFTU_CMP_GT)};
    const Series whole = i64s({1, 1, 0, -1});
    const Series real = f64s({1.0, 0.5, 2.0, 0.0});
    for (const Series* other : {&whole, &real})
        for (const auto& [op, code] :
             {dstd::make_pair(CmpOp::Lt, DFTU_CMP_LT),
              dstd::make_pair(CmpOp::Eq, DFTU_CMP_EQ)}) {
            const auto got = compared_expr(flag, *other, op);
            const auto turned = compared_expr(*other, flag, op);
            REQUIRE(got.has_value());
            REQUIRE(turned.has_value());
            CHECK(bits_of(*got) == compared(flag, *other, code));
            CHECK(bits_of(*turned) == compared(*other, flag, code));
        }
    CHECK(bits_of(*compared_expr(flag, whole, CmpOp::Lt)) == Rows{0, 1, 0, 0});
}

TEST_CASE("two columns with no common kind of time do not compare") {
    const Series moment = times({1, 2}, TimeUnit::Second);
    const Series span = test_types::make_duration(
        dstd::Vector<std::int64_t>{1, 2}, TimeUnit::Second);
    const Series clock = test_types::make_time64(
        dstd::Vector<std::int64_t>{1, 2}, TimeUnit::Micro);
    const Series* kinds[] = {&moment, &span, &clock};
    for (const Series* a : kinds)
        for (const Series* b : kinds) {
            if (a == b) continue;
            CHECK(
                dftu_utils_test::is_invalid(compared_expr(*a, *b, CmpOp::Eq)));
            CHECK_FALSE(Series{dftu_series_compare_series(
                                   a->handle(), b->handle(), DFTU_CMP_EQ)}
                            .valid());
        }
    CHECK(compared(moment, i64s({1, 3}), DFTU_CMP_EQ) == Rows{1, 0});
    CHECK(dftu_utils_test::is_invalid(
        compared_expr(moment, i64s({1, 2}), CmpOp::Eq)));
    // A time past the range of the finer unit is no wrong answer.
    CHECK_FALSE(compared_expr(times({1}, TimeUnit::Nano),
                              times({I64_MAX / 1000}, TimeUnit::Second),
                              CmpOp::Lt)
                    .has_value());
}

TEST_CASE("is_in matches times as moments and refuses two kinds of time") {
    const Series whole = times({1, 2, 3}, TimeUnit::Second);
    const Series milli = times({2, 3000, 1500}, TimeUnit::Milli);
    const Series span = test_types::make_duration(
        dstd::Vector<std::int64_t>{1, 2}, TimeUnit::Second);
    const auto found = [](const Series& a, const Series& values) {
        const Series* const inputs[] = {&a};
        return eval(expr_is_in(expr_col(0), values.share()), inputs);
    };
    CHECK(bits_of(whole.is_in(milli)) == Rows{0, 0, 1});
    CHECK(bits_of(milli.is_in(whole)) == Rows{0, 1, 0});
    CHECK(bits_of(*found(whole, milli)) == Rows{0, 0, 1});
    CHECK_FALSE(whole.is_in(span).valid());
    CHECK_FALSE(span.is_in(whole).valid());
    CHECK(dftu_utils_test::is_invalid(found(whole, span)));
    CHECK(expr_canonical(expr_is_in(expr_col(0), whole.share())) !=
          expr_canonical(
              expr_is_in(expr_col(0), times({1, 2, 3}, TimeUnit::Milli))));
}

TEST_CASE("the least and the greatest of two columns of times keep the type") {
    const auto extreme = [](const Series& a, const Series& b, bool least) {
        return evaluated(a, b, [least](Expr x, Expr y) {
            const Expr args[] = {x, y};
            return expr_extreme(args, least);
        });
    };
    const std::uint8_t valid[] = {0x07};
    Series a = test_types::make_timestamp(
        dstd::Vector<std::int64_t>{1, 5, 3, 4}, TimeUnit::Milli);
    Series b = test_types::make_timestamp(
        dstd::Vector<std::int64_t>{2, 4, 3, 9}, TimeUnit::Milli);
    test_types::set_validity(b.handle(), valid, 4);
    for (const bool least : {true, false}) {
        CAPTURE(least);
        const auto got = extreme(a, b, least);
        REQUIRE(got.has_value());
        CHECK(got->type() == TypeId::Timestamp);
        CHECK(got->handle()->time_unit() == TimeUnit::Milli);
        CHECK(got->handle()->timezone() == "UTC");
        CHECK(got->is_null(3));
        CHECK(rows_of(got->slice(0, 3).materialize()) ==
              (least ? Rows{1, 4, 3} : Rows{2, 5, 3}));
    }
    CHECK(dftu_utils_test::is_invalid(
        extreme(a, times({1, 2, 3, 4}, TimeUnit::Second), true)));
}
