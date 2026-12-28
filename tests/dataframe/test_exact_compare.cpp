// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <limits>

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
