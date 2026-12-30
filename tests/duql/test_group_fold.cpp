// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/query/group_fold.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>

using namespace dftracer::utils;

using Cells = dstd::Vector<dstd::Optional<dstd::String>>;

namespace {

dataframe::Series strs(const Cells& cells) {
    dstd::Vector<dstd::StringView> v;
    for (const auto& cell : cells)
        v.emplace_back(cell ? dstd::StringView(*cell) : dstd::StringView());
    return dataframe::Series::strings(v, dataframe::bitmap_of(cells).data());
}

dataframe::Series ints(std::initializer_list<std::int64_t> v) {
    return dataframe::Series::flat_i64(v.begin(),
                                       static_cast<std::int64_t>(v.size()));
}

dataframe::DataFrame batch(dataframe::Series k, dataframe::Series v) {
    dataframe::DataFrame f;
    f.names = dstd::make_shared_strings({"k", "v"});
    f.columns.push_back(std::move(k));
    f.columns.push_back(std::move(v));
    return f;
}

template <class... Batches>
dataframe::DataFrame fold(dataframe::DataType key_type, Batches... bs) {
    dataframe::query::FoldAgg a;
    a.op = dataframe::query::FoldOp::CountDistinct;
    a.in = 1;
    a.type = dataframe::scalar(dataframe::TypeId::Int64);
    dataframe::query::GroupFold g({key_type}, {a});
    (dftu_utils_test::ok(g.add(std::move(bs))), ...);
    return dftu_utils_test::ok(g.finish({"k", "d"}));
}

dstd::Vector<std::int64_t> counts(const dataframe::DataFrame& f) {
    const dataframe::Series& d = f.columns[1];
    return {d.data<std::int64_t>(), d.data<std::int64_t>() + d.length()};
}

}  // namespace

TEST_CASE("count_distinct by a string key keeps first-seen order and nulls") {
    const dataframe::DataFrame out =
        fold(dataframe::scalar(dataframe::TypeId::String),
             batch(strs({"a", "b", "a", dstd::nullopt, "b", "a"}),
                   strs({"x", "y", "x", "z", dstd::nullopt, "w"})),
             batch(strs({"c", dstd::nullopt, "a", "b"}),
                   strs({"x", "z", "x", "y"})));
    REQUIRE(out.num_rows() == 4);
    CHECK(out.columns[0].string_at(0) == "a");
    CHECK(out.columns[0].string_at(1) == "b");
    CHECK(out.columns[0].is_null(2));
    CHECK(out.columns[0].string_at(3) == "c");
    CHECK(counts(out) == dstd::Vector<std::int64_t>{2, 1, 1, 1});
}

TEST_CASE("a string that spells the null key is its own group") {
    const dataframe::DataFrame out =
        fold(dataframe::scalar(dataframe::TypeId::String),
             batch(strs({dstd::String(1, '\0'), dstd::nullopt, ""}),
                   strs({"p", "q", "r"})));
    REQUIRE(out.num_rows() == 3);
    CHECK(counts(out) == dstd::Vector<std::int64_t>{1, 1, 1});
}

TEST_CASE("count_distinct over a JSON column reads values, not text") {
    const dataframe::DataFrame out =
        fold(dataframe::scalar(dataframe::TypeId::String),
             batch(strs({"a", "a", "a", "a"}),
                   strs({"1", "1.0", "\"1\"", dstd::nullopt}).as_json()));
    REQUIRE(out.num_rows() == 1);
    CHECK(counts(out) == dstd::Vector<std::int64_t>{2});
}

TEST_CASE("count_distinct by an integer key takes the general path") {
    const dataframe::DataFrame out = fold(
        dataframe::scalar(dataframe::TypeId::Int64),
        batch(ints({2, 1, 2, 1, 3}), strs({"a", "a", "a", "b", dstd::nullopt})),
        batch(ints({3, 2}), strs({"c", "b"})));
    REQUIRE(out.num_rows() == 3);
    const std::int64_t* k = out.columns[0].data<std::int64_t>();
    CHECK(k[0] == 2);
    CHECK(k[1] == 1);
    CHECK(k[2] == 3);
    CHECK(counts(out) == dstd::Vector<std::int64_t>{2, 2, 1});
}

TEST_CASE("a null in the first key and one in the second stay two groups") {
    const std::int64_t first[] = {0, 1};
    const std::int64_t second[] = {1, 0};
    const std::uint8_t at_1 = 0b10;
    const std::uint8_t at_0 = 0b01;
    dataframe::DataFrame f;
    f.names = dstd::make_shared_strings({"a", "b"});
    f.columns.push_back(dataframe::Series::flat_i64(first, 2, &at_1));
    f.columns.push_back(dataframe::Series::flat_i64(second, 2, &at_0));
    const dataframe::DataType i64 = dataframe::scalar(dataframe::TypeId::Int64);
    dataframe::query::GroupFold g({i64, i64}, {});
    dftu_utils_test::ok(g.add(std::move(f)));
    CHECK(dftu_utils_test::ok(g.finish({"a", "b"})).num_rows() == 2);
}

TEST_CASE("extremes order bools before numbers and numbers before text") {
    dataframe::query::FoldAgg lo;
    lo.in = lo.by = 1;
    lo.op = dataframe::query::FoldOp::Argmin;
    lo.type = dataframe::scalar(dataframe::TypeId::Unknown);
    auto hi = lo;
    hi.op = dataframe::query::FoldOp::Argmax;
    dataframe::query::GroupFold g({dataframe::scalar(dataframe::TypeId::Int64)},
                                  {lo, hi});
    dftu_utils_test::ok(
        g.add(batch(ints({0, 0, 0, 1, 1}),
                    strs({"-3", "true", "\"0\"", "1", "false"}).as_json())));
    const auto out = dftu_utils_test::ok(g.finish({"k", "lo", "hi"}));
    REQUIRE(out.num_rows() == 2);
    CHECK(out.columns[1].string_at(0) == "true");
    CHECK(out.columns[1].string_at(1) == "false");
    CHECK(out.columns[2].string_at(0) == "\"0\"");
    CHECK(out.columns[2].string_at(1) == "1");
}

TEST_CASE("an extreme without a winner keeps the input type") {
    dataframe::query::FoldAgg lo;
    lo.in = lo.by = 1;
    lo.op = dataframe::query::FoldOp::Argmin;
    lo.type = dataframe::scalar(dataframe::TypeId::Unknown);
    dataframe::query::GroupFold g({dataframe::scalar(dataframe::TypeId::Int64)},
                                  {lo});
    const auto type = dataframe::TypeId::Float64;
    dftu_utils_test::ok(
        g.add(batch(ints({0}), dataframe::Series::nulls(type, 1))));
    const auto out = dftu_utils_test::ok(g.finish({"k", "lo"}));
    REQUIRE(out.num_rows() == 1);
    CHECK(out.columns[1].type() == type);
    CHECK(out.columns[1].is_null(0));
}

TEST_CASE("an incompatible arg_min result names its column") {
    dataframe::query::FoldAgg lo;
    lo.in = 1;
    lo.by = 0;
    lo.op = dataframe::query::FoldOp::Argmin;
    lo.type = dataframe::scalar(dataframe::TypeId::Unknown);
    dataframe::query::GroupFold g({dataframe::scalar(dataframe::TypeId::Int64)},
                                  {lo});
    dftu_utils_test::ok(g.add(batch(ints({0}), ints({1}))));
    const std::int32_t offsets[] = {0, 1};
    dftu_utils_test::ok(
        g.add(batch(ints({1}), dataframe::Series::list(offsets, ints({2})))));
    const auto out = g.finish({"k", "chosen"});
    REQUIRE_FALSE(out.has_value());
    CHECK(out.error().message().find("'chosen'") != dstd::StringView::npos);
}

TEST_CASE("wide text extremes compare the whole value") {
    dataframe::query::FoldAgg lo;
    lo.in = lo.by = 1;
    lo.op = dataframe::query::FoldOp::Argmin;
    const auto type = dataframe::TypeId::LargeString;
    lo.type = dataframe::scalar(type);
    dataframe::query::GroupFold g({dataframe::scalar(dataframe::TypeId::Int64)},
                                  {lo});
    dftu_utils_test::ok(
        g.add(batch(ints({0, 0}), strs({"z", "a"}).cast(type))));
    const auto out = dftu_utils_test::ok(g.finish({"k", "lo"}));
    REQUIRE(out.columns[1].type() == type);
    CHECK(out.columns[1].string_at(0) == "a");
}

TEST_CASE("extremes skip NaN and leave an all-NaN group null") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double values[] = {nan, nan, 3.5, -1.5, nan};
    dataframe::query::FoldAgg lo;
    lo.in = lo.by = 1;
    lo.op = dataframe::query::FoldOp::Argmin;
    lo.type = dataframe::scalar(dataframe::TypeId::Float64);
    auto hi = lo;
    hi.op = dataframe::query::FoldOp::Argmax;
    dataframe::query::GroupFold g({dataframe::scalar(dataframe::TypeId::Int64)},
                                  {lo, hi});
    dftu_utils_test::ok(g.add(
        batch(ints({0, 1, 0, 0, 0}), dataframe::Series::flat_f64(values, 5))));
    const auto out = dftu_utils_test::ok(g.finish({"k", "lo", "hi"}));
    REQUIRE(out.num_rows() == 2);
    CHECK(out.columns[1].data<double>()[0] == -1.5);
    CHECK(out.columns[2].data<double>()[0] == 3.5);
    CHECK(out.columns[1].is_null(1));
    CHECK(out.columns[2].is_null(1));
}

TEST_CASE("arg_max skips NaN and compares an integer with a double exactly") {
    dataframe::query::FoldAgg hi;
    hi.in = 0;
    hi.by = 1;
    hi.op = dataframe::query::FoldOp::Argmax;
    hi.type = dataframe::scalar(dataframe::TypeId::Int64);
    dataframe::query::GroupFold g({}, {hi});
    constexpr std::int64_t edge = std::int64_t{1} << 53;
    const double by[] = {std::numeric_limits<double>::quiet_NaN(),
                         static_cast<double>(edge)};
    dftu_utils_test::ok(
        g.add(batch(ints({1, 2}), dataframe::Series::flat_f64(by, 2))));
    dftu_utils_test::ok(g.add(batch(ints({3}), ints({edge + 1}))));
    const auto out = dftu_utils_test::ok(g.finish({"winner"}));
    REQUIRE(out.num_rows() == 1);
    CHECK(out.columns[0].data<std::int64_t>()[0] == 3);
}

TEST_CASE("a float key groups every NaN together and -0.0 with 0.0") {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double keys[] = {nan, -0.0, 0.0, -nan, 1.5, nan};
    const dataframe::DataFrame out =
        fold(dataframe::scalar(dataframe::TypeId::Float64),
             batch(dataframe::Series::flat_f64(keys, 6),
                   strs({"a", "b", "c", "d", "e", "f"})));
    REQUIRE(out.num_rows() == 3);
    CHECK(counts(out) == dstd::Vector<std::int64_t>{3, 2, 1});
}

TEST_CASE("a JSON batch and a plain batch share groups and distinct values") {
    const dataframe::DataFrame mixed = fold(
        dataframe::scalar(dataframe::TypeId::String),
        batch(strs({"a", "a\"b", "a", dstd::nullopt}),
              strs({"x", "q\"r", "x", "z"})),
        batch(strs({"\"a\"", "\"a\\\"b\"", dstd::nullopt, "\"c\""}).as_json(),
              strs({"\"x\"", "\"q\\\"r\"", "\"z\"", "\"x\""}).as_json()));
    const dataframe::DataFrame plain =
        fold(dataframe::scalar(dataframe::TypeId::String),
             batch(strs({"a", "a\"b", "a", dstd::nullopt}),
                   strs({"x", "q\"r", "x", "z"})),
             batch(strs({"a", "a\"b", dstd::nullopt, "c"}),
                   strs({"x", "q\"r", "z", "x"})));
    REQUIRE(mixed.num_rows() == 4);
    REQUIRE(plain.num_rows() == 4);
    for (std::int64_t i = 0; i < 4; ++i)
        CHECK(mixed.columns[0].is_null(i) == plain.columns[0].is_null(i));
    CHECK(counts(mixed) == counts(plain));
    CHECK(counts(mixed) == dstd::Vector<std::int64_t>{1, 1, 1, 1});
}

TEST_CASE("a JSON number and the same text stay distinct") {
    const dataframe::DataFrame out =
        fold(dataframe::scalar(dataframe::TypeId::String),
             batch(strs({"5", "\"5\"", "5"}).as_json(),
                   strs({"5", "\"5\"", "\"5\""}).as_json()),
             batch(strs({"5", "5"}), strs({"5", "7"})));
    REQUIRE(out.num_rows() == 2);
    CHECK(out.columns[0].string_at(0) == "5");
    CHECK(counts(out) == dstd::Vector<std::int64_t>{2, 2});
}
