// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/dataframe_handle.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numeric>
#include <random>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::cells;
using test_types::frame;
using test_types::I;
using test_types::materialized;
using test_types::NI;
using test_types::S;
using test_types::str_col;
using test_types::str_list;
using test_types::validity_of;

namespace {

const S NS = dstd::nullopt;

template <class T>
dstd::Vector<T> values_of(dstd::Vector<I> v) {
    dstd::Vector<T> out(v.size(), T{});
    for (std::size_t i = 0; i < v.size(); ++i)
        if (v[i]) out[i] = static_cast<T>(*v[i]);
    return out;
}

// Float64 stores v * 0.5 so a double column holds fractional times.
Series typed(TypeId type, dstd::Vector<I> v) {
    const auto n = static_cast<std::int64_t>(v.size());
    const dstd::Vector<std::uint8_t> bits = validity_of(v);
    switch (type) {
        case TypeId::Int32: {
            const auto d = values_of<std::int32_t>(v);
            return Series::flat(type, d.data(), n, bits.data());
        }
        case TypeId::Uint64: {
            const auto d = values_of<std::uint64_t>(v);
            return Series::flat(type, d.data(), n, bits.data());
        }
        case TypeId::Float64: {
            auto d = values_of<double>(v);
            for (double& x : d) x *= 0.5;
            return Series::flat(type, d.data(), n, bits.data());
        }
        default: {
            const auto d = values_of<std::int64_t>(v);
            return Series::flat(TypeId::Int64, d.data(), n, bits.data());
        }
    }
}

double tval(TypeId type, std::int64_t v) {
    return type == TypeId::Float64 ? static_cast<double>(v) * 0.5
                                   : static_cast<double>(v);
}

Series i64s(dstd::Vector<I> v) { return typed(TypeId::Int64, v); }

Series u64s(dstd::Vector<std::uint64_t> v) {
    return Series::flat(TypeId::Uint64, v.data(),
                        static_cast<std::int64_t>(v.size()));
}

Series f64s(dstd::Vector<double> v) {
    return Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size()));
}

Series strs(dstd::Vector<S> v) {
    dstd::Vector<dstd::StringView> views;
    views.reserve(v.size());
    for (const S& s : v)
        views.emplace_back(s ? dstd::StringView(*s) : dstd::StringView());
    const dstd::Vector<std::uint8_t> bits = validity_of(v);
    return Series::strings(dstd::Span<const dstd::StringView>(views),
                           bits.data());
}

dstd::Vector<I> i64_col_checked(const DataFrame& d, dstd::StringView name) {
    Series c = materialized(d, name);
    REQUIRE(c.type() == TypeId::Int64);
    return cells<std::int64_t>(c);
}

DataFrame ts_frame(dstd::Vector<I> ts) { return frame({"ts"}, i64s(ts)); }

DataFrame ts_vals(dstd::Vector<I> ts, dstd::Vector<S> vals) {
    return frame({"ts", "val"}, i64s(ts), strs(vals));
}

DataFrame asof_g(const DataFrame& l, const DataFrame& r, AsofDirection dir,
                 dstd::Optional<double> tol = dstd::nullopt) {
    return dftu_utils_test::ok(dataframe::asof(l, r, "ts", {}, dir, tol));
}

DataFrame points(dstd::Vector<I> p) { return frame({"point"}, i64s(p)); }

DataFrame spans(dstd::Vector<I> lo, dstd::Vector<I> hi, dstd::Vector<S> vals) {
    return frame({"lo", "hi", "val"}, i64s(lo), i64s(hi), strs(vals));
}

DataFrame interval_g(const DataFrame& l, const DataFrame& r, bool outer) {
    return dftu_utils_test::ok(
        dataframe::interval(l, r, "point", "lo", "hi", {}, outer));
}

}  // namespace

TEST_CASE("asof - backward basic (no by keys)") {
    const DataFrame out =
        asof_g(ts_frame({3, 10, 20, 30}), ts_vals({5, 15, 25}, {"a", "b", "c"}),
               AsofDirection::Backward);
    CHECK(dstd::to_strings(out.names) ==
          dstd::Vector<dstd::String>{"ts", "val"});
    CHECK(i64_col_checked(out, "ts") == dstd::Vector<I>{3, 10, 20, 30});
    CHECK(str_col(out, "val") == dstd::Vector<S>{NS, "a", "b", "c"});
}

TEST_CASE("asof - forward") {
    const DataFrame out =
        asof_g(ts_frame({3, 10, 20, 30}), ts_vals({5, 15, 25}, {"a", "b", "c"}),
               AsofDirection::Forward);
    CHECK(str_col(out, "val") == dstd::Vector<S>{"a", "b", "c", NS});
}

TEST_CASE("asof - nearest with backward tie-break") {
    SUBCASE("closest wins") {
        const DataFrame out =
            asof_g(ts_frame({10, 20}), ts_vals({8, 14, 25}, {"a", "b", "c"}),
                   AsofDirection::Nearest);
        CHECK(str_col(out, "val") == dstd::Vector<S>{"a", "c"});
    }
    SUBCASE("tie prefers backward") {
        const DataFrame out =
            asof_g(ts_frame({11}), ts_vals({6, 16}, {"a", "b"}),
                   AsofDirection::Nearest);
        CHECK(str_col(out, "val") == dstd::Vector<S>{"a"});
    }
}

TEST_CASE("asof - equal right times follow merge_asof") {
    const DataFrame r = ts_vals({8, 8, 14, 14}, {"a", "b", "c", "d"});
    auto pick = [&](AsofDirection dir, std::int64_t t) {
        const DataFrame out = asof_g(ts_frame({t}), r, dir);
        REQUIRE(out.num_rows() == 1);
        return str_col(out, "val").front();
    };
    CHECK(pick(AsofDirection::Backward, 8) == S("b"));
    CHECK(pick(AsofDirection::Forward, 8) == S("a"));
    CHECK(pick(AsofDirection::Nearest, 8) == S("b"));
    CHECK(pick(AsofDirection::Nearest, 14) == S("d"));
    CHECK(pick(AsofDirection::Nearest, 10) == S("b"));
    CHECK(pick(AsofDirection::Nearest, 11) == S("b"));
    CHECK(pick(AsofDirection::Nearest, 12) == S("c"));
}

TEST_CASE("asof - nearest takes the last equal time at or before the left") {
    const DataFrame r = ts_vals({16, 6, 6, 16, 6}, {"c", "a", "b", "d", "e"});
    auto pick = [&](AsofDirection dir, std::int64_t t) {
        const DataFrame out = asof_g(ts_frame({t}), r, dir);
        REQUIRE(out.num_rows() == 1);
        return str_col(out, "val").front();
    };
    CHECK(pick(AsofDirection::Nearest, 6) == S("e"));
    CHECK(pick(AsofDirection::Nearest, 16) == S("d"));
    CHECK(pick(AsofDirection::Nearest, 11) == S("e"));
    CHECK(pick(AsofDirection::Nearest, 10) == S("e"));
    CHECK(pick(AsofDirection::Nearest, 12) == S("c"));
    CHECK(pick(AsofDirection::Backward, 16) == S("d"));
    CHECK(pick(AsofDirection::Forward, 16) == S("c"));
    CHECK(pick(AsofDirection::Forward, 6) == S("a"));
}

TEST_CASE("asof - by-key partitioning") {
    const DataFrame l = frame({"pid", "ts"}, i64s({1, 2}), i64s({10, 10}));
    const DataFrame r = frame({"pid", "ts", "val"}, i64s({1, 1, 2}),
                              i64s({5, 8, 3}), strs({"a1", "a2", "b1"}));
    const DataFrame out = dftu_utils_test::ok(dataframe::asof(
        l, r, "ts", dftu_utils_test::span_of<dstd::String>({"pid"}),
        AsofDirection::Backward, dstd::nullopt));
    CHECK(dstd::to_strings(out.names) ==
          dstd::Vector<dstd::String>{"pid", "ts", "val"});
    CHECK(i64_col_checked(out, "pid") == dstd::Vector<I>{1, 2});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"a2", "b1"});
}

TEST_CASE("asof - a null by key matches nothing") {
    const DataFrame l = frame({"k", "ts"}, i64s({NI, 1}), i64s({10, 10}));
    const DataFrame r = frame({"k", "ts", "val"}, i64s({1, NI}), i64s({5, 7}),
                              strs({"a", "b"}));
    const DataFrame out = dftu_utils_test::ok(dataframe::asof(
        l, r, "ts", dftu_utils_test::span_of<dstd::String>({"k"}),
        AsofDirection::Backward, dstd::nullopt));
    CHECK(i64_col_checked(out, "k") == dstd::Vector<I>{1, NI});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"a", NS});
}

TEST_CASE("asof - tolerance") {
    const DataFrame l = ts_frame({10});
    const DataFrame r = ts_vals({4}, {"a"});
    SUBCASE("just outside tol -> null") {
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 5), "val") ==
              dstd::Vector<S>{NS});
    }
    SUBCASE("just inside tol -> match") {
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 6), "val") ==
              dstd::Vector<S>{"a"});
    }
}

TEST_CASE("asof - far-apart ts near int64 extremes (no signed overflow)") {
    const std::int64_t hi = std::numeric_limits<std::int64_t>::max();
    const std::int64_t lo = std::numeric_limits<std::int64_t>::min();
    SUBCASE("backward across the full int64 span, out of tol -> null") {
        const DataFrame out = asof_g(ts_frame({hi}), ts_vals({lo}, {"a"}),
                                     AsofDirection::Backward, 1000);
        CHECK(str_col(out, "val") == dstd::Vector<S>{NS});
    }
    SUBCASE("nearest picks the closer extreme without overflow") {
        const DataFrame out =
            asof_g(ts_frame({0}), ts_vals({lo, hi}, {"neg", "pos"}),
                   AsofDirection::Nearest);
        CHECK(str_col(out, "val") == dstd::Vector<S>{"pos"});
    }
    SUBCASE("match near the top of the range") {
        const DataFrame out = asof_g(ts_frame({hi}), ts_vals({hi - 5}, {"a"}),
                                     AsofDirection::Backward, 5);
        CHECK(str_col(out, "val") == dstd::Vector<S>{"a"});
    }
}

TEST_CASE("asof - uint64 times near the top of the range") {
    const std::uint64_t top = std::numeric_limits<std::uint64_t>::max();
    const DataFrame l = frame({"ts"}, u64s({top}));
    const DataFrame r =
        frame({"ts", "val"}, u64s({0, top - 3}), strs({"zero", "near"}));
    CHECK(str_col(asof_g(l, r, AsofDirection::Nearest), "val") ==
          dstd::Vector<S>{"near"});
    CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 3), "val") ==
          dstd::Vector<S>{"near"});
    CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 2), "val") ==
          dstd::Vector<S>{NS});
}

TEST_CASE("asof - a fractional tolerance") {
    SUBCASE("integer times take its floor") {
        const DataFrame l = ts_frame({10});
        const DataFrame r = ts_vals({4}, {"a"});
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 5.99), "val") ==
              dstd::Vector<S>{NS});
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 6.5), "val") ==
              dstd::Vector<S>{"a"});
    }
    SUBCASE("float times compare it exactly") {
        const DataFrame l = frame({"ts"}, f64s({1.0}));
        const DataFrame r = frame({"ts", "val"}, f64s({0.995}), strs({"a"}));
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 0.004), "val") ==
              dstd::Vector<S>{NS});
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 0.006), "val") ==
              dstd::Vector<S>{"a"});
    }
    SUBCASE("uint64 distances past 2^53 stay exact") {
        const std::uint64_t top = std::numeric_limits<std::uint64_t>::max();
        const DataFrame l = frame({"ts"}, u64s({top}));
        const DataFrame r = frame({"ts", "val"}, u64s({top - 3}), strs({"a"}));
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 2.9), "val") ==
              dstd::Vector<S>{NS});
        CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 1e30), "val") ==
              dstd::Vector<S>{"a"});
    }
}

TEST_CASE("asof - float ts rejects a negative tolerance") {
    const DataFrame l = frame({"ts"}, f64s({10.0}));
    const DataFrame r = frame({"ts", "val"}, f64s({10.0}), strs({"a"}));
    CHECK(str_col(asof_g(l, r, AsofDirection::Backward, -1), "val") ==
          dstd::Vector<S>{NS});
    CHECK(str_col(asof_g(l, r, AsofDirection::Backward, 0), "val") ==
          dstd::Vector<S>{"a"});
}

TEST_CASE("asof - null ts semantics") {
    SUBCASE("left null ts -> null right") {
        const DataFrame out =
            asof_g(ts_vals({NI, 20}, {"L0", "L1"}),
                   ts_vals({5, 15}, {"a", "b"}), AsofDirection::Backward);
        CHECK(dstd::to_strings(out.names) ==
              dstd::Vector<dstd::String>{"ts", "val", "val_right"});
        CHECK(i64_col_checked(out, "ts") == dstd::Vector<I>{20, NI});
        CHECK(str_col(out, "val") == dstd::Vector<S>{"L1", "L0"});
        CHECK(str_col(out, "val_right") == dstd::Vector<S>{"b", NS});
    }
    SUBCASE("right null ts is not a candidate") {
        const DataFrame out =
            asof_g(ts_frame({10}), ts_vals({NI, 5}, {"skip", "a"}),
                   AsofDirection::Backward);
        CHECK(str_col(out, "val") == dstd::Vector<S>{"a"});
    }
}

TEST_CASE("asof - determinism across input order") {
    const DataFrame o1 =
        asof_g(ts_frame({10, 20, 30}), ts_vals({5, 15, 25}, {"a", "b", "c"}),
               AsofDirection::Backward);
    const DataFrame o2 =
        asof_g(ts_frame({30, 10, 20}), ts_vals({25, 5, 15}, {"c", "a", "b"}),
               AsofDirection::Backward);
    CHECK(i64_col_checked(o1, "ts") == dstd::Vector<I>{10, 20, 30});
    CHECK(i64_col_checked(o1, "ts") == i64_col_checked(o2, "ts"));
    CHECK(str_col(o1, "val") == str_col(o2, "val"));
}

TEST_CASE("asof - list<utf8> value passthrough") {
    const DataFrame r =
        frame({"ts", "tags"}, i64s({5, 15}),
              Series::list(dftu_utils_test::span_of<std::int32_t>({0, 2, 3}),
                           strs({"p", "q", "r"})));
    const DataFrame out =
        asof_g(ts_frame({10, 20}), r, AsofDirection::Backward);
    CHECK(dstd::to_strings(out.names) ==
          dstd::Vector<dstd::String>{"ts", "tags"});
    REQUIRE(out.num_rows() == 2);
    CHECK(str_list(out, "tags", 0) == dstd::Vector<dstd::String>{"p", "q"});
    CHECK(str_list(out, "tags", 1) == dstd::Vector<dstd::String>{"r"});
}

TEST_CASE("asof - an exact ts match is taken") {
    const DataFrame out =
        asof_g(ts_frame({10}), ts_vals({5, 10}, {"older", "exact"}),
               AsofDirection::Backward);
    CHECK(str_col(out, "val") == dstd::Vector<S>{"exact"});
}

TEST_CASE("asof - an integer time beside a double time") {
    const DataFrame ints = frame({"ts"}, i64s({3, 1, 12}));
    const DataFrame floats =
        frame({"ts", "val"}, f64s({10.0, 2.5, 3.0}), strs({"a", "b", "c"}));
    const auto check = [](const DataFrame& l, const DataFrame& r,
                          AsofDirection dir, dstd::Vector<S> want) {
        CHECK(str_col(asof_g(l, r, dir), "val") == want);
        // The C function gives the same rows.
        dftu_dataframe* left = dataframe_handle_wrap(l.share());
        dftu_dataframe* right = dataframe_handle_wrap(r.share());
        dftu_dataframe* out =
            dftu_dataframe_asof(left, right, "ts", nullptr, 0,
                                static_cast<dftu_asof_direction>(dir), -1);
        REQUIRE(out);
        CHECK(str_col(dataframe_handle_view(out), "val") == want);
        for (dftu_dataframe* h : {left, right, out}) dftu_dataframe_free(h);
    };
    check(ints, floats, AsofDirection::Backward, {{}, "c", "a"});
    check(ints, floats, AsofDirection::Forward, {"b", "c", {}});
    check(ints, floats, AsofDirection::Nearest, {"b", "c", "a"});
    check(frame({"ts"}, f64s({9.5, 2.0})),
          frame({"ts", "val"}, i64s({10, 2}), strs({"a", "b"})),
          AsofDirection::Backward, {"b", "b"});
    constexpr std::int64_t PAST = std::int64_t{1} << 53;
    check(frame({"ts"}, i64s({PAST})),
          frame({"ts", "val"}, i64s({PAST + 1}), strs({"a"})),
          AsofDirection::Backward, {{}});
    check(frame({"ts"}, i64s({PAST + 1})),
          frame({"ts", "val"}, f64s({9007199254740992.0}), strs({"a"})),
          AsofDirection::Forward, {"a"});
}

TEST_CASE("asof - errors") {
    const DataFrame l = ts_frame({1});
    const DataFrame r = ts_vals({1}, {"a"});
    dftu_utils_test::expect_error(
        dataframe::asof(l, r, "nope", {}, AsofDirection::Backward,
                        dstd::nullopt),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        dataframe::asof(l, r, "ts",
                        dftu_utils_test::span_of<dstd::String>({"nope"}),
                        AsofDirection::Backward, dstd::nullopt),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        dataframe::asof(frame({"ts"}, strs({"1"})), r, "ts", {},
                        AsofDirection::Backward, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        dataframe::asof(frame({"ts"}, strs({"x"})),
                        frame({"ts", "val"}, strs({"x"}), strs({"a"})), "ts",
                        {}, AsofDirection::Backward, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        dataframe::asof(
            frame({"k", "ts"}, i64s({1}), i64s({1})),
            frame({"k", "ts", "val"}, strs({"1"}), i64s({1}), strs({"a"})),
            "ts", dftu_utils_test::span_of<dstd::String>({"k"}),
            AsofDirection::Backward, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("interval - point in a single interval") {
    const DataFrame l = points({5, 15, 25});
    const DataFrame r = spans({0, 20}, {10, 30}, {"i0", "i1"});
    SUBCASE("schema: left cols then right non-lo/hi value cols") {
        CHECK(dstd::to_strings(interval_g(l, r, false).names) ==
              dstd::Vector<dstd::String>{"point", "val"});
    }
    SUBCASE("inner drops the uncovered point") {
        const DataFrame out = interval_g(l, r, false);
        CHECK(i64_col_checked(out, "point") == dstd::Vector<I>{5, 25});
        CHECK(str_col(out, "val") == dstd::Vector<S>{"i0", "i1"});
    }
    SUBCASE("outer emits the uncovered point with null right") {
        const DataFrame out = interval_g(l, r, true);
        CHECK(i64_col_checked(out, "point") == dstd::Vector<I>{5, 15, 25});
        CHECK(str_col(out, "val") == dstd::Vector<S>{"i0", NS, "i1"});
    }
}

TEST_CASE("interval - nested/overlapping emit one row per interval") {
    const DataFrame out = interval_g(
        points({5}), spans({0, 2}, {10, 8}, {"outer", "inner"}), false);
    CHECK(i64_col_checked(out, "point") == dstd::Vector<I>{5, 5});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"outer", "inner"});
}

TEST_CASE("interval - closed boundaries match at lo and hi") {
    const DataFrame out =
        interval_g(points({0, 10}), spans({0}, {10}, {"span"}), false);
    CHECK(i64_col_checked(out, "point") == dstd::Vector<I>{0, 10});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"span", "span"});
}

TEST_CASE("interval - by-key partitioning") {
    const DataFrame l = frame({"pid", "point"}, i64s({1, 2}), i64s({5, 5}));
    const DataFrame r = frame({"pid", "lo", "hi", "val"}, i64s({1, 2}),
                              i64s({0, 0}), i64s({10, 10}), strs({"p1", "p2"}));
    const DataFrame out = dftu_utils_test::ok(dataframe::interval(
        l, r, "point", "lo", "hi",
        dftu_utils_test::span_of<dstd::String>({"pid"}), false));
    CHECK(dstd::to_strings(out.names) ==
          dstd::Vector<dstd::String>{"pid", "point", "val"});
    CHECK(i64_col_checked(out, "pid") == dstd::Vector<I>{1, 2});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"p1", "p2"});
}

TEST_CASE("interval - a null by key matches nothing") {
    const DataFrame l = frame({"k", "point"}, i64s({NI, 1}), i64s({5, 5}));
    const DataFrame r = frame({"k", "lo", "hi", "val"}, i64s({NI}), i64s({0}),
                              i64s({10}), strs({"n"}));
    const DataFrame out = dftu_utils_test::ok(dataframe::interval(
        l, r, "point", "lo", "hi",
        dftu_utils_test::span_of<dstd::String>({"k"}), true));
    CHECK(i64_col_checked(out, "k") == dstd::Vector<I>{1, NI});
    CHECK(str_col(out, "val") == dstd::Vector<S>{NS, NS});
}

TEST_CASE("interval - determinism across input order") {
    const DataFrame o1 = interval_g(
        points({5, 25}), spans({0, 20}, {10, 30}, {"i0", "i1"}), true);
    const DataFrame o2 = interval_g(
        points({25, 5}), spans({20, 0}, {30, 10}, {"i1", "i0"}), true);
    CHECK(i64_col_checked(o1, "point") == dstd::Vector<I>{5, 25});
    CHECK(i64_col_checked(o1, "point") == i64_col_checked(o2, "point"));
    CHECK(str_col(o1, "val") == str_col(o2, "val"));
}

TEST_CASE("interval - list<utf8> value passthrough") {
    const DataFrame r =
        frame({"lo", "hi", "tags"}, i64s({0}), i64s({10}),
              Series::list(dftu_utils_test::span_of<std::int32_t>({0, 2}),
                           strs({"p", "q"})));
    const DataFrame out = interval_g(points({5}), r, false);
    REQUIRE(out.num_rows() == 1);
    CHECK(str_list(out, "tags", 0) == dstd::Vector<dstd::String>{"p", "q"});
}

TEST_CASE("interval - an interval covering no point is dropped") {
    const DataFrame out = interval_g(
        points({5}), spans({0, 20}, {10, 30}, {"hit", "miss"}), false);
    CHECK(i64_col_checked(out, "point") == dstd::Vector<I>{5});
    CHECK(str_col(out, "val") == dstd::Vector<S>{"hit"});
}

TEST_CASE("interval - null semantics") {
    SUBCASE("null point matches nothing") {
        const DataFrame l =
            frame({"ts", "val"}, i64s({NI, 5}), strs({"L0", "L1"}));
        const DataFrame out = dftu_utils_test::ok(dataframe::interval(
            l, spans({0}, {10}, {"span"}), "ts", "lo", "hi", {}, true));
        CHECK(dstd::to_strings(out.names) ==
              dstd::Vector<dstd::String>{"ts", "val", "val_right"});
        CHECK(i64_col_checked(out, "ts") == dstd::Vector<I>{5, NI});
        CHECK(str_col(out, "val_right") == dstd::Vector<S>{"span", NS});
    }
    SUBCASE("null lo interval is never active") {
        const DataFrame out =
            interval_g(points({5}), spans({NI}, {10}, {"skip"}), false);
        CHECK(out.num_rows() == 0);
    }
    SUBCASE("null hi interval is never active") {
        const DataFrame out =
            interval_g(points({5}), spans({0}, {NI}, {"skip"}), false);
        CHECK(out.num_rows() == 0);
    }
}

TEST_CASE("interval - errors") {
    const DataFrame l = points({5});
    const DataFrame r = spans({0}, {10}, {"a"});
    dftu_utils_test::expect_error(
        dataframe::interval(l, r, "nope", "lo", "hi", {}, false),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        dataframe::interval(l, r, "point", "lo", "nope", {}, false),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        dataframe::interval(frame({"point"}, f64s({5.0})), r, "point", "lo",
                            "hi", {}, false),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        dataframe::interval(frame({"point"}, strs({"5"})),
                            frame({"lo", "hi"}, strs({"0"}), strs({"9"})),
                            "point", "lo", "hi", {}, false),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        dataframe::interval(
            frame({"k", "point"}, i64s({1}), i64s({5})),
            frame({"k", "lo", "hi"}, strs({"1"}), i64s({0}), i64s({10})),
            "point", "lo", "hi", dftu_utils_test::span_of<dstd::String>({"k"}),
            false),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

namespace {

struct Rows {
    dstd::Vector<I> ki;
    dstd::Vector<I> ks;
    dstd::Vector<I> t;
    dstd::Vector<I> hi;
    std::size_t size() const { return t.size(); }
};

const dstd::Vector<TypeId> TIME_TYPES{TypeId::Int64, TypeId::Int32,
                                      TypeId::Uint64, TypeId::Float64};

int cmp_null_last(const I& a, const I& b) {
    if (!a || !b) return a ? -1 : (b ? 1 : 0);
    return *a < *b ? -1 : (*a > *b ? 1 : 0);
}

Rows random_rows(std::mt19937& rng, std::int64_t base) {
    std::uniform_int_distribution<int> percent(0, 99);
    auto pick = [&](std::int64_t lo, std::int64_t hi) -> I {
        if (percent(rng) < 15) return dstd::nullopt;
        return std::uniform_int_distribution<std::int64_t>(lo, hi)(rng);
    };
    const int n = std::uniform_int_distribution<int>(1, 10)(rng);
    Rows r;
    for (int i = 0; i < n; ++i) {
        r.ki.push_back(pick(0, 2));
        r.ks.push_back(pick(0, 2));
        r.t.push_back(pick(base, base + 12));
        I h = pick(base, base + 12);
        if (h && r.t.back())
            h = std::max(
                base, *r.t.back() + std::uniform_int_distribution<std::int64_t>(
                                        -1, 4)(rng));
        r.hi.push_back(h);
    }
    return r;
}

dstd::Vector<dstd::String> by_names(int by_mode) {
    dstd::Vector<dstd::String> out;
    if (by_mode & 1) out.emplace_back("ki");
    if (by_mode & 2) out.emplace_back("ks");
    return out;
}

DataFrame keyed(const Rows& rows, dstd::StringView id, int by_mode) {
    dstd::Vector<I> ids;
    for (std::size_t i = 0; i < rows.size(); ++i)
        ids.emplace_back(static_cast<std::int64_t>(i));
    DataFrame out;
    out.names.push_back(dstd::SharedString{id});
    out.columns.push_back(i64s(ids));
    if (by_mode & 1) {
        out.names.emplace_back("ki");
        out.columns.push_back(i64s(rows.ki));
    }
    if (by_mode & 2) {
        dstd::Vector<S> ks;
        for (const I& k : rows.ks)
            ks.push_back(k ? S(dstd::fmt<"k{}">(*k)) : NS);
        out.names.emplace_back("ks");
        out.columns.push_back(strs(ks));
    }
    return out;
}

bool same_keys(const Rows& l, std::size_t i, const Rows& r, std::size_t j,
               int by_mode) {
    return ((by_mode & 1) == 0 || (l.ki[i] && l.ki[i] == r.ki[j])) &&
           ((by_mode & 2) == 0 || (l.ks[i] && l.ks[i] == r.ks[j]));
}

dstd::Vector<std::size_t> left_order(const Rows& l, int by_mode) {
    dstd::Vector<std::size_t> order(l.size());
    std::iota(order.begin(), order.end(), std::size_t{0});
    dstd::stable_sort(order.begin(), order.end(),
                      [&](std::size_t a, std::size_t b) {
                          int c = 0;
                          if (by_mode & 1) c = cmp_null_last(l.ki[a], l.ki[b]);
                          if (c == 0 && (by_mode & 2))
                              c = cmp_null_last(l.ks[a], l.ks[b]);
                          if (c == 0) c = cmp_null_last(l.t[a], l.t[b]);
                          return c < 0;
                      });
    return order;
}

// Backward: the largest time <= x, the last row among equals. Forward: the
// smallest time >= x, the first row among equals. Nearest: the closer of the
// two, Backward on an equal distance. Tolerance applies to the pick.
I asof_ref(const Rows& l, std::size_t i, const Rows& r, TypeId type,
           int by_mode, AsofDirection dir, dstd::Optional<std::int64_t> tol) {
    if (!l.t[i]) return NI;
    const double x = tval(type, *l.t[i]);
    dstd::Optional<std::size_t> back;
    dstd::Optional<std::size_t> fwd;
    for (std::size_t j = 0; j < r.size(); ++j) {
        if (!r.t[j] || !same_keys(l, i, r, j, by_mode)) continue;
        const double y = tval(type, *r.t[j]);
        if (y <= x && (!back || y >= tval(type, *r.t[*back]))) back = j;
        if (y >= x && (!fwd || y < tval(type, *r.t[*fwd]))) fwd = j;
    }
    const auto dist = [&](std::size_t j) {
        return std::fabs(x - tval(type, *r.t[j]));
    };
    dstd::Optional<std::size_t> pick;
    if (dir == AsofDirection::Backward)
        pick = back;
    else if (dir == AsofDirection::Forward)
        pick = fwd;
    else if (!back)
        pick = fwd;
    else if (!fwd)
        pick = back;
    else
        pick = dist(*back) <= dist(*fwd) ? back : fwd;
    if (!pick) return NI;
    if (tol && (*tol < 0 || dist(*pick) > static_cast<double>(*tol))) return NI;
    return static_cast<std::int64_t>(*pick);
}

}  // namespace

TEST_CASE("asof matches a nested-loop reference") {
    std::mt19937 rng(20260929);
    const AsofDirection DIRS[] = {AsofDirection::Backward,
                                  AsofDirection::Forward,
                                  AsofDirection::Nearest};
    const dstd::Optional<std::int64_t> TOLS[] = {dstd::nullopt, 0, 2};
    for (TypeId type : TIME_TYPES)
        for (int by_mode = 0; by_mode < 4; ++by_mode)
            for (AsofDirection dir : DIRS)
                for (const auto& tol : TOLS)
                    for (int trial = 0; trial < 25; ++trial) {
                        const std::int64_t base =
                            type == TypeId::Uint64 ? 0 : -6;
                        const Rows l = random_rows(rng, base);
                        const Rows r = random_rows(rng, base);
                        DataFrame left = keyed(l, "lid", by_mode);
                        left.names.emplace_back("t");
                        left.columns.push_back(typed(type, l.t));
                        DataFrame right = keyed(r, "rid", by_mode);
                        right.names.emplace_back("t");
                        right.columns.push_back(typed(type, r.t));
                        INFO("type=" << static_cast<int>(type)
                                     << " by_mode=" << by_mode
                                     << " dir=" << static_cast<int>(dir)
                                     << " tol=" << (tol ? *tol : -99)
                                     << " trial=" << trial);

                        dstd::Vector<I> lids;
                        dstd::Vector<I> rids;
                        for (std::size_t i : left_order(l, by_mode)) {
                            lids.emplace_back(static_cast<std::int64_t>(i));
                            rids.push_back(
                                asof_ref(l, i, r, type, by_mode, dir, tol));
                        }
                        dstd::Vector<dstd::String> names =
                            dstd::to_strings(left.names);
                        names.emplace_back("rid");

                        dstd::Optional<double> tolerance;
                        if (tol) tolerance = static_cast<double>(*tol);
                        const DataFrame out = dftu_utils_test::ok(
                            dataframe::asof(left, right, "t", by_names(by_mode),
                                            dir, tolerance));
                        CHECK(dstd::to_strings(out.names) == names);
                        CHECK(i64_col_checked(out, "lid") == lids);
                        CHECK(i64_col_checked(out, "rid") == rids);
                    }
}

TEST_CASE("interval matches a nested-loop reference") {
    std::mt19937 rng(9292026);
    for (TypeId type : TIME_TYPES)
        for (int by_mode = 0; by_mode < 4; ++by_mode)
            for (bool outer : {false, true})
                for (int trial = 0; trial < 40; ++trial) {
                    const std::int64_t base = type == TypeId::Uint64 ? 0 : -6;
                    const Rows l = random_rows(rng, base);
                    const Rows r = random_rows(rng, base);
                    DataFrame left = keyed(l, "lid", by_mode);
                    left.names.emplace_back("p");
                    left.columns.push_back(typed(type, l.t));
                    DataFrame right = keyed(r, "rid", by_mode);
                    right.names.emplace_back("lo");
                    right.columns.push_back(typed(type, r.t));
                    right.names.emplace_back("hi");
                    right.columns.push_back(typed(type, r.hi));
                    INFO("type=" << static_cast<int>(type)
                                 << " by_mode=" << by_mode << " outer=" << outer
                                 << " trial=" << trial);

                    dstd::Vector<I> lids;
                    dstd::Vector<I> rids;
                    for (std::size_t i : left_order(l, by_mode)) {
                        dstd::Vector<std::size_t> hits;
                        for (std::size_t j = 0; l.t[i] && j < r.size(); ++j) {
                            if (!r.t[j] || !r.hi[j] ||
                                !same_keys(l, i, r, j, by_mode))
                                continue;
                            const double x = tval(type, *l.t[i]);
                            if (tval(type, *r.t[j]) <= x &&
                                x <= tval(type, *r.hi[j]))
                                hits.push_back(j);
                        }
                        dstd::stable_sort(hits.begin(), hits.end(),
                                          [&](std::size_t a, std::size_t b) {
                                              if (*r.t[a] != *r.t[b])
                                                  return *r.t[a] < *r.t[b];
                                              return *r.hi[a] < *r.hi[b];
                                          });
                        if (hits.empty() && outer) {
                            lids.emplace_back(static_cast<std::int64_t>(i));
                            rids.push_back(NI);
                        }
                        for (std::size_t j : hits) {
                            lids.emplace_back(static_cast<std::int64_t>(i));
                            rids.emplace_back(static_cast<std::int64_t>(j));
                        }
                    }
                    dstd::Vector<dstd::String> names =
                        dstd::to_strings(left.names);
                    names.emplace_back("rid");

                    const DataFrame out = dftu_utils_test::ok(
                        dataframe::interval(left, right, "p", "lo", "hi",
                                            by_names(by_mode), outer));
                    CHECK(dstd::to_strings(out.names) == names);
                    CHECK(i64_col_checked(out, "lid") == lids);
                    CHECK(i64_col_checked(out, "rid") == rids);
                }
}

TEST_CASE("asof - times and keys of two number types compare by value") {
    constexpr std::uint64_t TOP = std::numeric_limits<std::uint64_t>::max();
    const DataFrame l = frame({"ts", "k"}, i64s({-3, 7, NI}), i64s({-3, 7, 7}));
    const DataFrame r = frame({"ts", "k", "val"}, u64s({5, 9, TOP - 2}),
                              u64s({TOP - 2, 7, 7}), strs({"a", "b", "c"}));
    const DataFrame times =
        frame({"ts", "val"}, r.columns[0].share(), r.columns[2].share());
    const auto pick = [&](AsofDirection dir) {
        return str_col(asof_g(l, times, dir), "val");
    };
    CHECK(pick(AsofDirection::Forward) == dstd::Vector<S>{"a", "b", NS});
    CHECK(pick(AsofDirection::Backward) == dstd::Vector<S>{NS, "a", NS});
    CHECK(pick(AsofDirection::Nearest) == dstd::Vector<S>{"a", "a", NS});
    const auto by = [&](const DataFrame& left, const DataFrame& right,
                        AsofDirection dir) {
        return dftu_utils_test::ok(dataframe::asof(
            left, right, "ts", dftu_utils_test::span_of<dstd::String>({"k"}),
            dir, dstd::nullopt));
    };
    const DataFrame keyed = by(l, r, AsofDirection::Forward);
    CHECK(str_col(keyed, "val") == dstd::Vector<S>{NS, "b", NS});
    CHECK(i64_col_checked(keyed, "k") == dstd::Vector<I>{-3, 7, 7});
    const DataFrame turned =
        by(frame({"ts", "k"}, r.columns[0].share(), r.columns[1].share()),
           frame({"ts", "k", "val"}, i64s({-3, 7}), i64s({-3, 7}),
                 strs({"x", "y"})),
           AsofDirection::Backward);
    CHECK(str_col(turned, "val") == dstd::Vector<S>{"y", "y", NS});
    CHECK(turned.column("k").type() == TypeId::Uint64);
    // A time past int64 keeps its own place and distance.
    constexpr std::int64_t MOST = std::numeric_limits<std::int64_t>::max();
    const DataFrame at_top = frame({"ts"}, i64s({MOST}));
    const DataFrame past = frame(
        {"ts", "val"}, u64s({std::uint64_t{1} << 63, TOP}), strs({"p", "q"}));
    CHECK(str_col(asof_g(at_top, past, AsofDirection::Backward), "val") ==
          dstd::Vector<S>{NS});
    CHECK(str_col(asof_g(at_top, past, AsofDirection::Forward, 1.0), "val") ==
          dstd::Vector<S>{"p"});
    CHECK(str_col(asof_g(at_top, past, AsofDirection::Forward, 0.5), "val") ==
          dstd::Vector<S>{NS});
    const DataFrame least = frame(
        {"ts", "val"}, i64s({std::numeric_limits<std::int64_t>::min(), MOST}),
        strs({"l", "m"}));
    CHECK(str_col(
              asof_g(frame({"ts"}, u64s({TOP})), least, AsofDirection::Nearest),
              "val") == dstd::Vector<S>{"m"});
    // Tolerances past 2^64 keep the last unit of a distance.
    const DataFrame low =
        frame({"ts"}, i64s({std::numeric_limits<std::int64_t>::min()}));
    const double under = std::nextafter(0x1.8p64, 0.0);
    const auto reaches = [&](std::uint64_t to, double tol) {
        const DataFrame right = frame({"ts", "val"}, u64s({to}), strs({"q"}));
        return str_col(asof_g(low, right, AsofDirection::Forward, tol),
                       "val") == dstd::Vector<S>{"q"};
    };
    CHECK(reaches(TOP, 0x1.8p64));
    CHECK(reaches(TOP - 4095, under));
    CHECK_FALSE(reaches(TOP - 4094, under));
    CHECK(reaches(TOP, 0x1p66));
}
