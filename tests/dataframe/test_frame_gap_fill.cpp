// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dstd/algorithm.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <random>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using test_types::f64_col;
using test_types::I;
using test_types::NI;
using test_types::S;
using test_types::str_col;
using test_types::validity_of;

namespace {

using D = dstd::Optional<double>;
using Range = dstd::Optional<dstd::Pair<std::int64_t, std::int64_t>>;
const D ND = dstd::nullopt;

template <class T, class U>
Series flat_of(TypeId type, dstd::Vector<dstd::Optional<U>> v) {
    dstd::Vector<T> data(v.size(), T{});
    for (std::size_t i = 0; i < v.size(); ++i)
        if (v[i]) data[i] = static_cast<T>(*v[i]);
    const dstd::Vector<std::uint8_t> bits = validity_of(v);
    return Series::flat(type, data.data(), static_cast<std::int64_t>(v.size()),
                        bits.data());
}

Series i64s(dstd::Vector<I> v) {
    return flat_of<std::int64_t>(TypeId::Int64, v);
}

Series f64s(dstd::Vector<D> v) { return flat_of<double>(TypeId::Float64, v); }

dstd::Vector<I> int_col(const DataFrame& df, dstd::StringView name) {
    Series c = df.column(name);
    REQUIRE(c.valid());
    c = c.materialize();
    dstd::Vector<I> out;
    for (std::int64_t i = 0; i < c.length(); ++i) {
        if (c.is_null(i)) {
            out.emplace_back(dstd::nullopt);
            continue;
        }
        switch (c.type()) {
            case TypeId::Int32:
                out.emplace_back(c.data<std::int32_t>()[i]);
                break;
            case TypeId::Int64:
                out.emplace_back(c.data<std::int64_t>()[i]);
                break;
            case TypeId::Uint32:
                out.emplace_back(c.data<std::uint32_t>()[i]);
                break;
            default:
                FAIL("unexpected integer column type");
        }
    }
    return out;
}

void check_doubles(dstd::Vector<D> got, dstd::Vector<D> want) {
    REQUIRE(got.size() == want.size());
    for (std::size_t i = 0; i < got.size(); ++i) {
        CAPTURE(i);
        REQUIRE(got[i].has_value() == want[i].has_value());
        if (want[i]) CHECK(*got[i] == doctest::Approx(*want[i]));
    }
}

// {t:Int64, v:Int64, x:Int64}; a nullopt v is a null cell, x = 900 + i.
DataFrame make_tvx(dstd::Vector<std::int64_t> t, dstd::Vector<I> v) {
    dstd::Vector<I> tt(t.begin(), t.end());
    dstd::Vector<I> x;
    for (std::size_t i = 0; i < t.size(); ++i)
        x.emplace_back(900 + static_cast<std::int64_t>(i));
    DataFrame df =
        test_types::frame({"t", "v", "x"}, i64s(tt), i64s(v), i64s(x));
    return df;
}

// {t:Int64, v:Float64}.
DataFrame make_tvd(dstd::Vector<std::int64_t> t, dstd::Vector<double> v) {
    DataFrame df = test_types::frame(
        {"t", "v"},
        Series::flat_i64(t.data(), static_cast<std::int64_t>(t.size())),
        Series::flat_f64(v.data(), static_cast<std::int64_t>(v.size())));
    return df;
}

// {p:Int64, t:Int64, v:Int64}.
DataFrame make_ptv(dstd::Vector<std::int64_t> p, dstd::Vector<std::int64_t> t,
                   dstd::Vector<std::int64_t> v) {
    DataFrame df = test_types::frame(
        {"p", "t", "v"},
        Series::flat_i64(p.data(), static_cast<std::int64_t>(p.size())),
        Series::flat_i64(t.data(), static_cast<std::int64_t>(t.size())),
        Series::flat_i64(v.data(), static_cast<std::int64_t>(v.size())));
    return df;
}

Range range_of(std::int64_t lo, std::int64_t hi) {
    return dstd::Pair<std::int64_t, std::int64_t>{lo, hi};
}

}  // namespace

TEST_CASE("gap_fill - None leaves a missing bucket null, preserves real rows") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvx({0, 10, 30}, {100, 200, 400}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt));
    CHECK(dstd::to_strings(out.names) ==
          dstd::Vector<dstd::String>{"t", "v", "x"});
    CHECK(int_col(out, "t") == dstd::Vector<I>{0, 10, 20, 30});
    CHECK(int_col(out, "v") == dstd::Vector<I>{100, 200, NI, 400});
    CHECK(int_col(out, "x") == dstd::Vector<I>{900, 901, NI, 902});
}

TEST_CASE("gap_fill - Locf carries the last real value forward") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvx({0, 10, 30}, {100, 200, 400}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Locf, dstd::nullopt));
    CHECK(int_col(out, "v") == dstd::Vector<I>{100, 200, 200, 400});
    CHECK(int_col(out, "x") == dstd::Vector<I>{900, 901, NI, 902});
}

TEST_CASE("gap_fill - Locf leading gap before first real is null") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvx({0, 10}, {100, 200}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Locf, range_of(-20, 10)));
    CHECK(int_col(out, "t") == dstd::Vector<I>{-20, -10, 0, 10});
    CHECK(int_col(out, "v") == dstd::Vector<I>{NI, NI, 100, 200});
}

TEST_CASE("gap_fill - Linear interpolates the missing bucket as double") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvd({0, 20}, {100.0, 200.0}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Linear, dstd::nullopt));
    CHECK(int_col(out, "t") == dstd::Vector<I>{0, 10, 20});
    check_doubles(f64_col(out, "v"), {100.0, 150.0, 200.0});
}

TEST_CASE("gap_fill - Linear does not extrapolate past the real endpoints") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvd({0, 20}, {100.0, 200.0}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Linear, range_of(-10, 30)));
    CHECK(int_col(out, "t") == dstd::Vector<I>{-10, 0, 10, 20, 30});
    check_doubles(f64_col(out, "v"), {ND, 100.0, 150.0, 200.0, ND});
}

TEST_CASE("gap_fill - partitions are filled independently") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_ptv({1, 1, 2, 2}, {0, 20, 0, 10}, {1, 3, 5, 7}),
                 dftu_utils_test::span_of<dstd::String>({"p"}), "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt));
    CHECK(int_col(out, "p") == dstd::Vector<I>{1, 1, 1, 2, 2});
    CHECK(int_col(out, "t") == dstd::Vector<I>{0, 10, 20, 0, 10});
    CHECK(int_col(out, "v") == dstd::Vector<I>{1, NI, 3, 5, 7});
}

TEST_CASE("gap_fill - explicit range unifies grids across partitions") {
    DataFrame in = make_ptv({1, 1, 2, 2}, {0, 10, 20, 30}, {1, 2, 3, 4});
    SUBCASE("per-partition min/max keeps each grid tight") {
        DataFrame out = dftu_utils_test::ok(
            gap_fill(in, dftu_utils_test::span_of<dstd::String>({"p"}), "t", 10,
                     dftu_utils_test::span_of<dstd::String>({"v"}),
                     GapFillMode::None, dstd::nullopt));
        CHECK(out.num_rows() == 4);
    }
    SUBCASE("explicit range gives every partition the same span") {
        DataFrame out = dftu_utils_test::ok(
            gap_fill(in, dftu_utils_test::span_of<dstd::String>({"p"}), "t", 10,
                     dftu_utils_test::span_of<dstd::String>({"v"}),
                     GapFillMode::None, range_of(0, 30)));
        CHECK(int_col(out, "p") == dstd::Vector<I>{1, 1, 1, 1, 2, 2, 2, 2});
        CHECK(int_col(out, "t") ==
              dstd::Vector<I>{0, 10, 20, 30, 0, 10, 20, 30});
        CHECK(int_col(out, "v") == dstd::Vector<I>{1, 2, NI, NI, NI, NI, 3, 4});
    }
}

TEST_CASE("gap_fill - deterministic regardless of input row order") {
    DataFrame oa = dftu_utils_test::ok(
        gap_fill(make_ptv({1, 1, 2}, {0, 20, 10}, {1, 3, 5}),
                 dftu_utils_test::span_of<dstd::String>({"p"}), "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Locf, dstd::nullopt));
    DataFrame ob = dftu_utils_test::ok(
        gap_fill(make_ptv({2, 1, 1}, {10, 20, 0}, {5, 3, 1}),
                 dftu_utils_test::span_of<dstd::String>({"p"}), "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::Locf, dstd::nullopt));
    CHECK(int_col(oa, "p") == int_col(ob, "p"));
    CHECK(int_col(oa, "t") == int_col(ob, "t"));
    CHECK(int_col(oa, "v") == int_col(ob, "v"));
    CHECK(int_col(oa, "v") == dstd::Vector<I>{1, 1, 3, 5});
}

TEST_CASE("gap_fill - duplicate real times in one bucket keep the first") {
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvx({0, 0, 20}, {100, 111, 200}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt));
    CHECK(int_col(out, "t") == dstd::Vector<I>{0, 10, 20});
    CHECK(int_col(out, "v") == dstd::Vector<I>{100, NI, 200});
}

TEST_CASE("gap_fill - rejects a non-positive bucket width") {
    DataFrame in = make_tvx({0, 10}, {1, 2});
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "t", 0, dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "t", -10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("gap_fill - runaway grid guard trips on a huge range") {
    dftu_utils_test::expect_error(
        gap_fill(make_tvx({0, 10}, {1, 2}), {}, "t", 1,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, range_of(0, 1'000'000'000)),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("gap_fill - grid guard trips before the span overflows int64") {
    const std::int64_t lo = std::numeric_limits<std::int64_t>::min();
    const std::int64_t hi = std::numeric_limits<std::int64_t>::max();
    dftu_utils_test::expect_error(
        gap_fill(make_tvx({0, 10}, {1, 2}), {}, "t", 1,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, range_of(lo, hi)),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("gap_fill - a grid that ends at the last int64 ends") {
    const std::int64_t hi = std::numeric_limits<std::int64_t>::max();
    const auto spans = dftu_utils_test::span_of<dstd::String>;
    DataFrame out = dftu_utils_test::ok(
        gap_fill(make_tvx({hi - 2, hi}, {1, 2}), {}, "t", 1, spans({"v"}),
                 GapFillMode::None, dstd::nullopt));
    CHECK(int_col(out, "t") == dstd::Vector<I>{hi - 2, hi - 1, hi});
    CHECK(int_col(out, "v") == dstd::Vector<I>{1, NI, 2});
    // Steps that pass over the end of the range.
    out = dftu_utils_test::ok(gap_fill(make_tvx({hi - 7, hi}, {1, 2}), {}, "t",
                                       10, spans({"v"}), GapFillMode::None,
                                       dstd::nullopt));
    CHECK(int_col(out, "t") == dstd::Vector<I>{hi - 7});
}

TEST_CASE("gap_fill - a grid time below the first int64 is an error") {
    const std::int64_t lo = std::numeric_limits<std::int64_t>::min();
    dftu_utils_test::expect_error(
        gap_fill(make_tvx({lo + 15, lo + 25}, {1, 2}), {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, range_of(lo, lo + 25)),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("gap_fill - a grid time that the time column cannot hold") {
    const std::int8_t t[] = {100, 120};
    const DataFrame in = test_types::frame(
        {"t", "v"}, Series::flat(TypeId::Int8, t, 2), i64s({1, 2}));
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "t", 10, dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, range_of(100, 140)),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

namespace {

using Times = dstd::Vector<std::uint64_t>;
constexpr std::uint64_t TOP = std::uint64_t{1} << 63;

// The rows (a, 1) and (b, 3) with the gap between them filled.
DataFrame filled(std::uint64_t a, std::uint64_t b, std::int64_t bucket) {
    const std::uint64_t t[] = {a, b};
    const DataFrame in = test_types::frame(
        {"t", "v"}, Series::flat(TypeId::Uint64, t, 2), i64s({1, 3}));
    return dftu_utils_test::ok(gap_fill(
        in, {}, "t", bucket, dftu_utils_test::span_of<dstd::String>({"v"}),
        GapFillMode::Linear, dstd::nullopt));
}

Times times_of(const DataFrame& f) {
    const Series& t = f.column("t");
    REQUIRE(t.type() == TypeId::Uint64);
    const auto* p = t.data<std::uint64_t>();
    return Times(p, p + t.length());
}

}  // namespace

TEST_CASE("gap_fill - unsigned times that cross the end of int64") {
    const DataFrame out = filled(TOP - 1, TOP + 1, 1);
    REQUIRE(times_of(out) == Times{TOP - 1, TOP, TOP + 1});
    CHECK(f64_col(out, "v") == dstd::Vector<D>{1.0, 2.0, 3.0});
}

TEST_CASE("gap_fill - unsigned times past the int64 range") {
    constexpr std::uint64_t LAST = std::numeric_limits<std::uint64_t>::max();
    const DataFrame ones = filled(TOP, TOP + 2, 1);
    CHECK(times_of(ones) == Times{TOP, TOP + 1, TOP + 2});
    CHECK(f64_col(ones, "v") == dstd::Vector<D>{1.0, 2.0, 3.0});
    CHECK(times_of(filled(TOP, TOP + 2, 2)) == Times{TOP, TOP + 2});
    CHECK(times_of(filled(LAST - 2, LAST, 1)) ==
          Times{LAST - 2, LAST - 1, LAST});
}

TEST_CASE("gap_fill - a grid may start below its first real time") {
    // The bucket of -128 starts at -200, which no int8 holds.
    const std::int8_t t[] = {-128, 127};
    const DataFrame in = test_types::frame(
        {"t", "v"}, Series::flat(TypeId::Int8, t, 2), i64s({1, 2}));
    const dstd::String values[] = {"v"};
    const DataFrame out = dftu_utils_test::ok(
        gap_fill(in, {}, "t", 100, values, GapFillMode::None, dstd::nullopt));
    const auto* got = out.column("t").data<std::int8_t>();
    CHECK(dstd::Vector<int>(got, got + out.num_rows()) ==
          dstd::Vector<int>{-128, -100, 0, 127});
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "t", 100, values, GapFillMode::None,
                 range_of(-300, 0)),
        dftracer::utils::common::ErrorCode::InvalidArgument,
        "gap_fill: a grid time does not fit the time column 't' of type "
        "'int8'; narrow the range");
}

TEST_CASE("gap_fill - rejects unknown columns and unsupported types") {
    DataFrame in = make_tvx({0, 10}, {1, 2});
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "nope", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        gap_fill(in, dftu_utils_test::span_of<dstd::String>({"nope"}), "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"v"}),
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        gap_fill(in, {}, "t", 10,
                 dftu_utils_test::span_of<dstd::String>({"nope"}),
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::NotFound);
    dftu_utils_test::expect_error(
        gap_fill(make_tvd({0, 10}, {1.0, 2.0}), {}, "v", 10, {},
                 GapFillMode::None, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
    DataFrame s = make_tvx({0, 10}, {1, 2});
    s.names.push_back(dstd::SharedString{"s"});
    s.columns.push_back(Series::strings(dstd::Vector<dstd::String>{"a", "b"}));
    dftu_utils_test::expect_error(
        gap_fill(s, {}, "t", 10, dftu_utils_test::span_of<dstd::String>({"s"}),
                 GapFillMode::Linear, dstd::nullopt),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

namespace {

struct Row {
    I p;
    dstd::String s;
    I t;
    I v;
    D w;
    std::int64_t x;
};

struct Out {
    I p;
    dstd::String s;
    std::int64_t t;
    D v;
    D w;
    I x;
};

std::int64_t floor_div(std::int64_t t, std::int64_t w) {
    return t >= 0 ? t / w : -((-t + w - 1) / w);
}

D interpolate(D v0, D v1, std::int64_t t0, std::int64_t t1, std::int64_t g) {
    if (!v0 || !v1) return dstd::nullopt;
    return *v0 + (*v1 - *v0) * static_cast<double>(g - t0) /
                     static_cast<double>(t1 - t0);
}

dstd::Vector<Out> reference(dstd::Vector<Row> rows, std::int64_t width,
                            GapFillMode mode, Range range) {
    const auto key_less = [&](std::size_t a, std::size_t b) {
        const Row& x = rows[a];
        const Row& y = rows[b];
        if (x.p.has_value() != y.p.has_value()) return x.p.has_value();
        if (x.p && *x.p != *y.p) return *x.p < *y.p;
        return x.s < y.s;
    };
    dstd::Vector<std::size_t> idx(rows.size());
    std::iota(idx.begin(), idx.end(), std::size_t{0});
    dstd::stable_sort(idx.begin(), idx.end(), key_less);

    const auto as_d = [](I v) -> D {
        return v ? D(static_cast<double>(*v)) : dstd::nullopt;
    };
    dstd::Vector<Out> out;
    for (std::size_t a = 0; a < idx.size();) {
        std::size_t b = a + 1;
        while (b < idx.size() && !key_less(idx[a], idx[b])) ++b;
        dstd::Map<std::int64_t, std::size_t> first;
        for (std::size_t r = a; r < b; ++r) {
            const Row& row = rows[idx[r]];
            if (!row.t) continue;
            const std::int64_t k = floor_div(*row.t, width);
            auto it = first.find(k);
            if (it == first.end() || *row.t < *rows[it->second].t)
                first[k] = idx[r];
        }
        const Row& key = rows[idx[a]];
        a = b;
        if (first.empty()) continue;
        const std::int64_t start =
            range ? floor_div(range->first, width) : first.begin()->first;
        const std::int64_t end =
            range ? floor_div(range->second, width) : first.rbegin()->first;
        for (std::int64_t k = start; k <= end; ++k) {
            Out o{key.p,         key.s,         k * width,
                  dstd::nullopt, dstd::nullopt, dstd::nullopt};
            const auto it = first.find(k);
            if (it != first.end()) {
                const Row& r = rows[it->second];
                o.t = *r.t;
                o.v = as_d(r.v);
                o.w = r.w;
                o.x = r.x;
                out.push_back(o);
                continue;
            }
            auto prev = first.lower_bound(k);
            const bool has_prev = prev != first.begin();
            if (has_prev) --prev;
            const auto next = first.upper_bound(k);
            if (mode == GapFillMode::Locf && has_prev) {
                o.v = as_d(rows[prev->second].v);
                o.w = rows[prev->second].w;
            } else if (mode == GapFillMode::Linear && has_prev &&
                       next != first.end()) {
                const Row& lo = rows[prev->second];
                const Row& hi = rows[next->second];
                o.v = interpolate(as_d(lo.v), as_d(hi.v), *lo.t, *hi.t,
                                  k * width);
                o.w = interpolate(lo.w, hi.w, *lo.t, *hi.t, k * width);
            }
            out.push_back(o);
        }
    }
    return out;
}

Series time_series(TypeId type, dstd::Vector<I> t) {
    switch (type) {
        case TypeId::Int32:
            return flat_of<std::int32_t>(type, t);
        case TypeId::Uint32:
            return flat_of<std::uint32_t>(type, t);
        default:
            return flat_of<std::int64_t>(type, t);
    }
}

}  // namespace

TEST_CASE("gap_fill - randomized frames match a naive reference") {
    std::mt19937_64 rng(0x6a9f11);
    const auto uniform = [&](std::int64_t lo, std::int64_t hi) {
        return std::uniform_int_distribution<std::int64_t>(lo, hi)(rng);
    };
    const auto chance = [&](int percent) { return uniform(0, 99) < percent; };
    const TypeId TIME_TYPES[] = {TypeId::Int32, TypeId::Int64, TypeId::Uint32};
    const std::int64_t WIDTHS[] = {1, 2, 5, 10};
    const dstd::String STRINGS[] = {"", "a", "b"};
    const GapFillMode MODES[] = {GapFillMode::None, GapFillMode::Locf,
                                 GapFillMode::Linear};

    for (int trial = 0; trial < 300; ++trial) {
        const TypeId time_type = TIME_TYPES[uniform(0, 2)];
        const bool is_unsigned = time_type == TypeId::Uint32;
        const std::int64_t width = WIDTHS[uniform(0, 3)];
        const auto n = static_cast<std::size_t>(uniform(0, 30));
        dstd::Vector<Row> rows;
        for (std::size_t i = 0; i < n; ++i) {
            Row r;
            r.p = chance(10) ? NI : I(uniform(1, 3));
            r.s = STRINGS[uniform(0, 2)];
            r.t = chance(10)
                      ? NI
                      : I(is_unsigned ? uniform(0, 80) : uniform(-40, 40));
            r.v = chance(15) ? NI : I(uniform(-100, 100));
            r.w = chance(15) ? ND
                             : D(static_cast<double>(uniform(-100, 100)) / 4);
            r.x = 900 + static_cast<std::int64_t>(i);
            rows.push_back(r);
        }

        dstd::Vector<I> p, t, v, x;
        dstd::Vector<D> w;
        dstd::Vector<dstd::String> s;
        for (const Row& r : rows) {
            p.push_back(r.p);
            s.push_back(r.s);
            t.push_back(r.t);
            v.push_back(r.v);
            w.push_back(r.w);
            x.push_back(r.x);
        }
        DataFrame df = test_types::frame(
            {"p", "s", "t", "v", "w", "x"}, i64s(p), Series::strings(s),
            time_series(time_type, t), i64s(v), f64s(w), i64s(x));

        for (const GapFillMode mode : MODES) {
            for (int ranged = 0; ranged < 2; ++ranged) {
                Range range;
                if (ranged) {
                    const std::int64_t lo =
                        is_unsigned ? uniform(0, 40) : uniform(-50, 30);
                    range = range_of(lo, lo + uniform(-10, 60));
                }
                CAPTURE(trial);
                CAPTURE(static_cast<int>(mode));
                CAPTURE(ranged);
                const dstd::Vector<Out> want =
                    reference(rows, width, mode, range);
                DataFrame out = dftu_utils_test::ok(gap_fill(
                    df, dftu_utils_test::span_of<dstd::String>({"p", "s"}), "t",
                    width, dftu_utils_test::span_of<dstd::String>({"v", "w"}),
                    mode, range));
                REQUIRE(out.names == df.names);
                REQUIRE(out.num_rows() ==
                        static_cast<std::int64_t>(want.size()));
                CHECK(out.column("t").type() == time_type);

                const dstd::Vector<I> op = int_col(out, "p");
                const dstd::Vector<S> os = str_col(out, "s");
                const dstd::Vector<I> ot = int_col(out, "t");
                const dstd::Vector<I> ox = int_col(out, "x");
                dstd::Vector<D> ov;
                if (mode == GapFillMode::Linear) {
                    ov = f64_col(out, "v");
                } else {
                    REQUIRE(out.column("v").type() == TypeId::Int64);
                    for (const I c : int_col(out, "v"))
                        ov.push_back(c ? D(static_cast<double>(*c)) : ND);
                }
                dstd::Vector<D> want_v, want_w;
                for (std::size_t i = 0; i < want.size(); ++i) {
                    CAPTURE(i);
                    CHECK(op[i] == want[i].p);
                    CHECK(os[i] == S(want[i].s));
                    CHECK(ot[i] == I(want[i].t));
                    CHECK(ox[i] == want[i].x);
                    want_v.push_back(want[i].v);
                    want_w.push_back(want[i].w);
                }
                check_doubles(ov, want_v);
                check_doubles(f64_col(out, "w"), want_w);
            }
        }
    }
}
