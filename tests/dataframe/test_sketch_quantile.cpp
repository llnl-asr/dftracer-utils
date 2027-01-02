// SPDX-License-Identifier: MIT
// The SketchQuantile group-by op merges base64 DDSketch cells per group and
// reads one quantile; DDSketch::deserialize refuses hostile bytes.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN

#include <dataframe/frame_values.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/sketch.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

const dstd::Vector<double> QUANTILES{0.0, 0.01, 0.5, 0.99, 1.0};

DDSketch sketch_of(dstd::Vector<double> values, double accuracy = 0.01) {
    DDSketch s(accuracy);
    for (double v : values) s.add(v);
    return s;
}

dstd::String text_of(const DDSketch& s) {
    const auto bytes = s.serialize();
    return dstd::base64_encode(bytes.data(), bytes.size());
}

struct Cell {
    std::int64_t key;
    dstd::Optional<dstd::String> text;
};

DataFrame frame_of(dstd::Vector<Cell> cells) {
    dstd::Vector<std::int64_t> keys;
    dstd::Vector<dstd::StringView> views;
    dstd::Vector<std::uint8_t> valid((cells.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < cells.size(); ++i) {
        keys.push_back(cells[i].key);
        views.push_back(cells[i].text ? dstd::StringView(*cells[i].text)
                                      : dstd::StringView());
        if (cells[i].text) valid[i >> 3] |= std::uint8_t(1u << (i & 7));
    }
    DataFrame d = test_types::frame(
        {"k", "s"},
        Series::flat_i64(keys.data(), static_cast<std::int64_t>(keys.size())),
        Series::strings(views, valid.data()));
    return d;
}

dstd::Vector<GroupAgg> quantile_aggs() {
    dstd::Vector<GroupAgg> aggs;
    for (double q : QUANTILES)
        aggs.push_back(
            GroupAgg{Agg::SketchQuantile, "s", dstd::fmt<"q{}">(q), q});
    return aggs;
}

// The same text with 64-bit offsets, as a column of more than 2 GB holds it.
Series large_copy(const Series& s) {
    auto* w = new dftu_series();
    w->type = TypeId::LargeString;
    w->encoding = dataframe::Encoding::Flat;
    w->length = s.length();
    const auto n = static_cast<std::size_t>(s.length());
    w->offsets = dataframe::new_buffer((n + 1) * sizeof(std::int64_t));
    auto* off =
        reinterpret_cast<std::int64_t*>(dataframe::writable(w->offsets));
    dstd::String bytes;
    dstd::Vector<std::uint8_t> valid((n + 7) / 8, 0);
    off[0] = 0;
    for (std::size_t i = 0; i < n; ++i) {
        const auto r = static_cast<std::int64_t>(i);
        if (s.is_null(r)) {
            ++w->null_count;
        } else {
            bytes += s.string_at(r);
            valid[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        }
        off[i + 1] = static_cast<std::int64_t>(bytes.size());
    }
    w->data = dataframe::new_buffer(bytes.size());
    if (!bytes.empty())
        std::memcpy(dataframe::writable(w->data), bytes.data(), bytes.size());
    if (w->null_count > 0) {
        w->validity = dataframe::new_buffer(valid.size());
        std::memcpy(dataframe::writable(w->validity), valid.data(),
                    valid.size());
    }
    return Series{w};
}

std::int64_t row_of(const DataFrame& d, std::int64_t key) {
    const Series k = d.column("k").materialize();
    for (std::int64_t i = 0; i < d.num_rows(); ++i)
        if (k.data<std::int64_t>()[i] == key) return i;
    return -1;
}

DataFrame run(dftracer::utils::coro::CoroTask<dstd::Result<DataFrame>> t) {
    return dftu_utils_test::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

LazyFrame scan(const DataFrame& d) {
    DataFrame copy;
    copy.names = d.names;
    for (const Series& c : d.columns) copy.columns.push_back(c.share());
    return LazyFrame::scan(
        dstd::make_shared<dataframe::InMemorySource>(std::move(copy)));
}

// Group 0 and 1 hold valid sketches only. Group 2 mixes valid cells with a
// null, bad base64, an empty sketch and a sketch of another accuracy. Group 3
// holds nothing valid.
struct Fixture {
    dstd::Vector<double> g0a{1, 2, 3, 4, 5};
    dstd::Vector<double> g0b{6, 7, 8, 9, 0};
    dstd::Vector<double> g1a{2.5, 2.5, 2.5};
    dstd::Vector<double> g2a{3, 4, 5};
    dstd::Vector<double> g2b{6, 6, 7};
    DataFrame frame;

    Fixture() {
        frame = frame_of({
            {0, text_of(sketch_of(g0a))},
            {1, text_of(sketch_of(g1a))},
            {0, text_of(sketch_of(g0b))},
            {2, text_of(sketch_of(g2a))},
            {2, dstd::nullopt},
            {2, dstd::String("not base64!")},
            {2, text_of(DDSketch(0.01))},
            {2, text_of(sketch_of({100, 200}, 0.05))},
            {2, text_of(sketch_of(g2b))},
            {3, dstd::nullopt},
            {3, dstd::String("###")},
            {3, text_of(DDSketch(0.01))},
            {3, dstd::String("AAAA")},
        });
    }

    static DDSketch concat(dstd::Vector<double> a, dstd::Vector<double> b) {
        dstd::Vector<double> all = a;
        all.insert(all.end(), b.begin(), b.end());
        return sketch_of(all);
    }

    void check(const DataFrame& r) const {
        REQUIRE(r.num_rows() == 4);
        const std::int64_t rows[] = {row_of(r, 0), row_of(r, 1), row_of(r, 2),
                                     row_of(r, 3)};
        const DDSketch want[] = {concat(g0a, g0b), sketch_of(g1a),
                                 concat(g2a, g2b)};
        for (std::size_t qi = 0; qi < QUANTILES.size(); ++qi) {
            const Series c =
                r.column(dstd::fmt<"q{}">(QUANTILES[qi])).materialize();
            REQUIRE(c.type() == TypeId::Float64);
            for (int g = 0; g < 3; ++g) {
                REQUIRE_FALSE(c.is_null(rows[g]));
                CHECK(c.data<double>()[rows[g]] ==
                      want[g].quantile(QUANTILES[qi]));
            }
            CHECK(c.is_null(rows[3]));
        }
    }
};

}  // namespace

TEST_CASE("sketch admission counts a second store only when needed") {
    const AggSpec specs[] = {{AggOp::SketchQuantile, 0, "q", 0.5}};
    const auto positive = text_of(sketch_of({1, 1000}));
    const auto mixed = text_of(sketch_of({-1, 1000}));
    const auto plain = frame_of({{0, positive}, {1, dstd::nullopt}});
    const auto both = frame_of({{0, positive}, {1, mixed}});
    const Series* values[] = {&plain.columns[1]};
    const auto one = agg_full_sketch_bytes(specs, values);
    values[0] = &both.columns[1];
    const auto two = agg_full_sketch_bytes(specs, values);
    const auto cls = memory::detail::page_class_for(
        DDSketch::MAX_BINS * sizeof(std::uint32_t), alignof(std::uint32_t));
    const auto page = memory::detail::HEAP_PAGE_SIZE;
    const auto slots = page / memory::detail::page_class_size(cls);
    CHECK(one * slots >= page);
    const auto span = memory::detail::HEAP_SPAN_SIZE;
    CHECK(one * slots * (span / page - 1) >= span);
    CHECK(two > 2 * one);
    CHECK(two == agg_full_sketch_bytes(specs));
}

TEST_CASE("signed sketches survive a spill and a merge") {
    const DataFrame frame = frame_of({
        {0, text_of(sketch_of({-1e15, -3, 1000}))},
        {0, text_of(sketch_of({-3, 0}))},
    });
    const dstd::Vector<dstd::String> keys{"k"};
    const auto got = run(scan(frame)
                             .memory_budget(1)
                             .group_by(keys, quantile_aggs())
                             .collect(1));
    const Series median = got.column("q0.5").materialize();
    REQUIRE_FALSE(median.is_null(0));
    CHECK(std::abs(median.data<double>()[0] + 3) <= 0.03);
}

TEST_CASE("sketch_quantile: merged cells equal one sketch over the group") {
    const DDSketch g0 = Fixture::concat({1, 2, 3, 4, 5}, {6, 7, 8, 9, 0});
    const DataFrame d = frame_of({
        {0, text_of(sketch_of({1, 2, 3, 4, 5}))},
        {0, text_of(sketch_of({6, 7, 8, 9, 0}))},
    });
    const DataFrame r = dftu_utils_test::ok(d.group_by("k", quantile_aggs()));
    REQUIRE(r.num_rows() == 1);
    for (double q : QUANTILES)
        CHECK(r.column(dstd::fmt<"q{}">(q)).data<double>()[0] ==
              g0.quantile(q));
}

TEST_CASE(
    "sketch_quantile: invalid cells are skipped, an empty group is null") {
    Fixture f;
    f.check(dftu_utils_test::ok(f.frame.group_by("k", quantile_aggs())));
}

TEST_CASE("sketch_quantile: reads large string sketch text") {
    Fixture f;
    DataFrame large;
    large.names = f.frame.names;
    large.columns.push_back(f.frame.column("k").share());
    large.columns.push_back(large_copy(f.frame.column("s")));
    REQUIRE(large.column("s").type() == TypeId::LargeString);
    f.check(dftu_utils_test::ok(large.group_by("k", quantile_aggs())));
}

TEST_CASE("sketch_quantile: lazy and spilled group_by match eager") {
    Fixture f;
    const dstd::Vector<dstd::String> keys{"k"};
    for (std::int64_t morsel : dstd::Vector<std::int64_t>{0, 1, 3}) {
        f.check(run(scan(f.frame)
                        .group_by(keys, quantile_aggs())
                        .sort_by("k")
                        .collect(morsel)));
    }
    f.check(run(scan(f.frame)
                    .memory_budget(1)
                    .group_by(keys, quantile_aggs())
                    .sort_by("k")
                    .collect(1)));
}

TEST_CASE("sketch_quantile: the agg state merges and round-trips") {
    Fixture f;
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::SketchQuantile, 0, "p50", 0.5},
        AggSpec{AggOp::SketchQuantile, 0, "p99", 0.99},
    };
    const Series k = f.frame.column("k");
    const Series s = f.frame.column("s");
    const std::int64_t n = f.frame.num_rows();
    const std::int64_t half = n / 2;
    auto a = dataframe::agg_new(specs);
    auto b = dataframe::agg_new(specs);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> values{&s};
    dftu_utils_test::ok(dataframe::agg_accumulate(*a, keys, values, 0, half));
    dftu_utils_test::ok(dataframe::agg_accumulate(*b, keys, values, half, n));
    auto b2 = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*b))));
    REQUIRE(b2);
    dftu_utils_test::ok(dataframe::agg_merge(*a, *b2));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*a));

    auto whole = dataframe::agg_new(specs);
    dftu_utils_test::ok(dataframe::agg_accumulate(*whole, keys, values));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*whole));

    const DataFrame got = dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"));
    const DataFrame want =
        dftu_utils_test::ok(dataframe::agg_finalize(*whole, "k"));
    REQUIRE(got.num_rows() == 4);
    REQUIRE(want.num_rows() == 4);
    for (const char* name : {"p50", "p99"}) {
        const Series gc = got.column(name);
        const Series wc = want.column(name);
        for (std::int64_t i = 0; i < 4; ++i) {
            REQUIRE(gc.is_null(i) == wc.is_null(i));
            if (!gc.is_null(i))
                CHECK(gc.data<double>()[i] == wc.data<double>()[i]);
        }
    }
}

TEST_CASE("sketch_quantile: a non-String column is refused") {
    dstd::Vector<std::int64_t> k{0, 0};
    dstd::Vector<std::int64_t> v{1, 2};
    DataFrame d = test_types::frame({"k", "s"}, Series::flat_i64(k.data(), 2),
                                    Series::flat_i64(v.data(), 2));
    dftu_utils_test::expect_error(
        d.group_by("k", quantile_aggs()),
        dftracer::utils::common::ErrorCode::InvalidArgument);
}

TEST_CASE("DDSketch reads and writes the original nonnegative bytes") {
    const dstd::StringView legacy =
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAPA/"
        "AwAAAAAAAAABAAAAAAAAAAAAAAABAAAAAgAAAA==";
    const auto bytes = dstd::base64_decode(legacy);
    REQUIRE(bytes);
    const auto back = DDSketch::deserialize(
        reinterpret_cast<const std::uint8_t*>(bytes->data()), bytes->size());
    CHECK(back.count() == 3);
    CHECK(back.min() == 0);
    CHECK(back.max() == 1);
    CHECK(text_of(back) == legacy);
    CHECK(text_of(sketch_of({0, 1, 1})) == legacy);
}

TEST_CASE("DDSketch reads 0.1.2 sketches inside saved aggregates") {
    const std::int64_t zero = 0;
    const auto k = Series::flat_i64(&zero, 1);
    const Series* col[] = {&k};
    auto st = dftu_utils_test::ok(
        group_agg_state(col, col, {AggSpec{AggOp::Pct, 0, "q", 0.5}}));
    const auto blob = dftu_utils_test::ok(agg_serialize(*st));
    const auto placeholder = sketch_of({0}).serialize();
    const auto at = blob.find(reinterpret_cast<const char*>(placeholder.data()),
                              0, placeholder.size());
    REQUIRE(at != dstd::String::npos);
    auto check = [&](dstd::StringView encoded, std::uint64_t count,
                     double median) {
        CAPTURE(encoded);
        const auto bytes = dstd::base64_decode(encoded);
        REQUIRE(bytes);
        auto saved = blob;
        const auto size = static_cast<std::uint32_t>(bytes->size());
        saved.replace(at, placeholder.size(), bytes->data(), bytes->size());
        std::memcpy(saved.data() + at - sizeof(size), &size, sizeof(size));
        auto restored = agg_deserialize(saved);
        CHECK(restored.has_value());
        if (!restored) return;
        auto& s = (*restored)->sketches.front();
        CHECK(s.count() == count);
        if (std::isnan(median))
            CHECK(std::isnan(s.quantile(0.5)));
        else if (std::isinf(median))
            CHECK(s.quantile(0.5) == median);
        else
            CHECK(s.quantile(0.5) == doctest::Approx(median).epsilon(0.01));
        if (median == 0 || std::isnan(median)) CHECK(s.store_bins() == 0);
        s.merge(sketch_of({-2}));
        CHECK(s.count() == count + 1);
        CHECK(s.quantile(0) == std::min(-2.0, median));
        if (count && std::isnan(median)) {
            CHECK(std::isnan(s.quantile(1)));
            if (count > 1) CHECK(std::isnan(s.quantile(0.5)));
        }
    };
    const auto nan = std::nan("");
    // Empty, zero-only and NaN-only, with and without a reserved range.
    check("/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", 0,
          nan);
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/"
        "AAAAAAAAAAAAAAAAAAAAAAEAAAABAAAAAAAAAA==",
        0, nan);
    check("/UqBWr9S8D8AAAAAAAAAAAAAAAAAAAAAAgAAAAAAAAACAAAAAAAAAAAAAAAAAAAA", 2,
          0);
    check(
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAAAAAgAAAAAAAAACAAAAAAAAAP////"
        "8CAAAAAAAAAAAAAAA=",
        2, 0);
    check("/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/AgAAAAAAAAACAAAAAAAAAAAAAAAAAAAA", 2,
          nan);
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/AgAAAAAAAAACAAAAAAAAAP////"
        "8BAAAAAAAAAA==",
        2, nan);
    // Scalar add on x86 wrote a single INT32_MIN bin for each of these.
    const auto inf = std::numeric_limits<double>::infinity();
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/"
        "AQAAAAAAAAAAAAAAAAAAAAAAAIABAAAAAQAAAA==",
        1, nan);
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPB/"
        "AQAAAAAAAAAAAAAAAAAAAAAAAIABAAAAAQAAAA==",
        1, inf);
    check(
        "/UqBWr9S8D8AAAAAAADw/wAAAAAAAPD/"
        "AQAAAAAAAAAAAAAAAAAAAAAAAIABAAAAAQAAAA==",
        1, -inf);
    check(
        "/UqBWr9S8D8AAAAAAADw/wAAAAAAAPB/"
        "AgAAAAAAAAAAAAAAAAAAAAAAAIABAAAAAgAAAA==",
        2, -inf);
    check(
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAPB/"
        "AgAAAAAAAAABAAAAAAAAAAAAAIABAAAAAQAAAA==",
        2, 0);
    check(
        "/UqBWr9S8D8AAAAAAADw/"
        "wAAAAAAAAAAAgAAAAAAAAABAAAAAAAAAAAAAIABAAAAAQAAAA==",
        2, -inf);
    // ARM wrote key 0 for NaN and INT32_MAX for either infinity.
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPD/"
        "AgAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAgAAAA==",
        2, nan);
    check(
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAAAABAAAAAAAAAABAAAAAAAAAAAAAAABAAAAAwAAAA"
        "==",
        4, nan);
    check(
        "/UqBWr9S8D8AAAAAAADwPwAAAAAAAPA/"
        "AQAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAQAAAA==",
        1, 1);
    check(
        "/UqBWr9S8D8AAAAAAADwfwAAAAAAAPB/AQAAAAAAAAAAAAAAAAAAAP///"
        "38BAAAAAQAAAA==",
        1, inf);
    check(
        "/UqBWr9S8D8AAAAAAADw/wAAAAAAAPD/AQAAAAAAAAAAAAAAAAAAAP///"
        "38BAAAAAQAAAA==",
        1, -inf);
    check(
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAPB/AgAAAAAAAAABAAAAAAAAAP///"
        "38BAAAAAQAAAA==",
        2, 0);
    check(
        "/UqBWr9S8D8AAAAAAADw/wAAAAAAAAAAAgAAAAAAAAABAAAAAAAAAP///"
        "38BAAAAAQAAAA==",
        2, -inf);
    check(
        "/UqBWr9S8D8AAAAAAADw/wAAAAAAAPB/AgAAAAAAAAAAAAAAAAAAAP///"
        "38BAAAAAgAAAA==",
        2, -inf);
    // An infinity and one other key occupied the two ends of a full store.
    auto ends = [&](dstd::StringView header, std::size_t width, double median) {
        auto bytes = dstd::base64_decode(header);
        REQUIRE(bytes);
        const auto start = bytes->size();
        bytes->resize(start + width * 4, 0);
        (*bytes)[start] = (*bytes)[bytes->size() - 4] = 1;
        check(dstd::base64_encode(
                  reinterpret_cast<const std::uint8_t*>(bytes->data()),
                  bytes->size()),
              2, median);
    };
    ends("/UqBWr9S8D8AAAAAAAAAQAAAAAAAAPB/AgAAAAAAAAAAAAAAAAAAAID//3+AAAAA",
         128, 2);
    ends("/UqBWr9S8D8AAAAAAADw/wAAAAAAAABAAgAAAAAAAAAAAAAAAAAAAAD4/38ACAAA",
         2048, -inf);
    ends("/UqBWr9S8D8AAAAAAAAAwAAAAAAAAPB/AgAAAAAAAAAAAAAAAAAAAID//3+AAAAA",
         128, -2);
    ends("/UqBWr9S8D8AAAAAAADwfwAAAAAAAPB/AgAAAAAAAAAAAAAAAAAAAID//3+AAAAA",
         128, inf);
    // Weighted, merged with gaps, saturated, mixed signs and negative only.
    check(
        "/UqBWr9S8D8AAAAAAAAAAAAAAAAAAPA/"
        "AwAAAAAAAAABAAAAAAAAAAAAAAABAAAAAgAAAA==",
        3, 1);
    check(
        "/UqBWr9S8D8AAAAAAADwP6RwPQrXo/A/AwAAAAAAAAAAAAAAAAAAAP////"
        "8EAAAAAAAAAAEAAAAAAAAAAgAAAA==",
        3, 1.04);
    check(
        "/UqBWr9S8D8AAAAAAADwPwAAAAAAAPA//v///wEAAAAAAAAAAAAAAAAAAAABAAAA/////"
        "w==",
        2ULL * UINT32_MAX, 1);
    check(
        "/UqBWr9S8D8AAAAAAADwv6RwPQrXo/A/"
        "AwAAAAAAAAAAAAAAAAAAAAAAAAADAAAAAgAAAAAAAAABAAAA",
        3, 1);
    check(
        "/UqBWr9S8D8AAAAAAADwvwAAAAAAAPC/"
        "AgAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAgAAAA==",
        2, -1);
    // The 128-bin store collapsed [1, 1, 1000] at key 219.
    check(
        "/UqBWr9S8D8AAAAAAADwPwAAAAAAQI9AAwAAAAAAAAAAAAAAAAAAANsAAACAAAAAAgAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAAAA=",
        3, 79);
}

TEST_CASE("DDSketch::deserialize rejects truncated and hostile bytes") {
    const DDSketch good = sketch_of({1, 2, 3, 4, 5});
    const dstd::Vector<std::uint8_t> bytes = good.serialize();
    REQUIRE_FALSE(DDSketch::deserialize(bytes.data(), bytes.size()).empty());

    for (std::size_t len = 0; len < bytes.size(); ++len)
        CHECK(DDSketch::deserialize(bytes.data(), len).empty());

    auto poke = [&](std::size_t at, const void* v, std::size_t n) {
        dstd::Vector<std::uint8_t> m = bytes;
        std::memcpy(m.data() + at, v, n);
        return DDSketch::deserialize(m.data(), m.size());
    };
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const double one = 1.0;
    CHECK(poke(0, &nan, sizeof nan).empty());
    CHECK(poke(0, &inf, sizeof inf).empty());
    CHECK(poke(0, &one, sizeof one).empty());
    CHECK(poke(8, &nan, sizeof nan).empty());
    CHECK(poke(16, &nan, sizeof nan).empty());
    auto empty_with_bins = bytes;
    std::fill_n(empty_with_bins.data() + 24, 8, 0);
    CHECK_FALSE(DDSketch::try_deserialize(empty_with_bins.data(),
                                          empty_with_bins.size()));
    const auto empty = DDSketch{}.serialize();
    CHECK(DDSketch::try_deserialize(empty.data(), empty.size()).has_value());
    for (auto reversed : {empty, sketch_of({nan}).serialize()}) {
        const double two = 2;
        std::memcpy(reversed.data() + 8, &two, sizeof two);
        std::memcpy(reversed.data() + 16, &one, sizeof one);
        CHECK_FALSE(
            DDSketch::try_deserialize(reversed.data(), reversed.size()));
        std::memcpy(reversed.data() + 8, &one, sizeof one);
        std::memcpy(reversed.data() + 16, &two, sizeof two);
        CHECK_FALSE(
            DDSketch::try_deserialize(reversed.data(), reversed.size()));
    }
    const std::uint64_t count = 4;
    CHECK(poke(24, &count, sizeof count).empty());
    CHECK(poke(32, &count, sizeof count).empty());
    auto neg = sketch_of({-1}).serialize();
    std::fill(neg.end() - 4, neg.end(), 0);
    CHECK(DDSketch::deserialize(neg.data(), neg.size()).empty());

    // The offset sits after gamma, min, max, count and zero_count.
    constexpr std::size_t OFFSET_AT = 3 * sizeof(double) + 2 * 8;
    for (std::int32_t off : {std::numeric_limits<std::int32_t>::max(),
                             std::numeric_limits<std::int32_t>::min()})
        CHECK(poke(OFFSET_AT, &off, sizeof off).empty());

    // A bin count past the blob is cut to what the bytes hold or refused.
    const std::uint32_t huge = 0xffffffffu;
    CHECK(poke(OFFSET_AT + 4, &huge, sizeof huge).empty());
}

TEST_CASE("DDSketch survives random mutations of a serialized sketch") {
    const dstd::Vector<std::uint8_t> bytes =
        sketch_of({0.5, 1, 2, 3, 40, 500, 7000}).serialize();
    std::uint64_t x = dstd::hash::GOLDEN_RATIO;
    auto next = [&]() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        return x;
    };
    for (int round = 0; round < 5000; ++round) {
        dstd::Vector<std::uint8_t> m = bytes;
        const int edits = 1 + static_cast<int>(next() % 6);
        for (int e = 0; e < edits; ++e)
            m[next() % m.size()] = static_cast<std::uint8_t>(next() & 0xff);
        if (round % 7 == 0) m.resize(next() % m.size());
        DDSketch s = DDSketch::deserialize(m.data(), m.size());
        DDSketch into = sketch_of({1, 2, 3});
        into.merge(s);
        s.merge(into);
        (void)s.quantile(0.5);
        (void)s.bins();
        (void)s.serialize();
    }
}
