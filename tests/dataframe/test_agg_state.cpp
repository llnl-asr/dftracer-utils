// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/builders_types.h>
#include <dataframe/columns_match.h>
#include <dataframe/heap_room.h>
#include <dataframe/nested_cells.h>
#include <dataframe/peak_sampler.h>
#include <dataframe/selection_over.h>
#include <dataframe/series_reprs.h>
#include <dataframe/total_udaf.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/lower.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/text_writer.h>
#include <dftracer/utils/dataframe/udaf_adapter.h>
#include <dftracer/utils/dstd/base64.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <span_list.h>
#include <task_result.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <limits>
#include <numeric>
#include <stdexcept>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using namespace dftracer::utils::dataframe::test_types;

namespace {

// Two-key sample: k1 in {0,1}, k2 in {0,1,2}, plus a numeric value, a tag
// string (SetUnion), a name string + a numeric by-column (ArgMax).
struct Sample {
    dstd::Vector<std::int64_t> k1, k2, v, by;
    dstd::Vector<dstd::String> tag, name;
    Series sk1, sk2, sv, sby, stag, sname;
    dstd::Vector<const Series*> keys2, keys1, values;

    explicit Sample(std::int64_t n) {
        for (std::int64_t i = 0; i < n; ++i) {
            k1.push_back(i % 2);
            k2.push_back(i % 3);
            v.push_back(i);
            by.push_back(i);  // unique so ArgMax has no tie ambiguity
            tag.push_back(dstd::fmt<"t{}">(i % 5));
            name.push_back(dstd::fmt<"n{}">(i));
        }
        sk1 = Series::flat_i64(k1.data(), n);
        sk2 = Series::flat_i64(k2.data(), n);
        sv = Series::flat_i64(v.data(), n);
        sby = Series::flat_i64(by.data(), n);
        stag = Series::strings(tag);
        sname = Series::strings(name);
        keys2 = {&sk1, &sk2};
        keys1 = {&sk1};
        values = {&sv, &stag, &sname, &sby};
    }
};

dstd::Vector<AggSpec> mixed_specs() {
    return {
        AggSpec{AggOp::Sum, 0, "sum"},
        AggSpec{AggOp::Count, -1, "cnt"},
        AggSpec{AggOp::Mean, 0, "mean"},
        AggSpec{AggOp::Pct, 0, "p50", 0.5},
        AggSpec{AggOp::Hist, 0, "hist"},
        AggSpec{AggOp::SetUnion, 1, "tags"},
        AggSpec{AggOp::ArgMax, 2, "argmax", 0.0, 3},
    };
}

DataFrame sorted_frame(dataframe::AggState& state, dstd::StringView key) {
    dftu_utils_test::ok(dataframe::agg_sort_groups(state));
    return dftu_utils_test::ok(dataframe::agg_finalize(state, key));
}

DataFrame coarsened_to_k1(const dataframe::AggState& fine) {
    auto coarse = dftu_utils_test::ok(dataframe::agg_regroup(
        fine, dftu_utils_test::span_of<std::int32_t>({0})));
    return sorted_frame(*coarse, "k1");
}

DataFrame direct_by_k1(const Sample& s) {
    auto direct = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    return sorted_frame(*direct, "k1");
}

void check_mixed_match(const DataFrame& got, const DataFrame& want,
                       Cmp real = Cmp::Near) {
    check_columns_match(got, want,
                        {{"sum", Cmp::Int},
                         {"cnt", Cmp::Int},
                         {"mean", real},
                         {"p50", real},
                         {"tags", Cmp::Text},
                         {"argmax", Cmp::Text}});
}

}  // namespace

TEST_CASE("group_agg_state + agg_finalize matches group_agg") {
    Sample s(4096);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    DataFrame a = dftu_utils_test::ok(dataframe::agg_finalize(*st, "k1"));
    DataFrame b = dftu_utils_test::ok(dataframe::group_agg(
        s.keys1, s.values, mixed_specs(), dstd::Vector<dstd::String>{"k1"}));
    REQUIRE(a.num_rows() == b.num_rows());
    REQUIRE(a.names == b.names);
    check_mixed_match(a, b);
    CHECK(a.column("hist").length() == b.column("hist").length());
}

TEST_CASE("group_agg keeps a Uint64 key's type and its > 2^63 value") {
    const std::uint64_t big = (std::uint64_t{1} << 63) + 7;  // negative as i64
    dstd::Vector<std::uint64_t> k{big, big, 3, 3};
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series sk = Series::flat(TypeId::Uint64, k.data(), 4);
    Series sv = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values, {AggSpec{AggOp::Sum, 0, "sum"}},
                             dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.column("k").type() == TypeId::Uint64);
    REQUIRE(r.num_rows() == 2);
    const std::uint64_t* kc = r.column("k").data<std::uint64_t>();
    bool saw_big = false, saw_small = false;
    for (std::int64_t i = 0; i < r.num_rows(); ++i) {
        if (kc[i] == big) saw_big = true;
        if (kc[i] == 3) saw_small = true;
    }
    CHECK(saw_big);
    CHECK(saw_small);
}

TEST_CASE("group_agg keeps a Float64 key's type and value") {
    dstd::Vector<double> k{1.5, 1.5, 2.5, 2.5};
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series sk = Series::flat_f64(k.data(), 4);
    Series sv = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    dstd::Vector<const Series*> values{&sv};
    DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values, {AggSpec{AggOp::Count, -1, "cnt"}},
                             dstd::Vector<dstd::String>{"k"}));
    REQUIRE(r.column("k").type() == TypeId::Float64);
    REQUIRE(r.num_rows() == 2);
    const double* kc = r.column("k").data<double>();
    bool saw15 = false, saw25 = false;
    for (std::int64_t i = 0; i < r.num_rows(); ++i) {
        if (kc[i] == 1.5) saw15 = true;
        if (kc[i] == 2.5) saw25 = true;
    }
    CHECK(saw15);
    CHECK(saw25);
}

TEST_CASE("agg_regroup coarsens (k1,k2)->k1 matching a direct k1 group_agg") {
    Sample s(6000);
    auto fine = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys2, s.values, mixed_specs()));

    DataFrame got = coarsened_to_k1(*fine);
    DataFrame want = direct_by_k1(s);

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want, {{"k1", Cmp::Int}});
    check_mixed_match(got, want);
    // Hist survives regroup as a list column with a row per group.
    CHECK(got.column("hist").length() == want.column("hist").length());
}

TEST_CASE("agg_regroup keeps the scale of a decimal key") {
    const dstd::Vector<std::int64_t> cents{150, 150, 275};
    const dstd::Vector<std::int64_t> k2{0, 1, 0};
    const dstd::Vector<std::int64_t> v{1, 2, 3};
    const Series price = make_decimal128(cents, 10, 2);
    const Series other = Series::flat_i64(k2.data(), 3);
    const Series value = Series::flat_i64(v.data(), 3);
    const dstd::Vector<const Series*> keys{&price, &other};
    const dstd::Vector<const Series*> values{&value};
    auto fine = dftu_utils_test::ok(dataframe::group_agg_state(
        keys, values, {AggSpec{AggOp::Sum, 0, "sum"}}));
    const DataFrame got = coarsened_to_k1(*fine);
    REQUIRE(got.num_rows() == 2);
    CHECK(got.column("k1").data_type() == price.data_type());
}

TEST_CASE("agg_regroup preserves occupancy busy/active exactly") {
    // ts/dur events across two keys; coarsen to one key and compare busy/active
    // against a direct single-key occupancy aggregation.
    const std::int64_t n = 2000;
    dstd::Vector<std::int64_t> k1(n), k2(n), ts(n), dur(n);
    for (std::int64_t i = 0; i < n; ++i) {
        k1[static_cast<std::size_t>(i)] = i % 2;
        k2[static_cast<std::size_t>(i)] = i % 4;
        ts[static_cast<std::size_t>(i)] = i * 3;
        dur[static_cast<std::size_t>(i)] = 5;
    }
    Series sk1 = Series::flat_i64(k1.data(), n);
    Series sk2 = Series::flat_i64(k2.data(), n);
    Series sts = Series::flat_i64(ts.data(), n);
    Series sdur = Series::flat_i64(dur.data(), n);
    dstd::Vector<const Series*> keys2{&sk1, &sk2};
    dstd::Vector<const Series*> keys1{&sk1};
    dstd::Vector<const Series*> values{&sts, &sdur};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Busy, 0, "busy", 0.0, 1},
                                AggSpec{AggOp::Active, 0, "active", 0.0, 1}};

    auto fine =
        dftu_utils_test::ok(dataframe::group_agg_state(keys2, values, specs));
    DataFrame got = coarsened_to_k1(*fine);

    auto direct =
        dftu_utils_test::ok(dataframe::group_agg_state(keys1, values, specs));
    DataFrame want = sorted_frame(*direct, "k1");

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want,
                        {{"busy", Cmp::Near}, {"active", Cmp::Near}});
}

TEST_CASE("agg_regroup with bucket_recut coarsens the time grain") {
    // key 0 is a time bucket at grain 10; key 1 is a group. Recut to grain 20.
    const std::int64_t n = 4000;
    dstd::Vector<std::int64_t> bucket(n), grp(n), v(n);
    for (std::int64_t i = 0; i < n; ++i) {
        bucket[static_cast<std::size_t>(i)] = (i % 8) * 10;  // 0,10,...,70
        grp[static_cast<std::size_t>(i)] = i % 2;
        v[static_cast<std::size_t>(i)] = i;
    }
    Series sb = Series::flat_i64(bucket.data(), n);
    Series sg = Series::flat_i64(grp.data(), n);
    Series sv = Series::flat_i64(v.data(), n);
    dstd::Vector<const Series*> keys{&sb, &sg};
    dstd::Vector<const Series*> values{&sv};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "sum"},
                                AggSpec{AggOp::Count, -1, "cnt"}};

    auto fine =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    constexpr std::int64_t GRAIN = 20;
    auto coarse = dftu_utils_test::ok(dataframe::agg_regroup(
        *fine, dftu_utils_test::span_of<std::int32_t>({0, 1}), GRAIN));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*coarse));
    DataFrame got = dftu_utils_test::ok(dataframe::agg_finalize(
        *coarse, dstd::Vector<dstd::String>{"bucket", "grp"}));

    // Direct: floor each bucket to grain 20 up front, then group.
    dstd::Vector<std::int64_t> cb(n);
    for (std::int64_t i = 0; i < n; ++i)
        cb[static_cast<std::size_t>(i)] =
            (bucket[static_cast<std::size_t>(i)] / 20) * 20;
    Series scb = Series::flat_i64(cb.data(), n);
    dstd::Vector<const Series*> ckeys{&scb, &sg};
    auto direct =
        dftu_utils_test::ok(dataframe::group_agg_state(ckeys, values, specs));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*direct));
    DataFrame want = dftu_utils_test::ok(dataframe::agg_finalize(
        *direct, dstd::Vector<dstd::String>{"bucket", "grp"}));

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(got, want,
                        {{"bucket", Cmp::Int},
                         {"grp", Cmp::Int},
                         {"sum", Cmp::Int},
                         {"cnt", Cmp::Int}});
}

namespace {

// Two dyn reductions (sum, mean) plus a present-count over each discovered arg.
dstd::Vector<AggDynSpec> dyn_specs() {
    return {{AggOp::Sum, 0.0, "sum_"},
            {AggOp::Mean, 0.0, "mean_"},
            {AggOp::Count, 0.0, "count_"}};
}

// One key column {0,0,1,1} plus two Float64 dyn args over rows [0,4).
struct DynSample {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<double> x{1, 2, 3, 4};
    dstd::Vector<double> y{10, 20, 30, 40};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sx = Series::flat_f64(x.data(), 4);
    Series sy = Series::flat_f64(y.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
};

}  // namespace

TEST_CASE("AggState dyn: per-batch name discovery unions into each group") {
    DynSample s;
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    // Two batches over the same groups discover disjoint arg names (x then y);
    // each group's dyn set is the union, and the finalized columns are sorted.
    dftu_utils_test::ok(agg_accumulate(
        *st, s.keys, {}, dstd::Vector<AggDynInput>{{"x", &s.sx}}));
    dftu_utils_test::ok(agg_accumulate(
        *st, s.keys, {}, dstd::Vector<AggDynInput>{{"y", &s.sy}}));
    DataFrame r = sorted_frame(*st, "k");

    REQUIRE(r.num_rows() == 2);
    const dstd::Vector<dstd::String> expect{
        "k", "n", "sum_x", "mean_x", "count_x", "sum_y", "mean_y", "count_y"};
    REQUIRE(dstd::to_strings(r.names) == expect);
    // Sum/Mean over a Float64 arg stay Float64; the present-count is Int64.
    CHECK(r.column("sum_x").type() == TypeId::Float64);
    CHECK(r.column("count_x").type() == TypeId::Int64);

    // group k=0 has x={1,2}, y={10,20}; k=1 has x={3,4}, y={30,40}.
    CHECK(r.column("sum_x").data<double>()[0] == doctest::Approx(3.0));
    CHECK(r.column("mean_x").data<double>()[0] == doctest::Approx(1.5));
    CHECK(r.column("count_x").data<std::int64_t>()[0] == 2);
    CHECK(r.column("sum_y").data<double>()[1] == doctest::Approx(70.0));
    CHECK(r.column("count_y").data<std::int64_t>()[1] == 2);
}

TEST_CASE("AggState dyn: an Int64 arg keeps a stable exact Int64 sum column") {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> z{5, 7, 11, 13};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sz = Series::flat_i64(z.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}},
                                 {{AggOp::Sum, 0.0, "sum_"}});
    dftu_utils_test::ok(
        agg_accumulate(*st, keys, {}, dstd::Vector<AggDynInput>{{"z", &sz}}));
    DataFrame r = sorted_frame(*st, "k");
    CHECK(r.column("sum_z").type() == TypeId::Int64);
    CHECK(r.column("sum_z").data<std::int64_t>()[0] == 12);
    CHECK(r.column("sum_z").data<std::int64_t>()[1] == 24);
}

TEST_CASE(
    "AggState dyn: an arg beside a Float64 arg that overflows keeps its sum") {
    // The two parts of a wide fold split only the Float64 arg; the Float32 and
    // Int64 args beside it are in both parts as they are, and keep their own
    // sum.
    constexpr std::int64_t n = 100;
    dstd::Vector<std::int64_t> k(n, 0);
    dstd::Vector<double> a(n, 0.0);
    a[0] = 1e308;
    a[1] = 1e308;
    a[2] = -1e308;
    a[3] = -1e308;
    a[4] = 1.0;
    dstd::Vector<float> b(n, 1.0f);
    dstd::Vector<std::int64_t> c(n, 3);
    Series sk = Series::flat_i64(k.data(), n);
    Series sa = Series::flat_f64(a.data(), n);
    Series sb = Series::flat(TypeId::Float32, b.data(), n);
    Series sc = Series::flat_i64(c.data(), n);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate_exact(
        *st, keys, {},
        dstd::Vector<AggDynInput>{{"a", &sa}, {"b", &sb}, {"c", &sc}}, n));
    DataFrame r = sorted_frame(*st, "k");
    REQUIRE(r.num_rows() == 1);
    CHECK(std::fabs(r.column("sum_a").data<double>()[0] - 1.0) <= 1e296);
    CHECK(r.column("sum_b").data<double>()[0] == 100.0);
    CHECK(r.column("mean_b").data<double>()[0] == 1.0);
    CHECK(r.column("sum_c").data<std::int64_t>()[0] == 300);
    CHECK(r.column("mean_c").data<double>()[0] == 3.0);
}

TEST_CASE("AggState dyn: merge unions disjoint and overlapping names") {
    DynSample s;
    // State A sees x and y; state B sees y and w, in the same groups.
    dstd::Vector<double> w{100, 200, 300, 400};
    Series sw = Series::flat_f64(w.data(), 4);
    auto a = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate(
        *a, s.keys, {}, dstd::Vector<AggDynInput>{{"x", &s.sx}, {"y", &s.sy}}));
    auto b = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(agg_accumulate(
        *b, s.keys, {}, dstd::Vector<AggDynInput>{{"y", &s.sy}, {"w", &sw}}));
    dftu_utils_test::ok(dataframe::agg_merge(*a, *b));
    DataFrame r = sorted_frame(*a, "k");

    // Union of names: w, x, y (sorted). y was seen in both, so its count is the
    // sum of both contributions.
    CHECK(r.column_index("sum_w") >= 0);
    CHECK(r.column_index("sum_x") >= 0);
    CHECK(r.column("count_y").data<std::int64_t>()[0] == 4);  // 2 from each
    CHECK(r.column("sum_y").data<double>()[0] ==
          doctest::Approx(60.0));                             // 30+30
    // x only in A, so its group-0 count is the single contribution.
    CHECK(r.column("count_x").data<std::int64_t>()[0] == 2);
    // w only in B.
    CHECK(r.column("sum_w").data<double>()[0] == doctest::Approx(300.0));
}

TEST_CASE("AggState dyn: serialize/deserialize round-trips the side-table") {
    DynSample s;
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}}, dyn_specs());
    dftu_utils_test::ok(
        agg_accumulate(*st, s.keys, {},
                       dstd::Vector<AggDynInput>{{"x", &s.sx}, {"y", &s.sy}}));
    DataFrame want = sorted_frame(*st, "k");

    dstd::String blob = dftu_utils_test::ok(dataframe::agg_serialize(*st));
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
    DataFrame got = dftu_utils_test::ok(dataframe::agg_finalize(*back, "k"));

    REQUIRE(got.names == want.names);
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::int64_t r = 0; r < got.num_rows(); ++r) {
        CHECK(got.column("sum_x").data<double>()[r] ==
              doctest::Approx(want.column("sum_x").data<double>()[r]));
        CHECK(got.column("count_y").data<std::int64_t>()[r] ==
              want.column("count_y").data<std::int64_t>()[r]);
    }
}

TEST_CASE("agg_deserialize refuses a corrupt zero-only sketch") {
    const std::int64_t zero = 0;
    const auto k = Series::flat_i64(&zero, 1);
    const Series* col[] = {&k};
    auto st = dftu_utils_test::ok(
        group_agg_state(col, col, {AggSpec{AggOp::Pct, 0, "q", 0.5}}));
    auto blob = dftu_utils_test::ok(agg_serialize(*st));
    REQUIRE(agg_deserialize(blob));
    DDSketch s;
    s.add(0);
    const auto bytes = s.serialize();
    const auto at =
        blob.find(reinterpret_cast<const char*>(bytes.data()), 0, bytes.size());
    REQUIRE(at != dstd::String::npos);
    std::fill_n(blob.data() + at, bytes.size(), 0);
    CHECK_FALSE(agg_deserialize(blob));
}

TEST_CASE("group estimates cover signed sketch growth and spill bytes") {
    dstd::Vector<std::int64_t> keys(64, 1);
    dstd::Vector<double> values;
    for (int i = 0; i < 16; ++i) {
        const double edge = i == 0 ? 1e15 : std::ldexp(1.0, i);
        for (double x : {-edge, -1.0, 1.0, edge}) values.push_back(x);
    }
    const Series k = Series::flat_i64(keys.data(), 64);
    const Series v = Series::flat_f64(values.data(), 64);
    const Series* key[] = {&k};
    const Series* value[] = {&v};
    const AggDynInput dyn[] = {{"x", &v}};
    auto state =
        agg_new({AggSpec{AggOp::Pct, 0, "q", 0.5}}, {{AggOp::Pct, 0.5, "q_"}});
    dftu_utils_test::ok(agg_accumulate(*state, key, value, dyn, 0, 4));
    const auto live = agg_approx_bytes(*state);
    const auto growth = agg_sketch_growth_bytes(*state);
    const auto blob = dftu_utils_test::ok(agg_serialize(*state, true));
    CHECK(blob.size() <= live + agg_sketch_spill_bytes(*state, 0));
    auto back = dftu_utils_test::ok(agg_deserialize(blob, true));
    dftu_utils_test::ok(agg_accumulate(*state, key, value, dyn, 4, 64));
    const auto grown = agg_approx_bytes(*state);
    CHECK(grown > live);
    CHECK(grown <= live + growth);
    CHECK(agg_sketch_growth_bytes(*state) < growth);
    const auto dense = dftu_utils_test::ok(agg_finalize(*state, "k"));
    const auto sparse = dftu_utils_test::ok(agg_finalize(*back, "k"));
    for (const auto name : {"q", "q_x"}) {
        CHECK(std::abs(dense.column(name).data<double>()[0] + 1) <= 0.01);
        CHECK(dense.column(name).data<double>()[0] ==
              sparse.column(name).data<double>()[0]);
    }
}

TEST_CASE("AggState dyn: a Pct reduction round-trips its per-name sketch") {
    dstd::Vector<std::int64_t> k(1000, 0);
    dstd::Vector<double> x(1000);
    for (std::int64_t i = 0; i < 1000; ++i)
        x[static_cast<std::size_t>(i)] = static_cast<double>(i);
    Series sk = Series::flat_i64(k.data(), 1000);
    Series sx = Series::flat_f64(x.data(), 1000);
    dstd::Vector<const Series*> keys{&sk};
    auto st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}},
                                 {{AggOp::Pct, 0.9, "p90_"}});
    dftu_utils_test::ok(
        agg_accumulate(*st, keys, {}, dstd::Vector<AggDynInput>{{"x", &sx}}));
    DataFrame direct = dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
    const double q = direct.column("p90_x").data<double>()[0];
    CHECK(q == doctest::Approx(900.0).epsilon(0.02));

    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st))));
    DataFrame r = dftu_utils_test::ok(dataframe::agg_finalize(*back, "k"));
    CHECK(r.column("p90_x").data<double>()[0] == doctest::Approx(q));
}

TEST_CASE("splitting groups into zero parts ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    (void)dataframe::agg_split_groups(*st, 0, 0);
}

TEST_CASE("splitting groups into zero parts is fatal") {
    auto result =
        fresh_process::run("splitting groups into zero parts ends the process");
    CHECK(result.aborted_with("agg_split_groups: parts must be > 0"));
}

TEST_CASE("splitting groups yields the requested part count") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    CHECK(dataframe::agg_split_groups(*st, 3, 0).size() == 3);
}

TEST_CASE("a blob read in the other format is an error, not misread bytes") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
    auto compact_as_full = dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st, true)), false);
    REQUIRE_FALSE(compact_as_full.has_value());
    CHECK(common::errorcode_of(compact_as_full.error()) ==
          common::ErrorCode::Parse);
    auto full_as_compact = dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st)), true);
    REQUIRE_FALSE(full_as_compact.has_value());
    CHECK(common::errorcode_of(full_as_compact.error()) ==
          common::ErrorCode::Parse);
}

TEST_CASE("a truncated or corrupt blob is an invalid argument") {
    Sample s(64);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
    for (const bool compact : {false, true}) {
        const dstd::String blob =
            dftu_utils_test::ok(dataframe::agg_serialize(*st, compact));
        for (const std::size_t keep : {std::size_t{4}, std::size_t{7},
                                       blob.size() / 2, blob.size() - 1}) {
            auto cut = dataframe::agg_deserialize(
                dstd::String(blob.data(), keep), compact);
            REQUIRE_FALSE(cut.has_value());
            CHECK(common::errorcode_of(cut.error()) ==
                  common::ErrorCode::InvalidArgument);
        }
        CHECK(dataframe::agg_deserialize(blob, compact).has_value());
    }
}

TEST_CASE("a blob of count and sum holds no bytes for other ops' fields") {
    Sample s(64);
    auto st = dftu_utils_test::ok(dataframe::group_agg_state(
        s.keys1, s.values,
        {AggSpec{AggOp::Sum, 0, "sum"}, AggSpec{AggOp::Count, -1, "cnt"}}));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
    // The raw texts, first/last, arg and bitwise parts add none of their
    // fields here; a byte any of them adds shows as a larger blob.
    CHECK(dftu_utils_test::ok(dataframe::agg_serialize(*st)).size() == 365);
    CHECK(dftu_utils_test::ok(dataframe::agg_serialize(*st, true)).size() ==
          229);
}

TEST_CASE(
    "compact serialization round-trips like the full one, in fewer bytes") {
    Sample s(4096);
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys1, s.values, mixed_specs()));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
    const dstd::String full =
        dftu_utils_test::ok(dataframe::agg_serialize(*st));
    const dstd::String compact =
        dftu_utils_test::ok(dataframe::agg_serialize(*st, true));
    CHECK(compact.size() < full.size());

    DataFrame a = dftu_utils_test::ok(dataframe::agg_finalize(
        *dftu_utils_test::ok(dataframe::agg_deserialize(full)), "k1"));
    DataFrame b = dftu_utils_test::ok(dataframe::agg_finalize(
        *dftu_utils_test::ok(dataframe::agg_deserialize(compact, true)), "k1"));
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    check_mixed_match(a, b, Cmp::Real);
}

TEST_CASE("agg_regroup over serialize/deserialize round-trip is exact") {
    Sample s(3000);
    auto fine = dftu_utils_test::ok(
        dataframe::group_agg_state(s.keys2, s.values, mixed_specs()));
    // Persist each group as a single-group blob, then rebuild one merged state
    // (the rollup read path), and coarsen that.
    auto rebuilt = dataframe::agg_new(mixed_specs());
    const std::int64_t ng = dataframe::agg_group_count(*fine);
    for (std::int64_t g = 0; g < ng; ++g) {
        dstd::String blob = dftu_utils_test::ok(dataframe::agg_serialize(
            *dftu_utils_test::ok(dataframe::agg_extract_group(*fine, g))));
        auto one = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
        dftu_utils_test::ok(dataframe::agg_merge(*rebuilt, *one));
    }
    DataFrame got = coarsened_to_k1(*rebuilt);
    DataFrame want = direct_by_k1(s);

    REQUIRE(got.num_rows() == want.num_rows());
    check_columns_match(
        got, want,
        {{"sum", Cmp::Int}, {"p50", Cmp::Near}, {"tags", Cmp::Text}});
}

namespace {

// The dyn side-table has two cell layouts, the light record (taken when the
// first batch carries the dynamics) and the full FieldStat per cell (taken when
// the state holds the group already). Every reduction must answer the same from
// either.
void accumulate_dyn(dataframe::AggState& st, dstd::Vector<const Series*> keys,
                    dstd::Vector<AggDynInput> inputs) {
    dftu_utils_test::ok(agg_accumulate(st, keys, {}, inputs));
}

dataframe::AggStatePtr dyn_light_state(dstd::Vector<AggDynSpec> specs,
                                       dstd::Vector<const Series*> keys,
                                       dstd::Vector<AggDynInput> inputs) {
    auto st = dataframe::agg_new({}, specs);
    accumulate_dyn(*st, keys, inputs);
    return st;
}

dataframe::AggStatePtr dyn_full_state(dstd::Vector<AggDynSpec> specs,
                                      dstd::Vector<const Series*> keys,
                                      dstd::Vector<AggDynInput> inputs) {
    // The same batches regrouped into a fresh state, whose cells are FieldStats
    // unpacked from the light ones.
    auto st = dyn_light_state(specs, keys, inputs);
    return dftu_utils_test::ok(dataframe::agg_regroup(
        *st, dftu_utils_test::span_of<std::int32_t>({0})));
}

// Every column, bit for bit. The two layouts must not differ in one bit.
void check_same_columns(const DataFrame& a, const DataFrame& b) {
    REQUIRE(a.names == b.names);
    REQUIRE(a.num_rows() == b.num_rows());
    for (const dstd::SharedString& name : a.names) {
        const Series ca = a.column(name);
        const Series cb = b.column(name);
        REQUIRE(ca.type() == cb.type());
        for (std::int64_t r = 0; r < a.num_rows(); ++r) {
            const bool null_a = ca.is_null(r);
            CHECK(null_a == cb.is_null(r));
            if (null_a) continue;
            if (ca.type() == TypeId::Int64) {
                CHECK(ca.data<std::int64_t>()[r] == cb.data<std::int64_t>()[r]);
            } else if (ca.type() == TypeId::Float64) {
                CHECK(std::bit_cast<std::uint64_t>(ca.data<double>()[r]) ==
                      std::bit_cast<std::uint64_t>(cb.data<double>()[r]));
            } else {
                CHECK(dstd::String(ca.string_at(r)) ==
                      dstd::String(cb.string_at(r)));
            }
        }
    }
}

void check_same_dyn(dstd::Vector<AggDynSpec> specs,
                    dstd::Vector<const Series*> keys,
                    dstd::Vector<AggDynInput> inputs) {
    auto light = dyn_light_state(specs, keys, inputs);
    auto full = dyn_full_state(specs, keys, inputs);
    dftu_utils_test::ok(dataframe::agg_sort_groups(*light));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*full));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(*light, "k")),
        dftu_utils_test::ok(dataframe::agg_finalize(*full, "k")));
}

// k = {0,0,0,0,1,1,2,2}, a: Int64 with rows 1 and 4 null, b: Float64 with row
// 7 null, so one group holds four values of each and the higher moments are not
// all zero. Every dyn reduction reads both.
struct DynData {
    dstd::Vector<std::int64_t> k{0, 0, 0, 0, 1, 1, 2, 2};
    dstd::Vector<std::int64_t> a{5, -3, 7, 11, 13, 17, 19, 23};
    dstd::Vector<double> b{1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5};
    std::uint8_t a_ok[1] = {0xED};  // rows 1 and 4 null
    std::uint8_t b_ok[1] = {0x7F};  // row 7 null
    Series sk = Series::flat_i64(k.data(), 8);
    Series sa = Series::flat_i64(a.data(), 8, a_ok);
    Series sb = Series::flat_f64(b.data(), 8, b_ok);
    dstd::Vector<const Series*> keys{&sk};
};

}  // namespace

TEST_CASE("AggState dyn: the light cells finalize like the full ones") {
    DynData d;
    check_same_dyn({{AggOp::Sum, 0.0, "sum_"}, {AggOp::Count, 0.0, "n_"}},
                   d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    check_same_dyn({{AggOp::Mean, 0.0, "mean_"},
                    {AggOp::Min, 0.0, "min_"},
                    {AggOp::Max, 0.0, "max_"},
                    {AggOp::Std, 0.0, "std_"},
                    {AggOp::Var, 0.0, "var_"}},
                   d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    // Pct answers from its sketch, which the light record does not touch.
    check_same_dyn({{AggOp::Pct, 0.9, "p90_"}}, d.keys,
                   {{"a", &d.sa}, {"b", &d.sb}});

    // The values themselves. Group 0 is a = {5, null, 7, 11} (three present,
    // sum 23) and b = {1.5, 2.5, 3.5, 4.5}.
    auto st =
        dyn_light_state({{AggOp::Sum, 0.0, "sum_"}, {AggOp::Count, 0.0, "n_"}},
                        d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    DataFrame r = sorted_frame(*st, "k");
    CHECK(r.column("sum_a").type() == TypeId::Int64);
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == 23);
    CHECK(r.column("sum_a").data<std::int64_t>()[1] == 17);
    CHECK(r.column("sum_a").data<std::int64_t>()[2] == 42);
    CHECK(r.column("n_a").data<std::int64_t>()[0] == 3);
    CHECK(r.column("n_a").data<std::int64_t>()[1] == 1);
    CHECK(r.column("n_a").data<std::int64_t>()[2] == 2);
    CHECK(r.column("sum_b").data<double>()[0] == doctest::Approx(12.0));
    CHECK(r.column("n_b").data<std::int64_t>()[0] == 4);
    CHECK(r.column("sum_b").data<double>()[1] == doctest::Approx(12.0));
    CHECK(r.column("n_b").data<std::int64_t>()[1] == 2);
    CHECK(r.column("sum_b").data<double>()[2] == doctest::Approx(7.5));
    CHECK(r.column("n_b").data<std::int64_t>()[2] == 1);
}

TEST_CASE("AggState dyn: an Int64 sum stays exact through the light cells") {
    // Above 2^53 the double route and the exact one part company, and the exact
    // sum overflows, which the light record must report like a FieldStat does.
    const std::int64_t big = std::numeric_limits<std::int64_t>::max();
    dstd::Vector<std::int64_t> k{0, 0, 0, 1, 1, 1};
    dstd::Vector<std::int64_t> a{big - 4, 4, 0, big, big, 1};
    Series sk = Series::flat_i64(k.data(), 6);
    Series sa = Series::flat_i64(a.data(), 6);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynInput> in{{"a", &sa}};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Mean, 0.0, "mean_"}};
    check_same_dyn(specs, keys, in);

    auto st = dyn_light_state(specs, keys, in);
    DataFrame r = sorted_frame(*st, "k");
    // Group 0 sums to big exactly. Group 1 wraps, so its sum column is null.
    CHECK(!r.column("sum_a").is_null(0));
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == big);
    CHECK(r.column("sum_a").is_null(1));
}

TEST_CASE("AggState dyn: a name fed two domains keeps the full cells") {
    // The light words are read in a name's first domain, so a later batch in
    // another one settles the side-table into full cells. The sum stays the
    // exact Int64 one either way.
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> ai{1, 2, 3, 4};
    dstd::Vector<double> af{10.5, 20.5, 30.5, 40.5};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sa = Series::flat_i64(ai.data(), 4);
    Series sf = Series::flat_f64(af.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Count, 0.0, "n_"}};

    auto light = dataframe::agg_new({}, specs);
    accumulate_dyn(*light, keys, {{"a", &sa}});
    accumulate_dyn(*light, keys, {{"a", &sf}});
    auto full = dataframe::agg_new({}, specs);
    dftu_utils_test::ok(agg_accumulate(*full, keys, {}));
    accumulate_dyn(*full, keys, {{"a", &sa}});
    accumulate_dyn(*full, keys, {{"a", &sf}});
    dftu_utils_test::ok(dataframe::agg_sort_groups(*light));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*full));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(*light, "k")),
        dftu_utils_test::ok(dataframe::agg_finalize(*full, "k")));

    DataFrame r = dftu_utils_test::ok(dataframe::agg_finalize(*light, "k"));
    // Every row of both batches counts, and the exact sum is the Int64 batch's.
    CHECK(r.column("n_a").data<std::int64_t>()[0] == 4);
    CHECK(r.column("sum_a").data<std::int64_t>()[0] == 3);
    CHECK(r.column("sum_a").data<std::int64_t>()[1] == 7);
}

TEST_CASE("AggState dyn: merge unions names through both layouts") {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::int64_t> a{1, 2, 3, 4};
    dstd::Vector<double> b{10.0, 20.0, 30.0, 40.0};
    Series sk = Series::flat_i64(k.data(), 4);
    Series sa = Series::flat_i64(a.data(), 4);
    Series sb = Series::flat_f64(b.data(), 4);
    dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Count, 0.0, "n_"}};

    // Two batches, one naming a only and one naming a and b. Folding them into
    // one state is the merge's answer. a is in both, so it counts twice.
    auto ref = dataframe::agg_new({}, specs);
    accumulate_dyn(*ref, keys, {{"a", &sa}});
    accumulate_dyn(*ref, keys, {{"a", &sa}, {"b", &sb}});
    dftu_utils_test::ok(dataframe::agg_sort_groups(*ref));
    const DataFrame w = dftu_utils_test::ok(dataframe::agg_finalize(*ref, "k"));
    CHECK(w.column("n_a").data<std::int64_t>()[0] == 4);
    CHECK(w.column("sum_a").data<std::int64_t>()[0] == 6);

    auto merged_light = dyn_light_state(specs, keys, {{"a", &sa}});
    auto other = dyn_light_state(specs, keys, {{"a", &sa}, {"b", &sb}});
    dftu_utils_test::ok(dataframe::agg_merge(*merged_light, *other));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*merged_light));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(*merged_light, "k")), w);

    auto into_full = dyn_full_state(specs, keys, {{"a", &sa}});
    dftu_utils_test::ok(dataframe::agg_merge(*into_full, *other));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*into_full));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(*into_full, "k")), w);

    // A full other, one pass of both names, into a fresh destination. The same
    // batches folded once into one state.
    auto one_pass = dataframe::agg_new({}, specs);
    accumulate_dyn(*one_pass, keys, {{"a", &sa}, {"b", &sb}});
    dftu_utils_test::ok(dataframe::agg_sort_groups(*one_pass));
    const DataFrame w1 =
        dftu_utils_test::ok(dataframe::agg_finalize(*one_pass, "k"));

    auto into_light = dataframe::agg_new({}, specs);
    auto full_other = dyn_full_state(specs, keys, {{"a", &sa}, {"b", &sb}});
    dftu_utils_test::ok(dataframe::agg_merge(*into_light, *full_other));
    dftu_utils_test::ok(dataframe::agg_sort_groups(*into_light));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(*into_light, "k")), w1);
}

TEST_CASE("AggState dyn: the light cells round-trip a blob") {
    DynData d;
    const dstd::Vector<AggDynSpec> specs{{AggOp::Sum, 0.0, "sum_"},
                                         {AggOp::Mean, 0.0, "mean_"},
                                         {AggOp::Min, 0.0, "min_"},
                                         {AggOp::Max, 0.0, "max_"},
                                         {AggOp::Std, 0.0, "std_"}};
    auto st = dyn_light_state(specs, d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
    const DataFrame want =
        dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
    const dstd::String blob =
        dftu_utils_test::ok(dataframe::agg_serialize(*st));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(blob)), "k")),
        want);
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(
                dftu_utils_test::ok(dataframe::agg_serialize(*st, true)),
                true)),
            "k")),
        want);

    // A blob written while the cells were full reads back as full cells and
    // still agrees, and its tag is not the light one.
    auto full = dyn_full_state(specs, d.keys, {{"a", &d.sa}, {"b", &d.sb}});
    dftu_utils_test::ok(dataframe::agg_sort_groups(*full));
    const dstd::String fblob =
        dftu_utils_test::ok(dataframe::agg_serialize(*full));
    check_same_columns(
        dftu_utils_test::ok(dataframe::agg_finalize(
            *dftu_utils_test::ok(dataframe::agg_deserialize(fblob)), "k")),
        want);
}

TEST_CASE("a dyn blob with a contradicting header or cell order is refused") {
    const auto refused = [](dstd::StringView blob) {
        auto back = dataframe::agg_deserialize(blob);
        REQUIRE_FALSE(back.has_value());
        CHECK(common::errorcode_of(back.error()) ==
              common::ErrorCode::InvalidArgument);
    };
    DynData d;
    SUBCASE("a light stride that the mask does not give") {
        auto st = dyn_light_state({{AggOp::Sum, 0.0, "sum_"}}, d.keys,
                                  {{"a", &d.sa}, {"b", &d.sb}});
        dstd::String blob = dftu_utils_test::ok(dataframe::agg_serialize(*st));
        const std::size_t tag = blob.find("DFTE");
        REQUIRE(tag != dstd::String::npos);
        // Tag, name count, two names of one letter, mask, stride.
        const std::size_t stride = tag + 4 + 4 + 2 * (8 + 1 + 1) + 1;
        blob[stride] = static_cast<char>(blob[stride] + 1);
        refused(blob);
    }
    SUBCASE("two sketch cells of one name") {
        auto st = dyn_light_state({{AggOp::Pct, 0.5, "p_"}}, d.keys,
                                  {{"a", &d.sa}, {"b", &d.sb}});
        dstd::String blob = dftu_utils_test::ok(dataframe::agg_serialize(*st));
        // A group's sketch cells: a count of 2, then (id, length, bytes).
        const auto u32 = [&](std::size_t p) {
            std::uint32_t v = 0;
            std::memcpy(&v, blob.data() + p, sizeof(v));
            return v;
        };
        std::size_t second = 0;
        for (std::size_t p = 0; second == 0 && p + 16 < blob.size(); ++p) {
            if (u32(p) != 2 || u32(p + 4) != 0 || u32(p + 8) != 0) continue;
            const std::size_t next = p + 16 + u32(p + 12);
            if (next + 4 <= blob.size() && u32(next) == 1) second = next;
        }
        REQUIRE(second != 0);
        blob[second] = 0;
        refused(blob);
    }
}

TEST_CASE("AggState dyn: an op the dyn path cannot compute is refused") {
    auto bad = dataframe::agg_new(
        {}, {dataframe::AggDynSpec{dataframe::AggOp::CountValid, 0.0, "cv_"}});
    auto refused = dataframe::agg_accumulate(
        *bad, dstd::Vector<const Series*>{}, dstd::Vector<const Series*>{},
        dstd::Vector<dataframe::AggDynInput>{}, 0, 0);
    REQUIRE_FALSE(refused.has_value());
    CHECK(common::errorcode_of(refused.error()) ==
          common::ErrorCode::InvalidArgument);
    auto good = dataframe::agg_new(
        {}, {dataframe::AggDynSpec{dataframe::AggOp::Mean, 0.0, "mean_"}});
    dftu_utils_test::ok(dataframe::agg_accumulate(
        *good, dstd::Vector<const Series*>{}, dstd::Vector<const Series*>{},
        dstd::Vector<dataframe::AggDynInput>{}, 0, 0));
}

TEST_CASE("seeding an op with no seed form ends the process" *
          doctest::skip()) {
    fresh_process::announce_abort();
    auto st = dataframe::agg_new({AggSpec{AggOp::First, 0, "first"}});
    dftu_utils_test::ok(dataframe::agg_seed_group(
        *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 1, {}));
}

TEST_CASE("seeding an op with no seed form is fatal") {
    auto result =
        fresh_process::run("seeding an op with no seed form ends the process");
    CHECK(result.aborted_with("has no FieldStat/sketch seed representation"));
}

// A packed Sum accumulation of keys {1, 2} and the two values `v` of `t`,
// in a process that expects to abort.
template <class T>
void packed_sum_of_two(TypeId t, const T* v) {
    fresh_process::announce_abort();
    const std::int64_t k[2] = {1, 2};
    const Series key = Series::flat_i64(k, 2);
    const Series val = Series::flat(t, v, 2);
    auto st = dataframe::agg_new({AggSpec{AggOp::Sum, 0, "sum"}});
    dataframe::AggPacked shape;
    dataframe::AggPages pages;
    dftu_utils_test::ok(dataframe::agg_accumulate_packed(
        *st,
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&key}),
        dftu_utils_test::span_of<const dftracer::utils::dataframe::Series*>(
            {&val}),
        shape, pages));
}

TEST_CASE("packed accumulation of a shape that does not pack ends the process" *
          doctest::skip()) {
    // 3.0 and 4.0 as Float16.
    const std::uint16_t v[2] = {0x4200, 0x4400};
    packed_sum_of_two(TypeId::Float16, v);
}

TEST_CASE("packed accumulation of a shape that does not pack is fatal") {
    auto result = fresh_process::run(
        "packed accumulation of a shape that does not pack ends the process");
    CHECK(result.aborted_with("not a packable shape"));
}

TEST_CASE("packed accumulation of a float sum ends the process" *
          doctest::skip()) {
    const double v[2] = {3.0, 4.0};
    packed_sum_of_two(TypeId::Float64, v);
}

TEST_CASE("packed accumulation of a float sum is fatal") {
    auto result = fresh_process::run(
        "packed accumulation of a float sum ends the process");
    CHECK(result.aborted_with("a float sum is order bound"));
}

TEST_CASE("a text aggregate refuses a nested column, but not for no rows") {
    const std::int64_t k[2] = {1, 1};
    const std::int64_t by[2] = {5, 6};
    const std::int64_t leaf[2] = {7, 8};
    const Series key = Series::flat_i64(k, 2);
    const Series byc = Series::flat_i64(by, 2);
    const Series nested = Series::list(dstd::Vector<std::int32_t>{0, 1, 2},
                                       Series::flat_i64(leaf, 2));
    AggSpec distinct{AggOp::Distinct, 0, "d"};
    distinct.param = 8.0;
    AggSpec argmax{AggOp::ArgMax, 0, "m"};
    argmax.by_col = 1;
    for (const AggSpec& spec : {distinct, argmax}) {
        const dstd::Vector<const Series*> values{&nested, &byc};
        auto st = dataframe::agg_new({spec});
        auto refused = dataframe::agg_accumulate(*st, key, values, 0, 2);
        REQUIRE_FALSE(refused.has_value());
        CHECK(common::errorcode_of(refused.error()) ==
              common::ErrorCode::InvalidArgument);
        auto empty = dataframe::agg_new({spec});
        CHECK(dataframe::agg_accumulate(*empty, key, values, 0, 0).has_value());
    }
}

namespace {

struct TemporalCase {
    const char* name;
    Series column;
};

dstd::Vector<TemporalCase> temporal_cases() {
    dstd::Vector<TemporalCase> cases;
    cases.push_back(
        {"ts_s", make_timestamp(
                     dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                     TimeUnit::Second, "")});
    cases.push_back(
        {"ts_ms_utc", make_timestamp(dftu_utils_test::span_of<std::int64_t>(
                                         {10, 20, 30, 40}),
                                     TimeUnit::Milli, "UTC")});
    cases.push_back(
        {"ts_ns_zone", make_timestamp(dftu_utils_test::span_of<std::int64_t>(
                                          {10, 20, 30, 40}),
                                      TimeUnit::Nano, "America/Chicago")});
    cases.push_back(
        {"date32", make_date32(dftu_utils_test::span_of<std::int32_t>(
                       {10, 20, 30, 40}))});
    cases.push_back(
        {"date64", make_date64(dftu_utils_test::span_of<std::int64_t>(
                       {10, 20, 30, 40}))});
    cases.push_back(
        {"time32",
         make_time32(dftu_utils_test::span_of<std::int32_t>({10, 20, 30, 40}),
                     TimeUnit::Milli)});
    cases.push_back(
        {"time64",
         make_time64(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                     TimeUnit::Micro)});
    cases.push_back(
        {"dur_ns",
         make_duration(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                       TimeUnit::Nano)});
    return cases;
}

}  // namespace

TEST_CASE(
    "a min/max/first/last aggregate keeps the temporal type of its column") {
    dstd::Vector<std::int64_t> k{0, 1, 0, 1};
    Series key = Series::flat_i64(k.data(), 4);
    const AggOp ops[] = {AggOp::Min, AggOp::Max, AggOp::First, AggOp::Last};
    for (const TemporalCase& c : temporal_cases()) {
        CAPTURE(c.name);
        for (const AggOp op : ops) {
            dstd::Vector<AggSpec> specs{AggSpec{op, 0, "v"}};
            dstd::Vector<const Series*> keys{&key};
            dstd::Vector<const Series*> values{&c.column};
            DataFrame out = dftu_utils_test::ok(dataframe::group_agg(
                keys, values, specs, dstd::Vector<dstd::String>{"k"}));
            CHECK(out.column("v").data_type() == c.column.data_type());
            CHECK(out.column("v").data_type() ==
                  agg_output_type(op, c.column.data_type()));
        }
    }
}

TEST_CASE("a temporal aggregate holds the right values and survives the wire") {
    dstd::Vector<std::int64_t> k{0, 1, 0, 1};
    Series key = Series::flat_i64(k.data(), 4);
    Series ts =
        make_timestamp(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                       TimeUnit::Milli, "UTC");
    Series dur =
        make_duration(dftu_utils_test::span_of<std::int64_t>({10, 20, 30, 40}),
                      TimeUnit::Nano);
    dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Max, 0, "max_ts"}, AggSpec{AggOp::Mean, 0, "mean_ts"},
        AggSpec{AggOp::Sum, 1, "sum_dur"}, AggSpec{AggOp::Count, -1, "n"}};
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&ts, &dur};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st))));
    for (const AggState* state : {st.get(), back.get()}) {
        DataFrame out =
            dftu_utils_test::ok(dataframe::agg_finalize(*state, "k"));
        REQUIRE(out.num_rows() == 2);
        CHECK(out.column("max_ts").data_type() == ts.data_type());
        CHECK(out.column("mean_ts").data_type() == ts.data_type());
        CHECK(out.column("sum_dur").data_type() == dur.data_type());
        CHECK(out.column("n").data_type() == scalar(TypeId::Int64));
        const std::int64_t g0 =
            out.column("k").data<std::int64_t>()[0] == 0 ? 0 : 1;
        CHECK(out.column("max_ts").data<std::int64_t>()[g0] == 30);
        CHECK(out.column("mean_ts").data<std::int64_t>()[g0] == 20);
        CHECK(out.column("sum_dur").data<std::int64_t>()[g0] == 40);
        CHECK(out.column("max_ts").data<std::int64_t>()[1 - g0] == 40);
    }
}

TEST_CASE("agg_output_type is one rule for every operation") {
    const DataType ts = timestamp(TimeUnit::Nano, "UTC");
    const DataType dur = duration_of(TimeUnit::Milli);
    const DataType i64 = scalar(TypeId::Int64);
    CHECK(agg_output_type(AggOp::Max, ts) == ts);
    CHECK(agg_output_type(AggOp::Min, scalar(TypeId::Date32)) ==
          scalar(TypeId::Date32));
    CHECK(agg_output_type(AggOp::Sum, dur) == dur);
    CHECK(agg_output_type(AggOp::Sum, ts) == i64);
    CHECK(agg_output_type(AggOp::Mean, ts) == ts);
    CHECK(agg_output_type(AggOp::Mean, dur) == dur);
    CHECK(agg_output_type(AggOp::Mean, scalar(TypeId::Date32)) ==
          scalar(TypeId::Float64));
    CHECK(agg_output_type(AggOp::Std, dur) == scalar(TypeId::Float64));
    CHECK(agg_output_type(AggOp::Count, ts) == i64);
    CHECK(agg_output_type(AggOp::CountValid, ts) == i64);
    CHECK(agg_output_type(AggOp::Max, i64) == i64);
}

namespace {

// Group 0 holds the rows 0 and 1 (present), group 1 the rows 2 and 3 (null).
struct NullGroupColumns {
    dstd::Vector<std::int64_t> k{0, 0, 1, 1};
    dstd::Vector<std::uint8_t> bits{0x03};
    Series key = Series::flat_i64(k.data(), 4);
    Series i64, f64, u64, text, ts, d32, dur;

    NullGroupColumns() {
        dstd::Vector<std::int64_t> i{5, 7, 0, 0};
        dstd::Vector<double> f{1.5, 2.5, 0.0, 0.0};
        dstd::Vector<std::uint64_t> u{5, 9, 0, 0};
        i64 = Series::flat_i64(i.data(), 4, bits.data());
        f64 = Series::flat_f64(f.data(), 4, bits.data());
        u64 = Series::flat(TypeId::Uint64, u.data(), 4, bits.data());
        dstd::Vector<dstd::StringView> t{"p", "q", "", ""};
        text = Series::strings(dstd::Span<const dstd::StringView>(t.data(), 4),
                               bits.data());
        ts = make_timestamp(
            dftu_utils_test::span_of<std::int64_t>({10, 20, 0, 0}),
            TimeUnit::Nano, "UTC");
        set_validity(ts.handle(), bits.data(), 4);
        d32 =
            make_date32(dftu_utils_test::span_of<std::int32_t>({10, 20, 0, 0}));
        set_validity(d32.handle(), bits.data(), 4);
        dur = make_duration(
            dftu_utils_test::span_of<std::int64_t>({10, 20, 0, 0}),
            TimeUnit::Milli);
        set_validity(dur.handle(), bits.data(), 4);
    }

    dstd::Vector<const Series*> values() const {
        return {&i64, &f64, &u64, &text, &ts, &d32, &dur};
    }
};

dstd::Vector<AggSpec> null_group_specs() {
    dstd::Vector<AggSpec> specs;
    const char* names[] = {"i", "f", "u", "s", "ts", "d32", "dur"};
    const AggOp ops[] = {AggOp::First, AggOp::Last, AggOp::Min, AggOp::Max,
                         AggOp::Mean};
    const char* op_names[] = {"first", "last", "min", "max", "mean"};
    for (std::int32_t c = 0; c < 7; ++c)
        for (int o = 0; o < 5; ++o) {
            // String and Date columns take no moment or extremum.
            if ((c == 3 && o >= 2) || (c == 5 && o == 4)) continue;
            specs.push_back(
                AggSpec{ops[o], c, dstd::fmt<"{}_{}">(op_names[o], names[c])});
        }
    specs.push_back(AggSpec{AggOp::Sum, 0, "sum_i"});
    specs.push_back(AggSpec{AggOp::Sum, 1, "sum_f"});
    specs.push_back(AggSpec{AggOp::Sum, 6, "sum_dur"});
    specs.push_back(AggSpec{AggOp::CountValid, 0, "valid_i"});
    return specs;
}

// Every aggregate of a group that holds no value is null, but the sum (zero,
// as Polars and pandas give) and the count of present values (zero).
void check_null_group(const DataFrame& out) {
    REQUIRE(out.num_rows() == 2);
    const std::int64_t g0 =
        out.column("k").data<std::int64_t>()[0] == 0 ? 0 : 1;
    const std::int64_t g1 = 1 - g0;
    for (std::size_t c = 1; c < out.columns.size(); ++c) {
        const dstd::String name{out.names[c].view()};
        CAPTURE(name);
        const Series& col = out.columns[c];
        if (name.rfind("sum_", 0) == 0 || name == "valid_i") {
            CHECK_FALSE(col.is_null(g0));
            CHECK_FALSE(col.is_null(g1));
            continue;
        }
        CHECK_FALSE(col.is_null(g0));
        CHECK(col.is_null(g1));
    }
    CHECK(out.column("sum_i").data<std::int64_t>()[g1] == 0);
    CHECK(out.column("sum_f").data<double>()[g1] == 0.0);
    CHECK(out.column("sum_dur").data<std::int64_t>()[g1] == 0);
    CHECK(out.column("valid_i").data<std::int64_t>()[g1] == 0);
    CHECK(dstd::String(out.column("first_s").string_at(g0)) == "p");
    CHECK(dstd::String(out.column("last_s").string_at(g0)) == "q");
    CHECK(out.column("first_ts").data<std::int64_t>()[g0] == 10);
    CHECK(out.column("last_dur").data<std::int64_t>()[g0] == 20);
    CHECK(out.column("first_d32").data<std::int32_t>()[g0] == 10);
    CHECK(out.column("max_u").data<std::uint64_t>()[g0] == 9);
    CHECK(out.column("first_ts").data_type() ==
          timestamp(TimeUnit::Nano, "UTC"));
}

}  // namespace

TEST_CASE(
    "a group with no present value gives null for first, last, min, max "
    "and mean") {
    NullGroupColumns c;
    dstd::Vector<const Series*> keys{&c.key};
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(keys, c.values(), null_group_specs()));
    check_null_group(dftu_utils_test::ok(dataframe::agg_finalize(*st, "k")));
}

TEST_CASE("a null group stays null across serialize, merge and the spill cut") {
    NullGroupColumns c;
    dstd::Vector<const Series*> keys{&c.key};
    const dstd::Vector<AggSpec> specs = null_group_specs();
    auto st = dftu_utils_test::ok(
        dataframe::group_agg_state(keys, c.values(), specs));
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st))));
    check_null_group(dftu_utils_test::ok(dataframe::agg_finalize(*back, "k")));

    auto lo = dataframe::agg_new(specs);
    dftu_utils_test::ok(dataframe::agg_accumulate(*lo, keys, c.values(), 0, 2));
    auto hi = dataframe::agg_new(specs);
    dftu_utils_test::ok(dataframe::agg_accumulate(*hi, keys, c.values(), 2, 4));
    dftu_utils_test::ok(dataframe::agg_merge(*lo, *hi));
    check_null_group(dftu_utils_test::ok(dataframe::agg_finalize(*lo, "k")));

    const auto cut = dataframe::agg_split_groups(*st, 2, 0);
    dstd::Vector<AggStatePtr> pieces;
    for (const auto& part : cut)
        if (!part.empty())
            pieces.push_back(
                dftu_utils_test::ok(dataframe::agg_extract_groups(*st, part)));
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const AggStatePtr& piece : pieces) {
        auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*piece, true)), true,
            st.get()));
        dftu_utils_test::ok(dataframe::agg_merge(*whole, *wire));
    }
    check_null_group(dftu_utils_test::ok(dataframe::agg_finalize(*whole, "k")));
}

TEST_CASE("the group of no key goes along when it is cut out") {
    const AggStatePtr global = agg_new({AggSpec{AggOp::Count, -1, "n"}});
    dftu_utils_test::ok(agg_open_global_group(*global));
    const AggStatePtr into = agg_new_like(*global);
    dftu_utils_test::ok(
        agg_merge(*into, *dftu_utils_test::ok(agg_extract_group(*global, 0))));
    const DataFrame got =
        dftu_utils_test::ok(agg_finalize(*into, dstd::Vector<dstd::String>{}));
    REQUIRE(got.num_rows() == 1);
    CHECK(got.column("n").data<std::int64_t>()[0] == 0);
}

TEST_CASE("a state read back before its first row has no group of its own") {
    const Cells cells{"1", "2", "1"};
    const dstd::StringView json[] = {"1", "2", "1"};
    const std::int64_t ints[] = {1, 2, 1};
    const Series keys[] = {Series::flat_i64(ints, 3), make_string(cells),
                           make_few_used_entries(cells),
                           make_few_used_by_int64(cells),
                           Series::strings(json).as_json()};
    const Series value = Series::flat_i64(ints, 3);
    const Series no_value = value.slice(0, 0);
    dstd::Vector<AggSpec> light{AggSpec{AggOp::Count, -1, "n"},
                                AggSpec{AggOp::Sum, 0, "s"}};
    dstd::Vector<AggSpec> full = light;
    full.push_back({AggOp::SetUnion, 0, "set"});
    full.push_back({AggOp::Pct, 0, "p", 0.5});
    const auto read_back = [](const AggState& st) {
        return dftu_utils_test::ok(
            agg_deserialize(dftu_utils_test::ok(agg_serialize(st))));
    };
    const auto fold = [](AggState& st, const Series* key, const Series& v) {
        dstd::Vector<const Series*> by;
        if (key) by.push_back(key);
        const Series* const values[] = {&v};
        const AggDynInput dyn[] = {{"v", &v}};
        dftu_utils_test::ok(
            agg_accumulate_exact(st, by, values, dyn, v.length()));
    };
    const auto check_rows = [](const AggState& st) {
        const DataFrame got = dftu_utils_test::ok(agg_finalize(st, "k"));
        REQUIRE(got.num_rows() == 2);
        CHECK(got.column("n").data<std::int64_t>()[0] == 2);
        CHECK(got.column("n").data<std::int64_t>()[1] == 1);
        CHECK(got.column("s").data<std::int64_t>()[0] == 2);
        CHECK(got.column("s").data<std::int64_t>()[1] == 2);
    };
    for (const dstd::Vector<AggSpec>* specs : {&light, &full}) {
        CAPTURE(specs == &full);
        for (std::size_t k = 0; k < std::size(keys); ++k) {
            CAPTURE(k);
            const Series& key = keys[k];
            const Series no_key = key.slice(0, 0);
            const AggStatePtr fresh =
                agg_new(*specs, {{AggOp::Sum, 0.0, "d_"}});

            const AggStatePtr none = read_back(*read_back(*fresh));
            fold(*none, &no_key, no_value);
            CHECK(agg_group_count(*none) == 0);
            CHECK(dftu_utils_test::ok(agg_finalize(*none, "k")).num_rows() ==
                  0);
            fold(*none, &key, value);
            check_rows(*none);

            const AggStatePtr first = read_back(*fresh);
            fold(*first, &key, value);
            check_rows(*first);

            const AggStatePtr into = read_back(*fresh);
            dftu_utils_test::ok(agg_merge(*into, *first));
            check_rows(*into);
            dftu_utils_test::ok(agg_merge(*into, *read_back(*fresh)));
            check_rows(*into);

            dstd::Vector<AggStatePtr> many;
            many.push_back(read_back(*fresh));
            many.push_back(read_back(*first));
            many.push_back(read_back(*fresh));
            const AggStatePtr all =
                dftu_utils_test::ok(agg_merge_many(std::move(many)));
            check_rows(*all);

            const AggStatePtr cut = dftu_utils_test::ok(agg_extract_groups(
                *read_back(*fresh), dstd::Span<const std::int64_t>{}));
            fold(*cut, &no_key, no_value);
            CHECK(agg_group_count(*cut) == 0);
        }
        // With no key all rows are one group, also when there are none.
        const AggStatePtr global =
            read_back(*agg_new(*specs, {{AggOp::Sum, 0.0, "d_"}}));
        fold(*global, nullptr, no_value);
        const AggStatePtr again = read_back(*global);
        fold(*again, nullptr, no_value);
        for (const AggState* st : {global.get(), again.get()}) {
            const DataFrame got = dftu_utils_test::ok(
                agg_finalize(*st, dstd::Vector<dstd::String>{}));
            REQUIRE(got.num_rows() == 1);
            CHECK(got.column("n").data<std::int64_t>()[0] == 0);
        }
    }
}

TEST_CASE("a cut copies the light cells of its groups and no others") {
    constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
    // The sum of key 1 wraps, and that of key 2 is past 2^63.
    const dstd::Vector<std::int64_t> k{0, 1, 2, 1, 1, 2, 3};
    const dstd::Vector<std::int64_t> i{5, BIG, -7, BIG, BIG, 3, 0};
    const dstd::Vector<std::uint64_t> u{1, 2, ~std::uint64_t{0}, 4, 5, 0, 7};
    const dstd::Vector<double> d{0.5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5};
    const auto rows = static_cast<std::int64_t>(k.size());
    const Series key = Series::flat_i64(k.data(), rows);
    const Series ints = Series::flat_i64(i.data(), rows);
    const Series uints = Series::flat(TypeId::Uint64, u.data(), rows);
    const Series floats = Series::flat_f64(d.data(), rows);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&ints, &uints, &floats};
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 0, "isum"},
                                      {AggOp::Mean, 0, "imean"},
                                      {AggOp::Max, 1, "umax"},
                                      {AggOp::Sum, 1, "usum"},
                                      {AggOp::Std, 2, "dstd"}};
    const auto folded = [&] {
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(
            dataframe::agg_accumulate(*st, keys, values, 0, rows));
        return st;
    };
    const AggStatePtr st = folded();
    REQUIRE(st->light_on);
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const dstd::Vector<std::int64_t>& part :
         {dstd::Vector<std::int64_t>{3, 1}, dstd::Vector<std::int64_t>{2, 0}}) {
        const AggStatePtr piece =
            dftu_utils_test::ok(dataframe::agg_extract_groups(*st, part));
        CHECK(piece->light_on);
        const auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*piece, true)), true,
            st.get()));
        CHECK(wire->light_on);
        dftu_utils_test::ok(dataframe::agg_merge(*whole, *wire));
    }
    CHECK(st->light_on);
    const auto finalized = [](const AggState& state) {
        return dftu_utils_test::ok(
            dftu_utils_test::ok(dataframe::agg_finalize(state, "k"))
                .sort_by("k", false));
    };
    const DataFrame got = finalized(*whole);
    const DataFrame want = finalized(*folded());
    REQUIRE(got.num_rows() == want.num_rows());
    for (std::size_t c = 0; c < want.columns.size(); ++c)
        check_same_cells(got.columns[c], want.columns[c]);
}

TEST_CASE("a state that is read back has the form that it had") {
    constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
    constexpr std::uint64_t TOP = ~std::uint64_t{0};
    const auto column = [](TypeId type, const auto& cells) {
        return Series::flat(type, cells.data(),
                            static_cast<std::int64_t>(cells.size()));
    };
    const dstd::Vector<std::int64_t> k{0, 1, 2, 1, 1, 2};
    const Series key = column(TypeId::Int64, k);
    // Group 1 wraps, and only group 2 has a value with the top bit.
    const Series ints = column(
        TypeId::Int64, dstd::Vector<std::int64_t>{5, BIG, -7, BIG, BIG, 3});
    const Series uints =
        column(TypeId::Uint64, dstd::Vector<std::uint64_t>{5, 1, TOP, 2, 3, 0});
    const Series small = column(
        TypeId::Float64, dstd::Vector<double>{0.5, 1.5, 2.5, 3.5, 4.5, 5.5});
    // Only the sum of group 2 passes the largest double on the way.
    const Series large =
        column(TypeId::Float64,
               dstd::Vector<double>{0.5, 1.5, 1e308, 3.5, 4.5, 1e308});
    const auto folded = [&](const Series& x, const Series& y, const Series& z) {
        AggStatePtr st = dataframe::agg_new(
            {{AggOp::Sum, 0, "x"}, {AggOp::Sum, 1, "y"}, {AggOp::Sum, 2, "z"}});
        const Series* const keys[] = {&key};
        const Series* const values[] = {&x, &y, &z};
        dftu_utils_test::ok(dataframe::agg_accumulate_exact(*st, keys, values,
                                                            {}, key.length()));
        return st;
    };
    const auto back = [](const AggState& st) {
        return dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(st, true)), true,
            &st));
    };
    const auto check_same = [](const AggState& got, const AggState& want) {
        const DataFrame a =
            dftu_utils_test::ok(dataframe::agg_finalize(got, "k"));
        const DataFrame b =
            dftu_utils_test::ok(dataframe::agg_finalize(want, "k"));
        REQUIRE(a.num_rows() == b.num_rows());
        for (std::size_t c = 0; c < b.columns.size(); ++c)
            check_same_cells(a.columns[c], b.columns[c]);
    };
    for (const Series* z : {&small, &large}) {
        const bool is_wide = z == &large;
        CAPTURE(is_wide);
        const AggStatePtr st = folded(ints, uints, *z);
        REQUIRE(st->light_on == !is_wide);
        const AggStatePtr got = back(*st);
        CHECK(got->light_on == st->light_on);
        CHECK((got->float_bound < 100.0) == !is_wide);
        check_same(*got, *st);
        // The top bit decides the type that the two integer types meet in.
        const AggStatePtr other = folded(uints, ints, *z);
        const auto joined = [](AggStatePtr into, const AggState& from) {
            dftu_utils_test::ok(dataframe::agg_merge(*into, from));
            return into;
        };
        check_same(*joined(back(*st), *other),
                   *joined(folded(ints, uints, *z), *other));
        check_same(*joined(back(*other), *st),
                   *joined(folded(uints, ints, *z), *st));
    }
}

TEST_CASE("aggregates that read only the count of a field have light cells") {
    constexpr std::int64_t ROWS = 600;
    dstd::Vector<std::int64_t> k, x;
    dstd::Vector<double> d;
    dstd::Vector<dstd::String> t;
    dstd::Vector<std::uint8_t> valid((ROWS + 7) / 8);
    for (std::int64_t r = 0; r < ROWS; ++r) {
        k.push_back(r % 7);
        x.push_back(r % 2 == 0 ? -r : r << 40);
        d.push_back(static_cast<double>(r % 50) / 8.0);
        t.push_back(dstd::fmt<"text {}">(r % 31));
        // The last group has no value at all.
        if (r % 7 != 6 && r % 3 != 0)
            valid[static_cast<std::size_t>(r / 8)] |=
                static_cast<std::uint8_t>(1U << (r % 8));
    }
    const Series key = Series::flat_i64(k.data(), ROWS);
    const Series columns[] = {
        Series::flat(TypeId::Int64, x.data(), ROWS, valid.data()),
        Series::flat(TypeId::Float64, d.data(), ROWS, valid.data()),
        Series::strings(dstd::Vector<dstd::StringView>(t.begin(), t.end()),
                        valid.data())};
    for (const std::int32_t c : {0, 1, 2}) {
        CAPTURE(c);
        dstd::Vector<AggSpec> specs{{AggOp::First, c, "first"},
                                    {AggOp::Last, c, "last"},
                                    {AggOp::CountValid, c, "n"},
                                    {AggOp::SetUnion, c, "set"},
                                    {AggOp::ListSorted, c, "list", 0.0, 0}};
        if (c != 2) specs.push_back({AggOp::Quantile, c, "q", 0.5});
        const auto folded = [&](dstd::Span<const AggSpec> of) {
            AggStatePtr whole;
            for (const std::int64_t at : {std::int64_t{0}, ROWS / 2}) {
                AggStatePtr st = dataframe::agg_new(
                    dstd::Vector<AggSpec>(of.begin(), of.end()));
                dataframe::agg_set_row_base(*st, at);
                const Series* const keys[] = {&key};
                const Series* const values[] = {&columns[0], &columns[1],
                                                &columns[2]};
                dftu_utils_test::ok(dataframe::agg_accumulate(
                    *st, keys, values, at, at + ROWS / 2));
                AggStatePtr back =
                    dftu_utils_test::ok(dataframe::agg_deserialize(
                        dftu_utils_test::ok(
                            dataframe::agg_serialize(*st, true)),
                        true, st.get()));
                CHECK(back->light_on == st->light_on);
                if (!whole)
                    whole = std::move(back);
                else
                    dftu_utils_test::ok(dataframe::agg_merge(*whole, *back));
            }
            return whole;
        };
        const AggStatePtr light = folded(specs);
        CHECK(light->light_on);
        // An aggregate that reads the moments gives all of them full cells.
        dstd::Vector<AggSpec> more = specs;
        more.push_back({AggOp::Skew, 0, "skew"});
        const AggStatePtr full = folded(more);
        REQUIRE_FALSE(full->light_on);
        const DataFrame got =
            dftu_utils_test::ok(dataframe::agg_finalize(*light, "k"));
        const DataFrame want =
            dftu_utils_test::ok(dataframe::agg_finalize(*full, "k"));
        REQUIRE(got.num_rows() == 7);
        for (std::size_t s = 0; s < got.columns.size(); ++s) {
            INFO("column " << got.names[s].view().data());
            check_same_cells(got.columns[s], want.columns[s]);
        }
    }
}

TEST_CASE("the spill cut keeps a temporal group key's unit and zone") {
    dstd::Vector<std::int64_t> v{1, 2, 3, 4};
    Series key = make_timestamp(
        dftu_utils_test::span_of<std::int64_t>({100, 200, 100, 300}),
        TimeUnit::Nano, "America/Chicago");
    Series val = Series::flat_i64(v.data(), 4);
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&val};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    const auto cut = dataframe::agg_split_groups(*st, 2, 0);
    AggStatePtr whole = dataframe::agg_new(specs);
    for (const auto& part : cut) {
        if (part.empty()) continue;
        AggStatePtr piece =
            dftu_utils_test::ok(dataframe::agg_extract_groups(*st, part));
        auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*piece, true)), true,
            st.get()));
        dftu_utils_test::ok(dataframe::agg_merge(*whole, *wire));
    }
    DataFrame out = dftu_utils_test::ok(dataframe::agg_finalize(*whole, "k"));
    CHECK(out.num_rows() == 3);
    CHECK(out.column("k").data_type() ==
          timestamp(TimeUnit::Nano, "America/Chicago"));
}

namespace {

constexpr std::int64_t NS_BASE = 1'700'000'000'000'000'017;

// A Timestamp[ns] column and an Int64 column of the same values, one group.
struct NsColumns {
    dstd::Vector<std::int64_t> k, raw;
    Series key, ts, ints;
    dstd::Vector<const Series*> keys, values;

    NsColumns(std::int64_t n, bool arange) : k(n, 0), raw(n) {
        for (std::int64_t i = 0; i < n; ++i)
            raw[static_cast<std::size_t>(i)] = NS_BASE + (arange ? i : 0);
        key = Series::flat_i64(k.data(), n);
        ints = Series::flat_i64(raw.data(), n);
        ts = make_timestamp(raw, TimeUnit::Nano, "UTC");
        keys = {&key};
        values = {&ts, &ints};
    }
};

dstd::Vector<AggSpec> mean_specs() {
    return {AggSpec{AggOp::Mean, 0, "mean_ts"},
            AggSpec{AggOp::Mean, 1, "mean_i"}};
}

void check_ns_mean(const DataFrame& out, std::int64_t want_ts) {
    REQUIRE(out.num_rows() == 1);
    CHECK(out.column("mean_ts").data_type() ==
          timestamp(TimeUnit::Nano, "UTC"));
    CHECK(out.column("mean_ts").data<std::int64_t>()[0] == want_ts);
    // The Float64 mean rounds once: within an ulp of the exact value.
    CHECK(std::abs(out.column("mean_i").data<double>()[0] -
                   static_cast<double>(want_ts)) <= 512.0);
}

}  // namespace

TEST_CASE("the mean of nanosecond timestamps is exact, not a rounded sum") {
    const std::int64_t n = 1'000'000;
    for (const bool arange : {false, true}) {
        CAPTURE(arange);
        NsColumns c(n, arange);
        const std::int64_t want = NS_BASE + (arange ? (n - 1) / 2 : 0);
        auto st = dftu_utils_test::ok(
            dataframe::group_agg_state(c.keys, c.values, mean_specs()));
        check_ns_mean(dftu_utils_test::ok(dataframe::agg_finalize(*st, "k")),
                      want);

        auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*st))));
        check_ns_mean(dftu_utils_test::ok(dataframe::agg_finalize(*back, "k")),
                      want);

        auto whole = dataframe::agg_new(mean_specs());
        for (std::int64_t lo = 0; lo < n; lo += n / 7 + 1) {
            auto part = dataframe::agg_new(mean_specs());
            dftu_utils_test::ok(dataframe::agg_accumulate(
                *part, c.keys, c.values, lo, std::min(n, lo + n / 7 + 1)));
            auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
                dftu_utils_test::ok(dataframe::agg_serialize(*part, true)),
                true, part.get()));
            dftu_utils_test::ok(dataframe::agg_merge(*whole, *wire));
        }
        check_ns_mean(dftu_utils_test::ok(dataframe::agg_finalize(*whole, "k")),
                      want);
    }
}

TEST_CASE(
    "an old-layout blob, a blob with trailing bytes and a bad unit are "
    "refused") {
    dstd::Vector<std::int64_t> k{0, 0};
    Series key = Series::flat_i64(k.data(), 2);
    Series ts = make_timestamp(dftu_utils_test::span_of<std::int64_t>({5, 7}),
                               TimeUnit::Nano, "");
    dstd::Vector<const Series*> keys{&key};
    dstd::Vector<const Series*> values{&ts};
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "s"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    const dstd::String blob =
        dftu_utils_test::ok(dataframe::agg_serialize(*st));
    REQUIRE(dataframe::agg_deserialize(blob));

    // Header 8, one key (4 flag bytes, 4-byte unit, 8-byte empty zone, 3
    // 4-byte widths), one spec (29 bytes), nf (4), one domain byte.
    const std::size_t types_at = 8 + 4 + 4 + 8 + 12 + 29 + 4 + 1;
    REQUIRE(static_cast<TypeId>(blob[types_at]) == TypeId::Timestamp);
    // The per-field types section (type, unit, empty zone: 13 bytes) did not
    // exist in the layout before it.
    dstd::String old_layout = blob;
    old_layout.erase(types_at, 13);
    CHECK_FALSE(dataframe::agg_deserialize(old_layout));

    CHECK_FALSE(dataframe::agg_deserialize(blob + "x"));

    dstd::String bad_field_unit = blob;
    bad_field_unit[types_at + 1] = 9;
    CHECK_FALSE(dataframe::agg_deserialize(bad_field_unit));
    dstd::String bad_key_unit = blob;
    bad_key_unit[12] = 9;
    CHECK_FALSE(dataframe::agg_deserialize(bad_key_unit));
}

TEST_CASE("agg_merge refuses partials of another temporal type, unit or zone") {
    dstd::Vector<std::int64_t> k{0, 1};
    Series key = Series::flat_i64(k.data(), 2);
    dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "m"}};
    auto build = [&](const Series& col) {
        dstd::Vector<const Series*> keys{&key};
        dstd::Vector<const Series*> values{&col};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    Series ns = make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Nano, "UTC");
    Series ms = make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Milli, "UTC");
    Series zoned =
        make_timestamp(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                       TimeUnit::Nano, "America/Chicago");
    Series dur = make_duration(dftu_utils_test::span_of<std::int64_t>({1, 2}),
                               TimeUnit::Nano);
    for (const Series* other : {&ms, &zoned, &dur}) {
        auto into = build(ns);
        auto b = build(*other);
        CHECK_FALSE(dataframe::agg_merge(*into, *b).has_value());
        CHECK(dataframe::agg_group_count(*into) == 2);
    }
    auto into = build(ns);
    auto same = build(ns);
    CHECK(dataframe::agg_merge(*into, *same).has_value());
}

TEST_CASE("every row of agg_ops.def survives a serialize and deserialize") {
    std::int32_t rows = 0;
#define DFTU_AGG_OP(id, code, name)                                       \
    {                                                                     \
        ++rows;                                                           \
        AggSpec sp{AggOp::id, 0, name};                                   \
        sp.param = 0.5;                                                   \
        if (agg_uses_by_col(AggOp::id)) sp.by_col = 1;                    \
        auto st = agg_new({sp});                                          \
        INFO("row " name);                                                \
        if (AggOp::id != AggOp::Udaf) {                                   \
            auto back =                                                   \
                agg_deserialize(dftu_utils_test::ok(agg_serialize(*st))); \
            REQUIRE(back.has_value());                                    \
            CHECK((*back)->specs.size() == 1);                            \
            CHECK((*back)->specs[0].op == AggOp::id);                     \
        }                                                                 \
    }
#include <dftracer/utils/dataframe/agg_ops.def>
#undef DFTU_AGG_OP
    CHECK(rows == static_cast<std::int32_t>(AGG_OP_LAST) + 1);
}

TEST_CASE(
    "typed SetUnion keeps a timestamp's unit and zone and a decimal's "
    "scale through serialize") {
    const dstd::Vector<std::int64_t> k{0, 0, 1};
    const dstd::Vector<std::int64_t> ts{5, 3, 5};
    const dstd::Vector<std::int64_t> dec{150, -225, 150};
    const Series sk = Series::flat_i64(k.data(), 3);
    const Series sts = make_timestamp(ts, TimeUnit::Nano, "Asia/Tokyo");
    const Series sdec = make_decimal128(dec, 10, 2);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sts, &sdec};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "ts", 1.0},
                                  AggSpec{AggOp::SetUnion, 1, "dec", 1.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st))));
    DataFrame got = sorted_frame(*back, "k");
    const DataType ts_items = got.column("ts").data_type().fields[0].type;
    CHECK(ts_items.id == TypeId::Timestamp);
    CHECK(ts_items.time_unit() == TimeUnit::Nano);
    CHECK(ts_items.timezone() == "Asia/Tokyo");
    const Series ts_vals = got.column("ts").child(0);
    REQUIRE(ts_vals.length() == 3);
    CHECK(ts_vals.data<std::int64_t>()[0] == 3);
    CHECK(ts_vals.data<std::int64_t>()[1] == 5);
    CHECK(ts_vals.data<std::int64_t>()[2] == 5);
    const DataType dec_items = got.column("dec").data_type().fields[0].type;
    CHECK(dec_items.id == TypeId::Decimal128);
    CHECK(dec_items.decimal_precision() == 10);
    CHECK(dec_items.decimal_scale() == 2);
    const Series dec_vals = got.column("dec").child(0);
    REQUIRE(dec_vals.length() == 3);
    auto unscaled = [&](std::int64_t i) {
        std::int64_t low = 0;
        std::memcpy(
            &low,
            dec_vals.data<std::uint8_t>() + static_cast<std::size_t>(i) * 16,
            sizeof(low));
        return low;
    };
    CHECK(unscaled(0) == -225);
    CHECK(unscaled(1) == 150);
    CHECK(unscaled(2) == 150);
}

TEST_CASE(
    "typed SetUnion keeps a decimal scale above its precision or below zero "
    "through serialize") {
    const dstd::Vector<std::int64_t> k{0, 1};
    const dstd::Vector<std::int64_t> dec{7, 9};
    const Series sk = Series::flat_i64(k.data(), 2);
    const Series big = make_decimal128(dec, 4, 6);
    const Series neg = make_decimal128(dec, 10, -3);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&big, &neg};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "big", 1.0},
                                  AggSpec{AggOp::SetUnion, 1, "neg", 1.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*st))));
    DataFrame got = sorted_frame(*back, "k");
    CHECK(got.column("big").data_type().fields[0].type.decimal_scale() == 6);
    CHECK(got.column("neg").data_type().fields[0].type.decimal_scale() == -3);
}

TEST_CASE("SetUnion reads selection decimal and float16 values") {
    const dstd::Vector<std::int64_t> k{0, 0, 0, 0};
    const dstd::Vector<std::int64_t> dec{150, -225, 150, 700};
    const dstd::Vector<std::int64_t> rows{3, 1, 0, 1};
    const Series sk = Series::flat_i64(k.data(), 4);
    const Series sel = selection_over(make_decimal128(dec, 10, 2),
                                      dstd::Span<const std::int64_t>(rows));
    const Series half = selection_over(
        Series::flat_f64(dstd::Vector<double>{1.5, 2.5, 1.5, 9.0}.data(), 4)
            .cast(TypeId::Float16),
        dstd::Span<const std::int64_t>(rows));
    REQUIRE(!sel.is_flat());
    REQUIRE(!half.is_flat());
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sel, &half};
    auto st = dataframe::agg_new({AggSpec{AggOp::SetUnion, 0, "sel", 0.0},
                                  AggSpec{AggOp::SetUnion, 1, "half", 0.0}},
                                 {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    DataFrame got = sorted_frame(*st, "k");
    CHECK(got.column("sel").string_at(0) ==
          "-2.25\x1e"
          "1.50\x1e"
          "7.00");
    CHECK(got.column("half").string_at(0) ==
          "1.5\x1e"
          "2.5\x1e"
          "9");
}

TEST_CASE("agg_deserialize refuses a SetUnion param that names no type") {
    const dstd::Vector<std::int64_t> k{0};
    const dstd::Vector<std::int64_t> v{1};
    const Series sk = Series::flat_i64(k.data(), 1);
    const Series sv = Series::flat_i64(v.data(), 1);
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sv};
    const dstd::StringView name = "set_param_marker";
    auto st = dataframe::agg_new(
        {AggSpec{AggOp::SetUnion, 0, dstd::String(name), 1.0}}, {});
    dftu_utils_test::ok(agg_accumulate(*st, keys, values, {}));
    const dstd::String blob =
        dftu_utils_test::ok(dataframe::agg_serialize(*st));
    const std::size_t at = blob.find(name);
    REQUIRE(at != dstd::String::npos);
    for (const double bad :
         {std::numeric_limits<double>::quiet_NaN(), 1e300, -1.0, 2.5, 1000.0}) {
        dstd::String cut = blob;
        std::memcpy(cut.data() + at + name.size(), &bad, sizeof bad);
        CHECK_FALSE(dataframe::agg_deserialize(cut).has_value());
    }
}

TEST_CASE(
    "typed SetUnion merged into a restored empty state keeps the "
    "element type") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::SetUnion, 0, "ts", 1.0}};
    auto empty = dataframe::agg_new(specs, {});
    auto into = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*empty))));
    const dstd::Vector<std::int64_t> k{0, 0};
    const dstd::Vector<std::int64_t> ts{7, 2};
    const Series sk = Series::flat_i64(k.data(), 2);
    const Series sts = make_timestamp(ts, TimeUnit::Milli, "UTC");
    const dstd::Vector<const Series*> keys{&sk};
    const dstd::Vector<const Series*> values{&sts};
    auto real = dataframe::agg_new(specs, {});
    dftu_utils_test::ok(agg_accumulate(*real, keys, values, {}));
    dftu_utils_test::ok(dataframe::agg_merge(*into, *real));
    DataFrame got = sorted_frame(*into, "k");
    const DataType items = got.column("ts").data_type().fields[0].type;
    CHECK(items.id == TypeId::Timestamp);
    CHECK(items.time_unit() == TimeUnit::Milli);
    const Series vals = got.column("ts").child(0);
    REQUIRE(vals.length() == 2);
    CHECK(vals.data<std::int64_t>()[0] == 2);
    CHECK(vals.data<std::int64_t>()[1] == 7);
}

TEST_CASE("typed SetUnion partials of another unit are not merged") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::SetUnion, 0, "ts", 1.0}};
    const dstd::Vector<std::int64_t> k{0};
    const dstd::Vector<std::int64_t> ts{1};
    const Series sk = Series::flat_i64(k.data(), 1);
    const Series sec = make_timestamp(ts, TimeUnit::Second, "UTC");
    const Series nano = make_timestamp(ts, TimeUnit::Nano, "UTC");
    const dstd::Vector<const Series*> keys{&sk};
    auto a = dataframe::agg_new(specs, {});
    auto b = dataframe::agg_new(specs, {});
    const dstd::Vector<const Series*> sec_v{&sec};
    const dstd::Vector<const Series*> nano_v{&nano};
    dftu_utils_test::ok(agg_accumulate(*a, keys, sec_v, {}));
    dftu_utils_test::ok(agg_accumulate(*b, keys, nano_v, {}));
    const dstd::Result<void> err = dataframe::agg_merge(*a, *b);
    REQUIRE(!err.has_value());
    CHECK(dstd::String(err.error().message()).find("set_union 'ts'") !=
          dstd::String::npos);
}

namespace {

// A state of `specs` fed `parts` in turn as (key, value) batches, rows
// numbered from `base` on.
dataframe::AggStatePtr fed(
    dstd::Vector<AggSpec> specs,
    dstd::Span<const dstd::Pair<const Series*, const Series*>> parts,
    std::int64_t base = 0) {
    auto st = dataframe::agg_new(std::move(specs), {});
    for (const auto& [key, value] : parts) {
        dataframe::agg_set_row_base(*st, base);
        const dstd::Vector<const Series*> keys{key};
        const dstd::Vector<const Series*> values{value};
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, values));
        base += key->length();
    }
    return st;
}

// The finalized frame of two parts folded each way: one state fed both, one
// state merged into the other's, and both merged at once.
dstd::Vector<DataFrame> both_ways(dstd::Vector<AggSpec> specs,
                                  dstd::Pair<const Series*, const Series*> a,
                                  dstd::Pair<const Series*, const Series*> b) {
    dstd::Vector<DataFrame> out;
    const dstd::Pair<const Series*, const Series*> ab[] = {a, b};
    out.push_back(
        dftu_utils_test::ok(dataframe::agg_finalize(*fed(specs, ab), "k")));
    auto first =
        fed(specs,
            dstd::Span<const dstd::Pair<const Series*, const Series*>>(ab, 1));
    auto second = dataframe::agg_new(specs, {});
    dataframe::agg_set_row_base(*second, a.first->length());
    const dstd::Vector<const Series*> keys{b.first};
    const dstd::Vector<const Series*> values{b.second};
    dftu_utils_test::ok(dataframe::agg_accumulate(*second, keys, values));
    auto copy = dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*second)));
    REQUIRE(copy.has_value());
    dftu_utils_test::ok(dataframe::agg_merge(*first, *second));
    out.push_back(dftu_utils_test::ok(dataframe::agg_finalize(*first, "k")));
    dstd::Vector<dataframe::AggStatePtr> parts;
    parts.push_back(
        fed(specs,
            dstd::Span<const dstd::Pair<const Series*, const Series*>>(ab, 1)));
    parts.push_back(std::move(*copy));
    auto many =
        dftu_utils_test::ok(dataframe::agg_merge_many(std::move(parts)));
    out.push_back(dftu_utils_test::ok(dataframe::agg_finalize(*many, "k")));
    return out;
}

// The row of `f` whose key column `k` reads `key` as a double.
std::int64_t row_of_f64(const DataFrame& f, double key) {
    const Series& k = f.column("k");
    for (std::int64_t i = 0; i < f.num_rows(); ++i)
        if (k.data<double>()[i] == key) return i;
    return -1;
}

std::int64_t row_of_text(const DataFrame& f, dstd::StringView key) {
    const Series& k = f.column("k");
    for (std::int64_t i = 0; i < f.num_rows(); ++i)
        if (k.string_at(i) == key) return i;
    return -1;
}

}  // namespace

TEST_CASE("a value column of integers then floats folds as floats") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 1.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // The first set takes the light cells, the second the full field stats.
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"},   AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"},  AggSpec{AggOp::Mean, 0, "avg"},
        AggSpec{AggOp::First, 0, "f"}, AggSpec{AggOp::Last, 0, "l"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a{&k,
                                                         ints_first ? &i : &f};
        const dstd::Pair<const Series*, const Series*> b{&k,
                                                         ints_first ? &f : &i};
        for (const auto* specs : {&light, &full})
            for (const DataFrame& r : both_ways(*specs, a, b)) {
                CAPTURE(ints_first);
                CAPTURE(specs == &full);
                REQUIRE(r.num_rows() == 1);
                REQUIRE(r.column("s").type() == TypeId::Float64);
                CHECK(r.column("s").data<double>()[0] == 5.0);
                REQUIRE(r.column("hi").type() == TypeId::Float64);
                CHECK(r.column("hi").data<double>()[0] == 2.0);
                if (specs == &light) continue;
                CHECK(r.column("lo").data<double>()[0] == 0.5);
                CHECK(r.column("avg").data<double>()[0] == 1.25);
                REQUIRE(r.column("f").type() == TypeId::Float64);
                CHECK(r.column("f").data<double>()[0] ==
                      (ints_first ? 1.0 : 0.5));
                CHECK(r.column("l").data<double>()[0] ==
                      (ints_first ? 1.5 : 2.0));
            }
    }
}

TEST_CASE("a key column of integers then floats keys by value") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<double> fk{1.0, 2.5};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ki, &a1}
                       : dstd::Pair<const Series*, const Series*>{&kf, &a2};
        const dstd::Pair<const Series*, const Series*> b =
            ints_first ? dstd::Pair<const Series*, const Series*>{&kf, &a2}
                       : dstd::Pair<const Series*, const Series*>{&ki, &a1};
        for (const DataFrame& r : both_ways(specs, a, b)) {
            CAPTURE(ints_first);
            REQUIRE(r.column("k").type() == TypeId::Float64);
            REQUIRE(r.num_rows() == 3);
            const std::int64_t one = row_of_f64(r, 1.0);
            const std::int64_t two = row_of_f64(r, 2.0);
            const std::int64_t half = row_of_f64(r, 2.5);
            REQUIRE(one >= 0);
            REQUIRE(two >= 0);
            REQUIRE(half >= 0);
            CHECK(r.column("s").data<std::int64_t>()[one] == 11);
            CHECK(r.column("s").data<std::int64_t>()[two] == 20);
            CHECK(r.column("s").data<std::int64_t>()[half] == 2);
        }
    }
}

TEST_CASE("a key column of times that meets JSON is an error, not a null key") {
    const dstd::Vector<std::int64_t> at{1, 2};
    const Series times = test_types::make_temporal<std::int64_t>(
        TypeId::Timestamp, at, TimeUnit::Second);
    const dstd::Vector<dstd::String> text{"[1]", "[2]"};
    const Series json = Series::strings(text).as_json();
    const Series v = Series::flat_i64(at.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool times_first : {true, false}) {
        CAPTURE(times_first);
        const auto st = agg_new(specs, {});
        const Series* values[] = {&v};
        const Series* first[] = {times_first ? &times : &json};
        const Series* second[] = {times_first ? &json : &times};
        REQUIRE(agg_accumulate(*st, first, values));
        const dstd::Result<void> met = agg_accumulate(*st, second, values);
        REQUIRE_FALSE(met);
        const dstd::String message = met.error().c_str();
        CAPTURE(message);
        CHECK(message.find("timestamp") != dstd::String::npos);

        const auto one = agg_new(specs, {});
        const auto two = agg_new(specs, {});
        REQUIRE(agg_accumulate(*one, first, values));
        REQUIRE(agg_accumulate(*two, second, values));
        CHECK_FALSE(agg_merge(*one, *two).has_value());
    }
}

TEST_CASE("the first and last of times that meet JSON are an error") {
    const dstd::Vector<std::int64_t> at{1, 2};
    const Series times = test_types::make_temporal<std::int64_t>(
        TypeId::Timestamp, at, TimeUnit::Second);
    const dstd::Vector<dstd::String> text{"[1]", "[2]"};
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<std::int64_t> same{7, 7};
    const Series key = Series::flat_i64(same.data(), 2);
    for (const AggOp op : {AggOp::First, AggOp::Last})
        for (const bool times_first : {true, false}) {
            CAPTURE(times_first);
            const dstd::Vector<AggSpec> specs{AggSpec{op, 0, "f"}};
            const Series* keys[] = {&key};
            const Series* first[] = {times_first ? &times : &json};
            const Series* second[] = {times_first ? &json : &times};
            const auto st = agg_new(specs, {});
            REQUIRE(agg_accumulate(*st, keys, first));
            CHECK_FALSE(agg_accumulate(*st, keys, second));

            const auto one = agg_new(specs, {});
            const auto two = agg_new(specs, {});
            REQUIRE(agg_accumulate(*one, keys, first));
            REQUIRE(agg_accumulate(*two, keys, second));
            CHECK_FALSE(agg_merge(*one, *two).has_value());
        }
}

TEST_CASE(
    "the first and last of wide text or halves that meet JSON are JSON text") {
    const dstd::Vector<std::int64_t> same{7, 7};
    const Series key = Series::flat_i64(same.data(), 2);
    const dstd::Vector<dstd::String> text{"[1]", "[2]"};
    const Series json = Series::strings(text).as_json();
    const dstd::StringView words[] = {"a", "b"};
    const float halves[] = {1.5f, 2.5f};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::First, 0, "f"},
                                      AggSpec{AggOp::Last, 0, "l"}};
    struct Case {
        Series cells;
        dstd::String first;
        dstd::String last;
    };
    const Case cases[] = {
        {dataframe::text_column<dstd::StringView>(TypeId::LargeString, words),
         "\"a\"", "\"b\""},
        {test_types::make_float16(halves), dstd::double_text(1.5),
         dstd::double_text(2.5)}};
    for (const Case& c : cases)
        for (const bool json_first : {true, false}) {
            CAPTURE(json_first);
            CAPTURE(c.first);
            const dstd::Pair<const Series*, const Series*> a{
                &key, json_first ? &json : &c.cells};
            const dstd::Pair<const Series*, const Series*> b{
                &key, json_first ? &c.cells : &json};
            for (const DataFrame& r : both_ways(specs, a, b)) {
                REQUIRE(r.num_rows() == 1);
                CHECK(r.column("f").string_at(0) ==
                      (json_first ? "[1]" : c.first));
                CHECK(r.column("l").string_at(0) ==
                      (json_first ? c.last : "[2]"));
            }
        }
}

TEST_CASE("a key column of wide text or halves then JSON keys by its JSON") {
    const dstd::Vector<std::int64_t> ones{1, 1};
    const Series v = Series::flat_i64(ones.data(), 2);
    const dstd::StringView words[] = {"a", "b"};
    const float halves[] = {1.5f, 2.5f};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    struct Case {
        Series cells;
        dstd::String shared;
    };
    const Case cases[] = {
        {dataframe::text_column<dstd::StringView>(TypeId::LargeString, words),
         "\"b\""},
        {test_types::make_float16(halves), dstd::double_text(2.5)}};
    for (const Case& c : cases) {
        const dstd::Vector<dstd::String> text{c.shared, "[2]"};
        const Series json = Series::strings(text).as_json();
        for (const bool json_first : {true, false}) {
            CAPTURE(json_first);
            CAPTURE(c.shared);
            const dstd::Pair<const Series*, const Series*> a{
                json_first ? &json : &c.cells, &v};
            const dstd::Pair<const Series*, const Series*> b{
                json_first ? &c.cells : &json, &v};
            for (const DataFrame& r : both_ways(specs, a, b)) {
                REQUIRE(r.column("k").is_json());
                CHECK(r.num_rows() == 3);
                const std::int64_t row = row_of_text(r, c.shared);
                REQUIRE(row >= 0);
                CHECK(r.column("s").data<std::int64_t>()[row] == 2);
            }
        }
    }
}

namespace {

// Two parts of a group-by with their keys and one value column, rows of `b`
// after those of `a`.
struct KeyedPart {
    dstd::Vector<const Series*> keys;
    const Series* value;
};

dataframe::AggStatePtr fed_part(dstd::Span<const AggSpec> specs,
                                const KeyedPart& p, std::int64_t base) {
    auto st = dataframe::agg_new({specs.begin(), specs.end()},
                                 {{AggOp::Sum, 0.0, "d_"}});
    dataframe::agg_set_row_base(*st, base);
    const dstd::Vector<const Series*> values{p.value};
    const dataframe::AggDynInput dyn[] = {{"v", p.value}};
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, p.keys, values, dyn));
    return st;
}

// `a` and `b` folded by one state, by a merge into the first, by a merge of a
// state read back in the order of `perm`, and by a merge of all at once.
dstd::Vector<dataframe::AggStatePtr> part_ways(dstd::Span<const AggSpec> specs,
                                               const KeyedPart& a,
                                               const KeyedPart& b) {
    const std::int64_t base = a.value->length();
    dstd::Vector<dataframe::AggStatePtr> out;
    auto one = fed_part(specs, a, 0);
    dataframe::agg_set_row_base(*one, base);
    const dstd::Vector<const Series*> values{b.value};
    const dataframe::AggDynInput dyn[] = {{"v", b.value}};
    dftu_utils_test::ok(dataframe::agg_accumulate(*one, b.keys, values, dyn));
    out.push_back(std::move(one));

    auto first = fed_part(specs, a, 0);
    const auto second = fed_part(specs, b, base);
    dftu_utils_test::ok(dataframe::agg_merge(*first, *second));
    out.push_back(std::move(first));

    auto into = fed_part(specs, a, 0);
    auto back = dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*second)));
    REQUIRE(back.has_value());
    dstd::Vector<std::int64_t> perm(
        static_cast<std::size_t>(dataframe::agg_group_count(**back)));
    std::iota(perm.rbegin(), perm.rend(), std::int64_t{0});
    dftu_utils_test::ok(dataframe::agg_merge(*into, **back, perm));
    out.push_back(std::move(into));

    dstd::Vector<dataframe::AggStatePtr> parts;
    parts.push_back(fed_part(specs, a, 0));
    parts.push_back(fed_part(specs, b, base));
    out.push_back(
        dftu_utils_test::ok(dataframe::agg_merge_many(std::move(parts))));
    return out;
}

}  // namespace

TEST_CASE(
    "NaN keys join the null group and infinities do not when JSON comes") {
    constexpr double INF = std::numeric_limits<double>::infinity();
    constexpr double NOT = std::numeric_limits<double>::quiet_NaN();
    const float reals[] = {1.5f,
                           static_cast<float>(INF),
                           0.0f,
                           static_cast<float>(NOT),
                           static_cast<float>(-INF),
                           1.5f,
                           static_cast<float>(NOT)};
    const dstd::Vector<double> wide(std::begin(reals), std::end(reals));
    const std::uint8_t valid = 0b1111011;
    const Series f64 = Series::flat_f64(wide.data(), 7, &valid);
    const Series half = [&] {
        const Series all = test_types::make_float16(reals);
        return Series::flat(TypeId::Float16, all.data<std::uint16_t>(), 7,
                            &valid);
    }();
    const dstd::StringView text[] = {"\"x\"", "", "1.5"};
    const std::uint8_t some = 0b101;
    const Series json = Series::strings(text, &some).as_json();
    const dstd::Vector<std::int64_t> ones(7, 1);
    const dstd::Vector<std::int64_t> split{1, 1, 1, 2, 1, 1, 1};
    const dstd::Vector<double> v1{1, 2, 4, 8, 16, 32, 64};
    const dstd::Vector<double> v2{128, 256, 512};
    const Series a_value = Series::flat_f64(v1.data(), 7);
    const Series b_value = Series::flat_f64(v2.data(), 3);

    dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"}};
    dstd::Vector<AggSpec> full{AggSpec{AggOp::Count, -1, "n"}};
    for (const AggOp op :
         {AggOp::Sum, AggOp::First, AggOp::Last, AggOp::Min, AggOp::Max,
          AggOp::Mean, AggOp::Prod, AggOp::Quantile, AggOp::Pct,
          AggOp::Distinct, AggOp::SetUnion})
        full.push_back({op, 0, dstd::fmt<"o{}">(full.size()), 0.5});
    for (const AggOp op : {AggOp::ArgMax, AggOp::ListSorted, AggOp::TopK})
        full.push_back({op, 0, dstd::fmt<"o{}">(full.size()), 3.0, 0});
    full.push_back({AggOp::Var, 0, "var"});
    full.push_back({AggOp::Corr, 0, "corr", 0.0, 0});

    for (const Series* reads : {&f64, &half})
        for (const dstd::Vector<std::int64_t>* other : {&ones, &split})
            for (const bool json_first : {false, true})
                for (const auto* specs : {&light, &full}) {
                    CAPTURE(reads == &half);
                    CAPTURE(other == &split);
                    CAPTURE(json_first);
                    CAPTURE(specs == &full);
                    const Series a_other = Series::flat_i64(other->data(), 7);
                    const Series b_other = Series::flat_i64(ones.data(), 3);
                    const KeyedPart real{{reads, &a_other}, &a_value};
                    const KeyedPart texts{{&json, &b_other}, &b_value};
                    const KeyedPart& a = json_first ? texts : real;
                    const KeyedPart& b = json_first ? real : texts;
                    // What a concat first would give: both parts as JSON.
                    const Series as_json =
                        dftu_utils_test::ok(dataframe::to_json_series(*reads));
                    const KeyedPart real_json{{&as_json, &a_other}, &a_value};
                    auto want =
                        part_ways(*specs, json_first ? texts : real_json,
                                  json_first ? real_json : texts);
                    auto got = part_ways(*specs, a, b);
                    dftu_utils_test::ok(dataframe::agg_sort_groups(*want[0]));
                    const DataFrame w =
                        dftu_utils_test::ok(dataframe::agg_finalize(
                            *want[0], dstd::Vector<dstd::String>{"k", "k2"}));
                    REQUIRE(w.num_rows() == (other == &split ? 6 : 5));
                    for (std::size_t way = 0; way < got.size(); ++way) {
                        CAPTURE(way);
                        dftu_utils_test::ok(
                            dataframe::agg_sort_groups(*got[way]));
                        const DataFrame g =
                            dftu_utils_test::ok(dataframe::agg_finalize(
                                *got[way],
                                dstd::Vector<dstd::String>{"k", "k2"}));
                        CHECK(g.num_rows() == w.num_rows());
                        if (g.num_rows() != w.num_rows()) continue;
                        REQUIRE(g.names == w.names);
                        REQUIRE(g.column("k").is_json());
                        for (std::size_t c = 0; c < w.num_columns(); ++c) {
                            CAPTURE(w.names[c]);
                            REQUIRE(g.columns[c].type() == w.columns[c].type());
                            // A joined moment rounds its last bits another way.
                            if (w.names[c] == "var" || w.names[c] == "corr") {
                                for (std::int64_t i = 0; i < w.num_rows(); ++i)
                                    if (!w.columns[c].is_null(i))
                                        test_types::check_cell(
                                            {w.names[c], Cmp::Near},
                                            g.columns[c], i, w.columns[c], i);
                                continue;
                            }
                            CHECK(cell_texts(g.columns[c]) ==
                                  cell_texts(w.columns[c]));
                        }
                    }
                }
}

TEST_CASE("groups joined by JSON keep first-seen order and take more rows") {
    constexpr double NOT = std::numeric_limits<double>::quiet_NaN();
    const double keys[] = {3.5, NOT, 2.5, 0.0, NOT, 2.5};
    const std::uint8_t fourth_null = 0b0111;
    const std::int64_t v[] = {1, 2, 4, 8};
    const Series reals = Series::flat_f64(keys, 4, &fourth_null);
    const Series later = Series::flat_f64(keys + 4, 2);
    const dstd::StringView text[] = {"[0]"};
    const Series json = Series::strings(text).as_json();
    const Series four = Series::flat_i64(v, 4);
    const Series one = Series::flat_i64(v, 1);
    const Series two = Series::flat_i64(v, 2);
    const dstd::Vector<AggSpec> specs{{AggOp::Sum, 0, "s"},
                                      {AggOp::Last, 0, "l"}};
    const dstd::Pair<const Series*, const Series*> parts[] = {
        {&reals, &four}, {&json, &one}, {&later, &two}};
    const auto st = fed(specs, parts);
    REQUIRE(dataframe::agg_first_rows_known(*st));
    CHECK(st->group_first_row == dstd::Vector<std::int64_t>{0, 1, 2, 4});
    const DataFrame r = dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
    REQUIRE(r.num_rows() == 4);
    CHECK(r.column("k").string_at(0) == "3.5");
    CHECK(r.column("k").is_null(1));
    CHECK(r.column("k").string_at(2) == "2.5");
    CHECK(r.column("k").string_at(3) == "[0]");
    const std::int64_t sums[] = {1, 11, 6, 1};
    const std::int64_t lasts[] = {1, 1, 2, 1};
    for (std::int64_t i = 0; i < 4; ++i) {
        CHECK(r.column("s").data<std::int64_t>()[i] == sums[i]);
        CHECK(r.column("l").data<std::int64_t>()[i] == lasts[i]);
    }
}

TEST_CASE("a position in a group is refused when JSON joins two groups") {
    const dstd::Vector<double> cells{std::numeric_limits<double>::quiet_NaN(),
                                     2.5, 3.5};
    const std::uint8_t third_null = 0b011;
    const dstd::Vector<dstd::String> text{"[0]"};
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<std::int64_t> v{1, 2, 4};
    const Series three = Series::flat_i64(v.data(), 3);
    const Series one = Series::flat_i64(v.data(), 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMaxPos, 0, "p"}};
    for (const bool joins : {true, false}) {
        CAPTURE(joins);
        const Series reals =
            Series::flat_f64(cells.data(), 3, joins ? &third_null : nullptr);
        const dstd::Pair<const Series*, const Series*> floats[] = {
            {&reals, &three}};
        const auto st = fed(specs, floats);
        dataframe::agg_set_row_base(*st, 3);
        const auto folded =
            dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&json},
                                      dstd::Vector<const Series*>{&one});
        const auto into = fed(specs, floats);
        const dstd::Pair<const Series*, const Series*> texts[] = {
            {&json, &one}};
        const auto merged = dataframe::agg_merge(*into, *fed(specs, texts, 3));
        CHECK(folded.has_value() == !joins);
        CHECK(merged.has_value() == !joins);
        if (!joins) continue;
        for (const auto* r : {&folded, &merged})
            CHECK(dstd::String(r->error().message()).find("key column 0") !=
                  dstd::String::npos);
        // The refusal leaves the state as it was.
        const DataFrame same =
            dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
        CHECK(same.num_rows() == 3);
        CHECK(same.column("k").type() == TypeId::Float64);
        CHECK(std::isnan(same.column("k").data<double>()[0]));
        CHECK(same.column("k").is_null(2));
    }
}

TEST_CASE("a null key and an empty text stay two groups when JSON comes") {
    const dstd::StringView words[] = {"", "", "a"};
    const std::uint8_t valid = 0b101;
    const Series text = Series::strings(words, &valid);
    const Series wide = text.cast(TypeId::LargeString);
    const dstd::StringView cells[] = {"", "\"\"", "[1]"};
    const std::uint8_t some = 0b110;
    const Series json = Series::strings(cells, &some).as_json();
    const dstd::Vector<std::int64_t> v{1, 2, 4};
    const Series value = Series::flat_i64(v.data(), 3);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const Series* keys : {&text, &wide}) {
        CAPTURE(keys == &wide);
        for (const DataFrame& r :
             both_ways(specs, {keys, &value}, {&json, &value})) {
            REQUIRE(r.num_rows() == 4);
            std::int64_t null = -1;
            for (std::int64_t i = 0; i < 4; ++i)
                if (r.column("k").is_null(i)) null = i;
            REQUIRE(null >= 0);
            CHECK(r.column("s").data<std::int64_t>()[null] == 3);
            const std::int64_t empty = row_of_text(r, "\"\"");
            REQUIRE(empty >= 0);
            CHECK(r.column("s").data<std::int64_t>()[empty] == 3);
        }
    }
}

TEST_CASE("a Float32 keys and reads as the JSON text its batch writes") {
    const float reals[] = {0.1f, 2.5f};
    const Series f32 = Series::flat(TypeId::Float32, reals, 2);
    const dstd::String tenth = dstd::double_text(static_cast<double>(0.1f));
    const dstd::Vector<dstd::String> text{tenth, "[2]"};
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<std::int64_t> ones{1, 1};
    const Series one = Series::flat_i64(ones.data(), 2);
    for (const bool json_first : {true, false}) {
        CAPTURE(json_first);
        const Series* const x = json_first ? &json : &f32;
        const Series* const y = json_first ? &f32 : &json;
        const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
        for (const DataFrame& r : both_ways(sum, {x, &one}, {y, &one})) {
            CHECK(r.num_rows() == 3);
            const std::int64_t row = row_of_text(r, tenth);
            REQUIRE(row >= 0);
            CHECK(r.column("s").data<std::int64_t>()[row] == 2);
        }
        const dstd::Vector<AggSpec> ends{AggSpec{AggOp::First, 0, "f"},
                                         AggSpec{AggOp::Last, 0, "l"}};
        for (const DataFrame& r : both_ways(ends, {&one, x}, {&one, y})) {
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("f").string_at(0) == tenth);
            CHECK(r.column("l").string_at(0) == (json_first ? "2.5" : "[2]"));
        }
    }
}

namespace {

// `parts` folded by one state, by one merge after another and by a merge of
// all at once, each as written and read back.
dstd::Vector<dataframe::AggStatePtr> fold_ways(
    dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::Pair<const Series*, const Series*>> parts) {
    const dstd::Vector<AggSpec> own(specs.begin(), specs.end());
    dstd::Vector<dataframe::AggStatePtr> out;
    out.push_back(fed(own, parts));
    const auto states = [&](bool wire) {
        dstd::Vector<dataframe::AggStatePtr> each;
        std::int64_t base = 0;
        for (std::size_t i = 0; i < parts.size(); ++i) {
            each.push_back(fed(own, parts.subspan(i, 1), base));
            base += parts[i].first->length();
            if (wire)
                each.back() = dftu_utils_test::ok(
                    dataframe::agg_deserialize(dftu_utils_test::ok(
                        dataframe::agg_serialize(*each.back()))));
        }
        return each;
    };
    for (const bool wire : {false, true}) {
        auto each = states(wire);
        for (std::size_t i = 1; i < each.size(); ++i)
            dftu_utils_test::ok(dataframe::agg_merge(*each[0], *each[i]));
        out.push_back(std::move(each[0]));
        auto many = states(wire);
        out.push_back(
            dftu_utils_test::ok(dataframe::agg_merge_many(std::move(many))));
    }
    return out;
}

// Calls `check(order, state)` for every way to fold `parts`, in every order
// of them.
template <class Check>
void in_every_order(
    dstd::Span<const AggSpec> specs,
    dstd::Span<const dstd::Pair<const Series*, const Series*>> parts,
    const Check& check) {
    dstd::Vector<std::size_t> order(parts.size());
    std::iota(order.begin(), order.end(), std::size_t{0});
    do {
        dstd::Vector<dstd::Pair<const Series*, const Series*>> in;
        dstd::String name;
        for (const std::size_t i : order) {
            in.push_back(parts[i]);
            name += dstd::to_string(i);
        }
        CAPTURE(name);
        auto ways = fold_ways(specs, in);
        for (std::size_t way = 0; way < ways.size(); ++way) {
            CAPTURE(way);
            check(dstd::Span<const std::size_t>(order), *ways[way]);
        }
    } while (std::next_permutation(order.begin(), order.end()));
}

}  // namespace

TEST_CASE("keys and values of two float widths meet as Float64") {
    const double close = 1.0 + std::ldexp(1.0, -40);
    const float narrow[] = {1.0f, 2.5f};
    const double wide[] = {1.0, close};
    const std::int64_t whole[] = {1, 16777217};
    const Series f16 = test_types::make_float16(narrow);
    const Series f32 = Series::flat(TypeId::Float32, narrow, 2);
    const Series f64 = Series::flat_f64(wide, 2);
    const Series i64 = Series::flat_i64(whole, 2);
    const std::int64_t ones[] = {1, 1};
    const Series one = Series::flat_i64(ones, 2);
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
    const dstd::Vector<AggSpec> ends{AggSpec{AggOp::First, 0, "f"},
                                     AggSpec{AggOp::Last, 0, "l"},
                                     AggSpec{AggOp::Max, 0, "hi"}};
    const Series* const narrows[] = {&f16, &f32};
    const Series* const wides[] = {&f64, &i64};
    for (const Series* a : narrows)
        for (const Series* b : wides) {
            CAPTURE(a == &f16);
            CAPTURE(b == &i64);
            const double top = b == &i64 ? 16777217.0 : close;
            const dstd::Pair<const Series*, const Series*> keyed[] = {
                {a, &one}, {b, &one}};
            in_every_order(sum, keyed, [&](auto, dataframe::AggState& st) {
                const DataFrame r =
                    dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
                REQUIRE(r.column("k").type() == TypeId::Float64);
                CHECK(r.num_rows() == 3);
                REQUIRE(row_of_f64(r, 1.0) >= 0);
                CHECK(r.column("s").data<std::int64_t>()[row_of_f64(r, 1.0)] ==
                      2);
                CHECK(row_of_f64(r, top) >= 0);
            });
            const dstd::Pair<const Series*, const Series*> valued[] = {
                {&one, a}, {&one, b}};
            in_every_order(
                ends, valued, [&](auto order, dataframe::AggState& st) {
                    const DataFrame r =
                        dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
                    REQUIRE(r.num_rows() == 1);
                    for (std::size_t c = 1; c < 4; ++c)
                        REQUIRE(r.columns[c].type() == TypeId::Float64);
                    CHECK(r.column("f").data<double>()[0] == 1.0);
                    CHECK(r.column("l").data<double>()[0] ==
                          (order.back() == 0 ? 2.5 : top));
                    CHECK(r.column("hi").data<double>()[0] ==
                          std::max(2.5, top));
                });
        }
}

TEST_CASE("a Float32, a Float64 and a JSON part keep each value") {
    const double close = 1.0 + std::ldexp(1.0, -40);
    const float narrow[] = {1.0f, 2.5f};
    const double wide[] = {1.0, close};
    const dstd::Vector<dstd::String> text{dstd::double_text(2.5), "[1]"};
    const Series f16 = test_types::make_float16(narrow);
    const Series f32 = Series::flat(TypeId::Float32, narrow, 2);
    const Series f64 = Series::flat_f64(wide, 2);
    const Series json = Series::strings(text).as_json();
    const std::int64_t ones[] = {1, 1};
    const Series one = Series::flat_i64(ones, 2);
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
    const dstd::Vector<AggSpec> ends{AggSpec{AggOp::First, 0, "f"},
                                     AggSpec{AggOp::Last, 0, "l"}};
    for (const Series* a : {&f16, &f32}) {
        CAPTURE(a == &f16);
        const dstd::Pair<const Series*, const Series*> keyed[] = {
            {a, &one}, {&f64, &one}, {&json, &one}};
        in_every_order(sum, keyed, [&](auto, dataframe::AggState& st) {
            const DataFrame r =
                dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
            REQUIRE(r.column("k").is_json());
            CHECK(r.num_rows() == 4);
            const auto sum_at = [&](dstd::StringView key) {
                const std::int64_t at = row_of_text(r, key);
                return at < 0 ? 0 : r.column("s").data<std::int64_t>()[at];
            };
            CHECK(sum_at(dstd::double_text(1.0)) == 2);
            CHECK(sum_at(dstd::double_text(close)) == 1);
            CHECK(sum_at(dstd::double_text(2.5)) == 2);
            CHECK(sum_at("[1]") == 1);
        });
        const dstd::Pair<const Series*, const Series*> valued[] = {
            {&one, a}, {&one, &f64}, {&one, &json}};
        const dstd::String firsts[] = {dstd::double_text(1.0),
                                       dstd::double_text(1.0), text[0]};
        const dstd::String lasts[] = {dstd::double_text(2.5),
                                      dstd::double_text(close), text[1]};
        in_every_order(ends, valued, [&](auto order, dataframe::AggState& st) {
            const DataFrame r =
                dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("f").string_at(0) == firsts[order.front()]);
            CHECK(r.column("l").string_at(0) == lasts[order.back()]);
        });
    }
}

TEST_CASE("a value set of two float widths holds each value as a double") {
    const float narrow[] = {0.1f, 2.5f};
    const double wide[] = {0.1, 2.5};
    const Series f32 = Series::flat(TypeId::Float32, narrow, 2);
    const Series f64 = Series::flat_f64(wide, 2);
    const std::int64_t ones[] = {1, 1};
    const Series one = Series::flat_i64(ones, 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::SetUnion, 0, "u"},
                                      AggSpec{AggOp::SetUnion, 0, "t", 1.0}};
    const dstd::Pair<const Series*, const Series*> parts[] = {{&one, &f32},
                                                              {&one, &f64}};
    in_every_order(specs, parts, [&](auto, dataframe::AggState& st) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        REQUIRE(r.num_rows() == 1);
        CHECK(r.column("u").string_at(0) ==
              dstd::fmt<"{}\x1e{}\x1e{}">(
                  dstd::double_text(0.1),
                  dstd::double_text(static_cast<double>(0.1f)),
                  dstd::double_text(2.5)));
        const Series items = r.column("t").child(0);
        REQUIRE(items.length() == 3);
        CHECK(items.data<double>()[0] == 0.1);
        CHECK(items.data<double>()[1] == static_cast<double>(0.1f));
        CHECK(items.data<double>()[2] == 2.5);
    });
}

TEST_CASE("a Float32 has one text beside Float64 and JSON") {
    const float narrow[] = {0.1f};
    const double wide[] = {2.5};
    const dstd::Vector<dstd::String> text{"[1]"};
    const Series f32 = Series::flat(TypeId::Float32, narrow, 1);
    const Series f64 = Series::flat_f64(wide, 1);
    const Series json = Series::strings(text).as_json();
    const std::int64_t ones[] = {1};
    const Series one = Series::flat_i64(ones, 1);
    const dstd::String tenth = dstd::double_text(static_cast<double>(0.1f));
    const dstd::Pair<const Series*, const Series*> keyed[] = {
        {&f32, &one}, {&f64, &one}, {&json, &one}, {&f32, &one}};
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
    in_every_order(sum, keyed, [&](auto, dataframe::AggState& st) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        CHECK(r.num_rows() == 3);
        const std::int64_t at = row_of_text(r, tenth);
        REQUIRE(at >= 0);
        CHECK(r.column("s").data<std::int64_t>()[at] == 2);
    });
    const dstd::Pair<const Series*, const Series*> valued[] = {
        {&one, &f32}, {&one, &f64}, {&one, &json}, {&one, &f32}};
    const dstd::String texts[] = {tenth, dstd::double_text(2.5), text[0],
                                  tenth};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::First, 0, "f"},
                                      AggSpec{AggOp::Last, 0, "l"},
                                      AggSpec{AggOp::SetUnion, 0, "u"},
                                      AggSpec{AggOp::SetUnion, 0, "t", 1.0}};
    in_every_order(specs, valued, [&](auto order, dataframe::AggState& st) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        REQUIRE(r.num_rows() == 1);
        CHECK(r.column("f").string_at(0) == texts[order.front()]);
        CHECK(r.column("l").string_at(0) == texts[order.back()]);
        CHECK(r.column("u").string_at(0) ==
              dstd::fmt<"{}\x1e{}\x1e{}">(tenth, texts[1], texts[2]));
        const Series items = r.column("t").child(0);
        REQUIRE(items.length() == 3);
        for (std::int64_t i = 0; i < 3; ++i)
            CHECK(items.string_at(i) == texts[static_cast<std::size_t>(i)]);
    });
    // A concat of the same parts keys as the parts do.
    const Series* const parts[] = {&json, &f32};
    const Series whole = dftu_utils_test::ok(dataframe::concat_columns(parts));
    CHECK(whole.string_at(1) == tenth);
}

TEST_CASE("a merge of many keeps one group a key when JSON comes") {
    const float reals[] = {0.1f};
    // Past 2^53, so its double is another number.
    const std::int64_t whole[] = {9007199254740993};
    const double other[] = {2.5};
    const dstd::Vector<dstd::String> text{"[1]"};
    const Series f32 = Series::flat(TypeId::Float32, reals, 1);
    const Series i64 = Series::flat_i64(whole, 1);
    const std::int64_t ones[] = {1};
    const Series one = Series::flat_i64(ones, 1);
    const Series f64 = Series::flat_f64(other, 1);
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
    const dstd::Vector<AggSpec> count{AggSpec{AggOp::Distinct, 0, "n"}};
    for (const Series* twice : {&f32, &i64}) {
        CAPTURE(twice == &i64);
        const Series* const cells[] = {twice, twice, &f64, &json};
        const dstd::String same =
            twice == &i64 ? "9007199254740993"
                          : dstd::double_text(static_cast<double>(reals[0]));
        dstd::Vector<std::size_t> order{0, 1, 2, 3};
        do {
            CAPTURE(order[0]);
            CAPTURE(order[1]);
            CAPTURE(order[2]);
            dstd::Vector<dataframe::AggStatePtr> keyed;
            dstd::Vector<dataframe::AggStatePtr> valued;
            std::int64_t base = 0;
            for (const std::size_t i : order) {
                const dstd::Pair<const Series*, const Series*> k[] = {
                    {cells[i], &one}};
                const dstd::Pair<const Series*, const Series*> v[] = {
                    {&one, cells[i]}};
                keyed.push_back(fed(sum, k, base));
                valued.push_back(fed(count, v, base));
                ++base;
            }
            auto by_key = dftu_utils_test::ok(
                dataframe::agg_merge_many(std::move(keyed)));
            const DataFrame r =
                dftu_utils_test::ok(dataframe::agg_finalize(*by_key, "k"));
            CHECK(r.num_rows() == 3);
            const std::int64_t at = row_of_text(r, same);
            REQUIRE(at >= 0);
            CHECK(r.column("s").data<std::int64_t>()[at] == 2);
            auto distinct = dftu_utils_test::ok(
                dataframe::agg_merge_many(std::move(valued)));
            CHECK(dftu_utils_test::ok(dataframe::agg_finalize(*distinct, "k"))
                      .column("n")
                      .data<std::int64_t>()[0] == 3);
        } while (std::next_permutation(order.begin(), order.end()));
    }
}

TEST_CASE("a merge of many refuses a key type with no JSON text") {
    const std::int64_t whole[] = {1000};
    const dstd::Vector<dstd::String> text{"[1]"};
    const dstd::Vector<dstd::String> word{"a"};
    const Series i64 = Series::flat_i64(whole, 1);
    const Series json = Series::strings(text).as_json();
    const Series plain = Series::strings(word);
    const Series when = test_types::make_temporal<std::int64_t>(
        TypeId::Timestamp, whole, TimeUnit::Micro);
    const Series bytes = plain.cast(TypeId::Binary);
    REQUIRE(bytes.type() == TypeId::Binary);
    const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "s"}};
    const Series* const mixes[][3] = {{&i64, &json, &when},
                                      {&plain, &i64, &bytes}};
    for (const auto& cells : mixes) {
        CAPTURE(cells[0] == &plain);
        dstd::Vector<std::size_t> order{0, 1, 2};
        do {
            CAPTURE(order[0]);
            CAPTURE(order[1]);
            dstd::Vector<dataframe::AggStatePtr> parts;
            std::int64_t base = 0;
            for (const std::size_t i : order) {
                const dstd::Pair<const Series*, const Series*> k[] = {
                    {cells[i], &i64}};
                parts.push_back(fed(sum, k, base++));
            }
            CHECK(!dataframe::agg_merge_many(std::move(parts)).has_value());
        } while (std::next_permutation(order.begin(), order.end()));
    }
}

TEST_CASE("a merge of many counts a value once beside a part of nulls") {
    // Past 2^53, so its double is another number.
    const std::int64_t whole[] = {9007199254740993};
    const std::int64_t ones[] = {1};
    const double real[] = {2.5};
    const std::uint8_t none[] = {0};
    const dstd::Vector<dstd::String> text{"[1]"};
    const Series i64 = Series::flat_i64(whole, 1);
    const Series one = Series::flat_i64(ones, 1);
    const Series f64 = Series::flat_f64(real, 1);
    const Series null = Series::flat(TypeId::Int64, ones, 1, none);
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Distinct, 0, "n"},
                                      AggSpec{AggOp::CountValid, 0, "c"}};
    const Series* const cells[] = {&i64, &i64, &f64, &null, &json};
    dstd::Vector<std::size_t> order{0, 1, 2, 3, 4};
    do {
        CAPTURE(order[0]);
        CAPTURE(order[1]);
        CAPTURE(order[2]);
        CAPTURE(order[3]);
        dstd::Vector<dataframe::AggStatePtr> parts;
        std::int64_t base = 0;
        for (const std::size_t i : order) {
            const dstd::Pair<const Series*, const Series*> v[] = {
                {&one, cells[i]}};
            parts.push_back(fed(specs, v, base++));
        }
        auto merged =
            dftu_utils_test::ok(dataframe::agg_merge_many(std::move(parts)));
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(*merged, "k"));
        CHECK(r.column("n").data<std::int64_t>()[0] == 3);
        CHECK(r.column("c").data<std::int64_t>()[0] == 4);
    } while (std::next_permutation(order.begin(), order.end()));
}

TEST_CASE("a key column of numbers then text keys by its JSON text") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<dstd::String> sk{"a", "1"};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series ks = Series::strings(sk);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool ints_first : {true, false}) {
        const dstd::Pair<const Series*, const Series*> a =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ki, &a1}
                       : dstd::Pair<const Series*, const Series*>{&ks, &a2};
        const dstd::Pair<const Series*, const Series*> b =
            ints_first ? dstd::Pair<const Series*, const Series*>{&ks, &a2}
                       : dstd::Pair<const Series*, const Series*>{&ki, &a1};
        for (const DataFrame& r : both_ways(specs, a, b)) {
            CAPTURE(ints_first);
            REQUIRE(r.column("k").type() == TypeId::String);
            CHECK(r.column("k").is_json());
            REQUIRE(r.num_rows() == 4);
            const auto sum_at = [&](dstd::StringView key) {
                const std::int64_t at = row_of_text(r, key);
                REQUIRE(at >= 0);
                return r.column("s").data<std::int64_t>()[at];
            };
            CHECK(sum_at("1") == 10);
            CHECK(sum_at("2") == 20);
            CHECK(sum_at("\"a\"") == 1);
            CHECK(sum_at("\"1\"") == 2);
        }
    }
}

TEST_CASE("a numeric aggregate over numbers then text is refused") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<dstd::String> text{"a", "b"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::strings(text);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> iv{&i};
    const dstd::Vector<const Series*> sv{&s};
    auto st = dataframe::agg_new({AggSpec{AggOp::Sum, 0, "s"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, iv));
    const dstd::Result<void> sum = dataframe::agg_accumulate(*st, keys, sv);
    REQUIRE_FALSE(sum.has_value());
    CHECK(dstd::String(sum.error().message())
              .find("reduces a String column numerically") !=
          dstd::String::npos);
    // A count reads text: numbers and text meet as JSON text, as one column
    // of both holds them.
    auto a = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
    auto b = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*a, keys, iv));
    dftu_utils_test::ok(dataframe::agg_accumulate(*b, keys, sv));
    dftu_utils_test::ok(dataframe::agg_merge(*a, *b));
    CHECK(dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"))
              .column("n")
              .data<std::int64_t>()[0] == 4);
    dftu_utils_test::ok(dataframe::agg_accumulate(*b, keys, iv));
    CHECK(dftu_utils_test::ok(dataframe::agg_finalize(*b, "k"))
              .column("n")
              .data<std::int64_t>()[0] == 4);
    // A sum beside the count still refuses the text.
    auto c = dataframe::agg_new(
        {AggSpec{AggOp::CountValid, 0, "n"}, AggSpec{AggOp::Sum, 0, "s"}}, {});
    dftu_utils_test::ok(dataframe::agg_accumulate(*c, keys, iv));
    CHECK_FALSE(dataframe::agg_accumulate(*c, keys, sv).has_value());
}

TEST_CASE("a value column with no value in one part takes the other's type") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<dstd::String> text{"/x", "/y"};
    const dstd::Vector<std::uint64_t> big{(std::uint64_t{1} << 63) + 5, 3};
    const Series k = Series::flat_i64(zero.data(), 2);
    // A part that lacks the column holds nulls under a placeholder type.
    const Series none = Series::nulls(TypeId::Int64, 2);
    const Series s = Series::strings(text);
    const Series u = Series::flat(TypeId::Uint64, big.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::CountValid, 0, "c"},
                                      AggSpec{AggOp::First, 0, "f"},
                                      AggSpec{AggOp::Last, 0, "l"}};
    const dstd::Vector<AggSpec> numeric{
        AggSpec{AggOp::CountValid, 0, "c"}, AggSpec{AggOp::First, 0, "f"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"}};
    for (const bool none_first : {true, false}) {
        CAPTURE(none_first);
        const dstd::Pair<const Series*, const Series*> n{&k, &none};
        const dstd::Pair<const Series*, const Series*> t{&k, &s};
        for (const DataFrame& r :
             both_ways(specs, none_first ? n : t, none_first ? t : n)) {
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("c").data<std::int64_t>()[0] == 2);
            REQUIRE(r.column("f").type() == TypeId::String);
            CHECK(r.column("f").string_at(0) == "/x");
            CHECK(r.column("l").string_at(0) == "/y");
        }
        const dstd::Pair<const Series*, const Series*> w{&k, &u};
        for (const DataFrame& r :
             both_ways(numeric, none_first ? n : w, none_first ? w : n)) {
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("c").data<std::int64_t>()[0] == 2);
            REQUIRE(r.column("f").type() == TypeId::Uint64);
            CHECK(r.column("f").data<std::uint64_t>()[0] == big[0]);
            REQUIRE(r.column("hi").type() == TypeId::Uint64);
            CHECK(r.column("hi").data<std::uint64_t>()[0] == big[0]);
            CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
        }
    }
}

TEST_CASE("a key column with no value in one part takes the other's type") {
    const dstd::Vector<dstd::String> text{"x", "x"};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series none = Series::nulls(TypeId::Int64, 2);
    const Series ks = Series::strings(text);
    const Series a1 = Series::flat_i64(v1.data(), 2);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    for (const bool none_first : {true, false}) {
        CAPTURE(none_first);
        const dstd::Pair<const Series*, const Series*> n{&none, &a1};
        const dstd::Pair<const Series*, const Series*> t{&ks, &a2};
        for (const DataFrame& r :
             both_ways(specs, none_first ? n : t, none_first ? t : n)) {
            REQUIRE(r.num_rows() == 2);
            const Series& key = r.column("k");
            REQUIRE(key.type() == TypeId::String);
            CHECK_FALSE(key.is_json());
            const std::int64_t x = key.is_null(0) ? 1 : 0;
            CHECK(key.is_null(1 - x));
            CHECK(key.string_at(x) == "x");
            CHECK(r.column("s").data<std::int64_t>()[x] == 3);
            CHECK(r.column("s").data<std::int64_t>()[1 - x] == 30);
        }
    }
}

TEST_CASE("an Int64 and a UInt64 column meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7, 9};
    const dstd::Vector<std::int64_t> minus{-1, 9};
    const dstd::Vector<std::uint64_t> large{past, 3};
    const dstd::Vector<std::uint64_t> small{5, 3};
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<dstd::String> read{"read", "read"};
    const Series kz = Series::flat_i64(zero.data(), 2);
    const Series ks = Series::strings(read);
    const Series i7 = Series::flat_i64(seven.data(), 2);
    const Series im = Series::flat_i64(minus.data(), 2);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 2);
    const Series us = Series::flat(TypeId::Uint64, small.data(), 2);
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::First, 0, "f"}, AggSpec{AggOp::Last, 0, "l"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"},
        AggSpec{AggOp::Sum, 0, "s"}};
    // Each (Int64 part, UInt64 part, the type they meet in).
    struct Case {
        const Series* i;
        const Series* u;
        TypeId want;
    };
    for (const Case& c :
         {Case{&i7, &ul, TypeId::Uint64}, Case{&im, &us, TypeId::Int64},
          Case{&im, &ul, TypeId::Float64}})
        for (const bool int_first : {true, false})
            for (const Series* k : {&kz, &ks}) {
                CAPTURE(type_name(c.want));
                CAPTURE(int_first);
                CAPTURE(k == &ks);
                const dstd::Pair<const Series*, const Series*> a{k, c.i};
                const dstd::Pair<const Series*, const Series*> b{k, c.u};
                for (const DataFrame& r :
                     both_ways(specs, int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    REQUIRE(r.column("f").type() == c.want);
                    REQUIRE(r.column("hi").type() == c.want);
                    const std::int64_t f = int_first
                                               ? c.i->data<std::int64_t>()[0]
                                               : c.u->data<std::int64_t>()[0];
                    const std::int64_t l = int_first
                                               ? c.u->data<std::int64_t>()[1]
                                               : c.i->data<std::int64_t>()[1];
                    if (c.want == TypeId::Uint64) {
                        CHECK(r.column("f").data<std::int64_t>()[0] == f);
                        CHECK(r.column("l").data<std::int64_t>()[0] == l);
                        CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                        CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
                        REQUIRE(r.column("s").type() == TypeId::Uint64);
                        CHECK(r.column("s").data<std::uint64_t>()[0] ==
                              past + 7 + 9 + 3);
                    } else if (c.want == TypeId::Int64) {
                        CHECK(r.column("f").data<std::int64_t>()[0] == f);
                        CHECK(r.column("l").data<std::int64_t>()[0] == l);
                        CHECK(r.column("hi").data<std::int64_t>()[0] == 9);
                        CHECK(r.column("lo").data<std::int64_t>()[0] == -1);
                        REQUIRE(r.column("s").type() == TypeId::Int64);
                        CHECK(r.column("s").data<std::int64_t>()[0] == 16);
                    }
                }
                // The light cells, which a state of these reducers alone keeps.
                for (const DataFrame& r :
                     both_ways({AggSpec{AggOp::Max, 0, "hi"},
                                AggSpec{AggOp::Min, 0, "lo"}},
                               int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    REQUIRE(r.column("hi").type() == c.want);
                    REQUIRE(r.column("lo").type() == c.want);
                    if (c.want == TypeId::Float64) {
                        CHECK(r.column("hi").data<double>()[0] ==
                              static_cast<double>(past));
                        CHECK(r.column("lo").data<double>()[0] == -1.0);
                    } else if (c.want == TypeId::Uint64) {
                        CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                        CHECK(r.column("lo").data<std::uint64_t>()[0] == 3);
                    } else {
                        CHECK(r.column("hi").data<std::int64_t>()[0] == 9);
                        CHECK(r.column("lo").data<std::int64_t>()[0] == -1);
                    }
                }
                // A max alone or a sum alone keeps no min, and a min alone no
                // max, so no cell shows the top bit; the type is still the
                // one the full cells give.
                const std::uint64_t top = c.want == TypeId::Int64 ? 9 : past;
                for (const DataFrame& r :
                     both_ways({AggSpec{AggOp::Max, 0, "hi"}},
                               int_first ? a : b, int_first ? b : a)) {
                    REQUIRE(r.num_rows() == 1);
                    const Series& hi = r.column("hi");
                    REQUIRE(hi.type() == c.want);
                    if (hi.type() == TypeId::Float64)
                        CHECK(hi.data<double>()[0] == static_cast<double>(top));
                    else
                        CHECK(hi.data<std::uint64_t>()[0] == top);
                }
                for (const AggOp op : {AggOp::Sum, AggOp::Min})
                    for (const DataFrame& r :
                         both_ways({AggSpec{op, 0, "v"}}, int_first ? a : b,
                                   int_first ? b : a)) {
                        CAPTURE(static_cast<int>(op));
                        REQUIRE(r.num_rows() == 1);
                        REQUIRE(r.column("v").type() == c.want);
                    }
            }
    // A sum alone keeps neither, and a negative total must survive.
    const dstd::Vector<std::int64_t> mixed{-10, 1};
    const dstd::Vector<std::uint64_t> few{3, 2};
    const Series in = Series::flat_i64(mixed.data(), 2);
    const Series uf = Series::flat(TypeId::Uint64, few.data(), 2);
    for (const bool int_first : {true, false}) {
        CAPTURE(int_first);
        const dstd::Pair<const Series*, const Series*> a{&kz, &in};
        const dstd::Pair<const Series*, const Series*> b{&kz, &uf};
        for (const DataFrame& r :
             both_ways({AggSpec{AggOp::Sum, 0, "s"}}, int_first ? a : b,
                       int_first ? b : a)) {
            REQUIRE(r.num_rows() == 1);
            const Series& s = r.column("s");
            REQUIRE_FALSE(s.is_null(0));
            REQUIRE(s.type() == TypeId::Int64);
            CHECK(s.data<std::int64_t>()[0] == -4);
        }
    }
}

TEST_CASE("an Int64 and a UInt64 key column meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7};
    const dstd::Vector<std::int64_t> minus{-1};
    const dstd::Vector<std::uint64_t> large{past};
    const dstd::Vector<std::uint64_t> small{5};
    const dstd::Vector<std::int64_t> one{1};
    const dstd::Vector<std::int64_t> two{2};
    const Series i7 = Series::flat_i64(seven.data(), 1);
    const Series im = Series::flat_i64(minus.data(), 1);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 1);
    const Series us = Series::flat(TypeId::Uint64, small.data(), 1);
    const Series v1 = Series::flat_i64(one.data(), 1);
    const Series v2 = Series::flat_i64(two.data(), 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    struct Case {
        const Series* i;
        const Series* u;
        TypeId want;
    };
    for (const Case& c :
         {Case{&i7, &ul, TypeId::Uint64}, Case{&im, &us, TypeId::Int64}})
        for (const bool int_first : {true, false}) {
            CAPTURE(type_name(c.want));
            CAPTURE(int_first);
            const dstd::Pair<const Series*, const Series*> a{c.i, &v1};
            const dstd::Pair<const Series*, const Series*> b{c.u, &v2};
            for (const DataFrame& r :
                 both_ways(specs, int_first ? a : b, int_first ? b : a)) {
                REQUIRE(r.num_rows() == 2);
                const Series& key = r.column("k");
                REQUIRE(key.type() == c.want);
                const std::int64_t at_i =
                    key.data<std::int64_t>()[0] == c.i->data<std::int64_t>()[0]
                        ? 0
                        : 1;
                CHECK(key.data<std::int64_t>()[at_i] ==
                      c.i->data<std::int64_t>()[0]);
                CHECK(key.data<std::int64_t>()[1 - at_i] ==
                      c.u->data<std::int64_t>()[0]);
                CHECK(r.column("s").data<std::int64_t>()[at_i] == 1);
                CHECK(r.column("s").data<std::int64_t>()[1 - at_i] == 2);
            }
        }
}

TEST_CASE("a seeded text key meets an integer key as text") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    const auto seeded = [&] {
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        FieldStat f;
        f.add(std::uint64_t{10});
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        for (const char* key : {"7", "8"})
            dftu_utils_test::ok(dataframe::agg_seed_group(
                *st, dftu_utils_test::span_of<dstd::String>({key}), {}, 1,
                values));
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    const auto rows = [&](TypeId type) {
        const std::int64_t k[3] = {7, 9, 0};
        const std::uint64_t v[3] = {1, 2, 3};
        const std::uint8_t valid = 0b011;
        const Series key = Series::flat(type, k, 3, &valid);
        const Series value = Series::flat(TypeId::Uint64, v, 3);
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(dataframe::agg_accumulate(
            *st, dftu_utils_test::span_of<const Series*>({&key}),
            dftu_utils_test::span_of<const Series*>({&value}), 0, 3));
        return st;
    };
    for (const TypeId type : {TypeId::Int64, TypeId::Uint64})
        for (const bool seeded_first : {true, false})
            for (const bool many : {false, true}) {
                CAPTURE(seeded_first);
                CAPTURE(many);
                auto a = seeded_first ? seeded() : rows(type);
                auto b = seeded_first ? rows(type) : seeded();
                if (many) {
                    dstd::Vector<dataframe::AggStatePtr> parts;
                    parts.push_back(std::move(a));
                    parts.push_back(std::move(b));
                    a = dftu_utils_test::ok(
                        dataframe::agg_merge_many(std::move(parts)));
                } else {
                    dftu_utils_test::ok(dataframe::agg_merge(*a, *b));
                }
                const DataFrame r =
                    dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"));
                REQUIRE(r.num_rows() == 4);
                dstd::Map<dstd::String, double> sums;
                const Series total = r.columns[1].cast(TypeId::Float64);
                for (std::int64_t i = 0; i < 4; ++i)
                    sums[r.columns[0].is_null(i)
                             ? dstd::String("null")
                             : dstd::String(r.columns[0].string_at(i))] =
                        total.data<double>()[i];
                CHECK(sums == dstd::Map<dstd::String, double>{
                                  {"7", 11}, {"8", 10}, {"9", 2}, {"null", 3}});
            }
}

TEST_CASE("three partials with seeded and integer keys merge in any order") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    const auto seeded = [&] {
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        FieldStat f;
        f.add(std::uint64_t{10});
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        dftu_utils_test::ok(dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"7"}), {}, 1, values));
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    const auto rows = [&] {
        const std::int64_t k[1] = {7};
        const std::uint64_t v[1] = {1};
        const Series key = Series::flat(TypeId::Int64, k, 1);
        const Series value = Series::flat(TypeId::Uint64, v, 1);
        auto st = dataframe::agg_new(specs);
        dftu_utils_test::ok(dataframe::agg_accumulate(
            *st, dftu_utils_test::span_of<const Series*>({&key}),
            dftu_utils_test::span_of<const Series*>({&value}), 0, 1));
        return st;
    };
    // Bit i of `kinds` tells whether partial i is a seeded one.
    for (int kinds = 1; kinds < 7; ++kinds)
        for (const bool many : {false, true})
            for (const bool wire : {false, true}) {
                CAPTURE(kinds);
                CAPTURE(many);
                CAPTURE(wire);
                dstd::Vector<dataframe::AggStatePtr> parts;
                double want = 0;
                for (int i = 0; i < 3; ++i) {
                    const bool seed = ((kinds >> i) & 1) != 0;
                    parts.push_back(seed ? seeded() : rows());
                    want += seed ? 10 : 1;
                }
                dataframe::AggStatePtr all;
                if (many) {
                    all = dftu_utils_test::ok(
                        dataframe::agg_merge_many(std::move(parts)));
                } else {
                    all = std::move(parts[0]);
                    dftu_utils_test::ok(dataframe::agg_merge(*all, *parts[1]));
                    if (wire)
                        all = dftu_utils_test::ok(
                            dataframe::agg_deserialize(dftu_utils_test::ok(
                                dataframe::agg_serialize(*all))));
                    dftu_utils_test::ok(dataframe::agg_merge(*all, *parts[2]));
                }
                const DataFrame r =
                    dftu_utils_test::ok(dataframe::agg_finalize(*all, "k"));
                REQUIRE(r.num_rows() == 1);
                CHECK(r.columns[0].string_at(0) == "7");
                CHECK(r.columns[1].cast(TypeId::Float64).data<double>()[0] ==
                      want);
            }
}

TEST_CASE("agg_regroup cuts a seeded bucket past int64") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    auto st = dataframe::agg_new(specs);
    dataframe::agg_seed_begin(*st, 1);
    FieldStat f;
    f.add(std::uint64_t{1});
    const dstd::Vector<dataframe::AggSeedValue> values{
        dataframe::AggSeedValue{0, f, nullptr}};
    for (const char* key : {"9223372036854776500", "9223372036854776900",
                            "18446744073709551000", "1500", "-1500"})
        dftu_utils_test::ok(dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({key}), {}, 1, values));
    dataframe::agg_seed_finalize(*st);
    const std::int32_t keep = 0;
    const auto coarse = dftu_utils_test::ok(dataframe::agg_regroup(
        *st, dstd::Span<const std::int32_t>(&keep, 1), 1000));
    const DataFrame r =
        dftu_utils_test::ok(dataframe::agg_finalize(*coarse, "k"));
    dstd::Map<dstd::String, double> sums;
    const Series total = r.columns[1].cast(TypeId::Float64);
    for (std::int64_t i = 0; i < r.num_rows(); ++i)
        sums[dstd::String(r.columns[0].string_at(i))] = total.data<double>()[i];
    CHECK(sums == dstd::Map<dstd::String, double>{{"9223372036854776000", 2},
                                                  {"18446744073709551000", 1},
                                                  {"1000", 1},
                                                  {"-1000", 1}});
}

TEST_CASE("a lost spread stays lost when the values turn into floats") {
    const FieldStat totals = FieldStat::totals(2, 14, 6, 8);
    FieldStat one;
    one.add(8.0);
    for (const bool totals_first : {true, false}) {
        CAPTURE(totals_first);
        FieldStat s = totals_first ? totals : one;
        s.merge(totals_first ? one : totals);
        CHECK(s.domain == dataframe::FieldStatDomain::F64);
        CHECK(s.spread_lost());
        CHECK(s.n == 3);
        CHECK(s.total() == 22.0);

        const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Std, 0, "sd"},
                                          AggSpec{AggOp::Mean, 0, "m"}};
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, s, nullptr}};
        dftu_utils_test::ok(dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 3, values));
        dataframe::agg_seed_finalize(*st);
        const auto read = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*st))));
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(*read, "k"));
        CHECK(r.column("sd").is_null(0));
        CHECK(r.column("m").data<double>()[0] == 22.0 / 3);
    }
}

TEST_CASE("seeded Int64 and UInt64 partials meet as integers") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::Min, 0, "lo"},
                                      AggSpec{AggOp::Sum, 0, "s"}};
    // A partial as the view's fold seeds it: one group, one value twice.
    const auto seeded = [&](auto v) {
        FieldStat f;
        f.add(v);
        f.add(v);
        auto st = dataframe::agg_new(specs);
        dataframe::agg_seed_begin(*st, 1);
        const dstd::Vector<dataframe::AggSeedValue> values{
            dataframe::AggSeedValue{0, f, nullptr}};
        dftu_utils_test::ok(dataframe::agg_seed_group(
            *st, dftu_utils_test::span_of<dstd::String>({"k"}), {}, 2, values));
        dataframe::agg_seed_finalize(*st);
        return st;
    };
    for (const bool int_first : {true, false})
        for (const bool negative : {false, true}) {
            CAPTURE(int_first);
            CAPTURE(negative);
            const std::int64_t i = negative ? -1 : 7;
            for (const bool many : {false, true}) {
                auto a = int_first ? seeded(i) : seeded(past);
                auto b = int_first ? seeded(past) : seeded(i);
                DataFrame r;
                if (many) {
                    dstd::Vector<dataframe::AggStatePtr> parts;
                    parts.push_back(std::move(a));
                    parts.push_back(std::move(b));
                    auto m = dftu_utils_test::ok(
                        dataframe::agg_merge_many(std::move(parts)));
                    r = dftu_utils_test::ok(dataframe::agg_finalize(*m, "k"));
                } else {
                    dftu_utils_test::ok(dataframe::agg_merge(*a, *b));
                    r = dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"));
                }
                REQUIRE(r.num_rows() == 1);
                if (negative) {
                    REQUIRE(r.column("hi").type() == TypeId::Float64);
                    CHECK(r.column("hi").data<double>()[0] ==
                          static_cast<double>(past));
                    CHECK(r.column("lo").data<double>()[0] == -1.0);
                } else {
                    REQUIRE(r.column("hi").type() == TypeId::Uint64);
                    CHECK(r.column("hi").data<std::uint64_t>()[0] == past);
                    CHECK(r.column("lo").data<std::uint64_t>()[0] == 7);
                }
            }
        }
}

TEST_CASE("agg_merge leaves the partial it reads as it was") {
    const dstd::Vector<std::int64_t> ik{1, 2};
    const dstd::Vector<double> fk{1.0, 2.5};
    const dstd::Vector<std::int64_t> iv{1, 2};
    const dstd::Vector<double> fv{0.5, 1.5};
    const Series ki = Series::flat_i64(ik.data(), 2);
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series vi = Series::flat_i64(iv.data(), 2);
    const Series vf = Series::flat_f64(fv.data(), 2);
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"}, AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"}, AggSpec{AggOp::First, 0, "f"},
        AggSpec{AggOp::Last, 0, "l"}};
    for (const auto* specs : {&light, &full}) {
        CAPTURE(specs == &full);
        const dstd::Pair<const Series*, const Series*> ints[] = {{&ki, &vi}};
        const dstd::Pair<const Series*, const Series*> reals[] = {{&kf, &vf}};
        auto a = fed(*specs, ints);
        auto b = fed(*specs, reals);
        const DataFrame before =
            dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"));
        dftu_utils_test::ok(dataframe::agg_merge(*b, *a));
        const DataFrame after =
            dftu_utils_test::ok(dataframe::agg_finalize(*a, "k"));
        REQUIRE(after.num_rows() == before.num_rows());
        REQUIRE(after.num_columns() == before.num_columns());
        for (std::size_t c = 0; c < before.num_columns(); ++c) {
            CAPTURE(c);
            const Series& x = before.columns[c];
            const Series& y = after.columns[c];
            REQUIRE(y.type() == x.type());
            REQUIRE(x.type() == TypeId::Int64);
            for (std::int64_t i = 0; i < x.length(); ++i)
                CHECK(y.data<std::int64_t>()[i] == x.data<std::int64_t>()[i]);
        }
        const DataFrame merged =
            dftu_utils_test::ok(dataframe::agg_finalize(*b, "k"));
        REQUIRE(merged.num_rows() == 3);
        REQUIRE(merged.column("s").type() == TypeId::Float64);
        CHECK(merged.column("s").data<double>()[row_of_f64(merged, 1.0)] ==
              1.5);
    }
}

TEST_CASE("an integer key past 2^53 meets a float key as a reader rounds it") {
    constexpr std::int64_t E = std::int64_t{1} << 53;
    const dstd::Vector<double> fk{2.5, static_cast<double>(E)};
    const dstd::Vector<std::int64_t> v1{10, 20};
    const dstd::Vector<std::int64_t> v2{1, 2};
    const Series kf = Series::flat_f64(fk.data(), 2);
    const Series a1 = Series::flat_i64(v1.data(), 1);
    const Series a2 = Series::flat_i64(v2.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
    // 2^53 is a float; 2^53 + 1 rounds to it, as one file of both reads.
    for (const std::int64_t big : {E, E + 1, -E}) {
        const dstd::Vector<std::int64_t> ik{big};
        const Series ki = Series::flat_i64(ik.data(), 1);
        for (const bool ints_first : {true, false}) {
            const dstd::Pair<const Series*, const Series*> i{&ki, &a1};
            const dstd::Pair<const Series*, const Series*> f{&kf, &a2};
            for (const DataFrame& r :
                 both_ways(specs, ints_first ? i : f, ints_first ? f : i)) {
                CAPTURE(big);
                CAPTURE(ints_first);
                REQUIRE(r.column("k").type() == TypeId::Float64);
                const std::int64_t half = row_of_f64(r, 2.5);
                const std::int64_t at = row_of_f64(r, static_cast<double>(E));
                REQUIRE(half >= 0);
                REQUIRE(at >= 0);
                CHECK(r.column("s").data<std::int64_t>()[half] == 1);
                if (big == -E) {
                    REQUIRE(r.num_rows() == 3);
                    CHECK(r.column("s").data<std::int64_t>()[at] == 2);
                    CHECK(r.column("s").data<std::int64_t>()[row_of_f64(
                              r, -static_cast<double>(E))] == 10);
                } else {
                    REQUIRE(r.num_rows() == 2);
                    CHECK(r.column("s").data<std::int64_t>()[at] == 12);
                }
            }
        }
    }
    // Two integer groups that round to one float are refused, not joined.
    const dstd::Vector<std::int64_t> two{E, E + 1};
    const Series k2 = Series::flat_i64(two.data(), 2);
    auto st = dataframe::agg_new(specs, {});
    dftu_utils_test::ok(
        dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&k2},
                                  dstd::Vector<const Series*>{&a2}));
    CHECK_FALSE(dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&kf},
                                          dstd::Vector<const Series*>{&a2}));
}

TEST_CASE("a text count meets numbers as JSON text through serialize") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<dstd::String> text{"a", "b"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::strings(text);
    const dstd::Vector<const Series*> keys{&k};
    const dstd::Vector<const Series*> iv{&i};
    const dstd::Vector<const Series*> sv{&s};
    for (const bool compact : {false, true}) {
        CAPTURE(compact);
        auto st = dataframe::agg_new({AggSpec{AggOp::CountValid, 0, "n"}}, {});
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, sv));
        auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*st, compact)),
            compact));
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, iv));
        dftu_utils_test::ok(dataframe::agg_accumulate(*back, keys, iv));
        dftu_utils_test::ok(dataframe::agg_accumulate(*back, keys, sv));
        CHECK(dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"))
                  .column("n")
                  .data<std::int64_t>()[0] == 4);
        CHECK(dftu_utils_test::ok(dataframe::agg_finalize(*back, "k"))
                  .column("n")
                  .data<std::int64_t>()[0] == 6);
    }
}

namespace {

// The items of the one list in `lists`, one a line; approx_top_k gives each
// value with its count.
dstd::String item_lines(const Series& lists) {
    const Series items = lists.child(0);
    const bool counted = items.type() == TypeId::Struct;
    const Series values = counted ? items.child(0) : lists.child(0);
    dstd::String out;
    for (std::int64_t i = 0; i < values.length(); ++i) {
        out += values.string_at(i);
        if (counted)
            dstd::fmt_append<" {}">(out,
                                    items.child(1).data<std::uint64_t>()[i]);
        out += '\n';
    }
    return out;
}

}  // namespace

TEST_CASE("floats that six decimals round to one stay apart") {
    const dstd::Vector<double> reals{1e-7,      2e-7,  1e-7, 0.1234567,
                                     0.1234568, 1e300, 0.5};
    const auto n = static_cast<std::int64_t>(reals.size());
    const dstd::Vector<std::int64_t> zero(reals.size(), 0);
    const Series k = Series::flat_i64(zero.data(), n);
    const Series x = Series::flat_f64(reals.data(), n);
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Distinct, 0, "n"},
        AggSpec{AggOp::ArgMin, 0, "low", 0.0, 0},
        AggSpec{AggOp::ListSorted, 0, "sorted", 0.0, 0},
        AggSpec{AggOp::Sample, 0, "sample", 100.0},
        AggSpec{AggOp::ApproxTopK, 0, "top", 10.0}};
    const dstd::Pair<const Series*, const Series*> part[] = {{&k, &x}};
    for (const auto& st : fold_ways(specs, part)) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
        REQUIRE(r.num_rows() == 1);
        CHECK(r.column("n").data<std::int64_t>()[0] == 6);
        CHECK(r.column("low").string_at(0) == dstd::double_text(1e-7));
        for (const dstd::StringView list : {"sorted", "sample", "top"}) {
            CAPTURE(list);
            const dstd::String text = item_lines(r.column(list));
            CAPTURE(text);
            for (const double v : reals)
                CHECK(text.find(dstd::exact_fixed_text(v)) !=
                      dstd::StringView::npos);
        }
    }
}

TEST_CASE("approx_top_k counts a float once in parts of every type") {
    const float narrow[] = {0.1f};
    const double wide[] = {static_cast<double>(0.1f), 1e-7};
    const dstd::Vector<dstd::String> text{dstd::double_text(2e-7), "[1]"};
    const std::int64_t ones[] = {1, 1};
    const Series one = Series::flat_i64(ones, 1);
    const Series two = Series::flat_i64(ones, 2);
    const Series f32 = Series::flat(TypeId::Float32, narrow, 1);
    const Series f64 = Series::flat_f64(wide, 2);
    const Series json = Series::strings(text).as_json();
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::ApproxTopK, 0, "top", 10}};
    const dstd::Pair<const Series*, const Series*> parts[] = {
        {&one, &f32}, {&one, &f32}, {&two, &f64}, {&two, &json}};
    in_every_order(specs, parts, [&](auto, dataframe::AggState& st) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        REQUIRE(r.num_rows() == 1);
        CHECK(item_lines(r.column("top")) ==
              "0.10000000149011612 3\n1e-07 1\n2e-07 1\n[1] 1\n");
    });
}

TEST_CASE("arg_max and arg_min compare integers and floats by value") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 3.5};
    const dstd::Vector<std::int64_t> signs{-1, 5};
    const dstd::Vector<std::uint64_t> bigs{(std::uint64_t{1} << 63) + 1, 3};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series s = Series::flat_i64(signs.data(), 2);
    const Series u = Series::flat(TypeId::Uint64, bigs.data(), 2);
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::ArgMaxPos, 0, "hi"}, AggSpec{AggOp::ArgMinPos, 0, "lo"},
        AggSpec{AggOp::ArgMax, 0, "top", 0.0, 0},
        AggSpec{AggOp::ArgMin, 0, "bottom", 0.0, 0}};
    struct Case {
        const Series* a;
        const Series* b;
        std::int64_t hi;
        std::int64_t lo;
    };
    for (const Case& c : {Case{&i, &f, 3, 2}, Case{&f, &i, 1, 0},
                          Case{&s, &u, 2, 0}, Case{&u, &s, 0, 2}}) {
        for (const DataFrame& r : both_ways(specs, {&k, c.a}, {&k, c.b})) {
            CAPTURE(c.hi);
            CAPTURE(c.lo);
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("hi").data<std::int64_t>()[0] == c.hi);
            CHECK(r.column("lo").data<std::int64_t>()[0] == c.lo);
            if (c.a == &i || c.a == &f) {
                CHECK(r.column("top").string_at(0) == "3.500000");
                CHECK(r.column("bottom").string_at(0) == "0.500000");
            }
        }
    }
}

TEST_CASE("a merge refuses a text field from either side") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 1.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // A first or a last keeps the text flag on the wire.
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::First, 0, "f"}};
    const dstd::Pair<const Series*, const Series*> numbers[] = {{&k, &i}};
    const dstd::Pair<const Series*, const Series*> texts[] = {{&k, &f}};
    for (const bool many : {false, true}) {
        CAPTURE(many);
        auto a = fed(specs, numbers);
        auto b = fed(specs, texts);
        // A blob from outside can say text for a field of any type.
        b->field_is_str[0] = 1;
        if (!many) {
            CHECK_FALSE(dataframe::agg_merge(*a, *b).has_value());
            continue;
        }
        dstd::Vector<dataframe::AggStatePtr> parts;
        parts.push_back(std::move(a));
        parts.push_back(std::move(b));
        CHECK_FALSE(dataframe::agg_merge_many(std::move(parts)).has_value());
    }
}

TEST_CASE("a widened state merges the same after serialize") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> one{1, 1};
    const dstd::Vector<double> halves{0.5, 2.5};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<std::int64_t> signs{-1, 5};
    const dstd::Vector<double> reals{0.5, 1.5};
    const dstd::Vector<std::uint64_t> smalls{3, 4};
    const dstd::Vector<std::uint64_t> bigs{(std::uint64_t{1} << 63) + 1, 3};
    const dstd::Vector<std::int64_t> more{7, 8};
    const Series k0 = Series::flat_i64(zero.data(), 2);
    const Series k1 = Series::flat_i64(one.data(), 2);
    const Series kf = Series::flat_f64(halves.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series s = Series::flat_i64(signs.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series us = Series::flat(TypeId::Uint64, smalls.data(), 2);
    const Series ub = Series::flat(TypeId::Uint64, bigs.data(), 2);
    const Series m = Series::flat_i64(more.data(), 2);
    using Part = dstd::Pair<const Series*, const Series*>;
    // Values int then float, signed then unsigned and back, keys int then
    // float.
    const Part cases[][2] = {{{&k0, &i}, {&k0, &f}},
                             {{&k0, &s}, {&k0, &us}},
                             {{&k0, &ub}, {&k0, &i}},
                             {{&k0, &i}, {&kf, &i}}};
    const Part tail[] = {{&k1, &m}, {&k0, &f}};
    const dstd::Vector<AggSpec> light{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const dstd::Vector<AggSpec> full{
        AggSpec{AggOp::Sum, 0, "s"},       AggSpec{AggOp::Max, 0, "hi"},
        AggSpec{AggOp::Min, 0, "lo"},      AggSpec{AggOp::Mean, 0, "avg"},
        AggSpec{AggOp::First, 0, "f"},     AggSpec{AggOp::Last, 0, "l"},
        AggSpec{AggOp::ArgMaxPos, 0, "ap"}};
    const auto same = [](const DataFrame& got, const DataFrame& want) {
        for_each_column_pair(got, want,
                             [](std::size_t c, dstd::Span<const Series> x,
                                dstd::Span<const Series> y) {
                                 CAPTURE(c);
                                 REQUIRE(x[0].type() == y[0].type());
                                 check_same_cells(x[0], y[0]);
                             });
    };
    for (const auto* specs : {&light, &full})
        for (std::size_t n = 0; n < std::size(cases); ++n)
            for (const bool by_merge : {false, true})
                for (const bool compact : {false, true}) {
                    CAPTURE(specs == &full);
                    CAPTURE(n);
                    CAPTURE(by_merge);
                    CAPTURE(compact);
                    // Two partials of rows [base, base + 4) and the copy of
                    // the widened one the wire gives.
                    const auto widened = [&](std::int64_t base) {
                        if (!by_merge) return fed(*specs, cases[n], base);
                        auto w = fed(*specs,
                                     dstd::Span<const Part>(cases[n], 1), base);
                        auto b =
                            fed(*specs, dstd::Span<const Part>(cases[n] + 1, 1),
                                base + 2);
                        dftu_utils_test::ok(dataframe::agg_merge(*w, *b));
                        return w;
                    };
                    const auto wired = [&](std::int64_t base) {
                        return dftu_utils_test::ok(dataframe::agg_deserialize(
                            dftu_utils_test::ok(dataframe::agg_serialize(
                                *widened(base), compact)),
                            compact));
                    };
                    const auto merged = [](dataframe::AggStatePtr into,
                                           dataframe::AggStatePtr other) {
                        dftu_utils_test::ok(
                            dataframe::agg_merge(*into, *other));
                        return dftu_utils_test::ok(
                            dataframe::agg_finalize(*into, "k"));
                    };
                    same(merged(wired(0), fed(*specs, tail, 4)),
                         merged(widened(0), fed(*specs, tail, 4)));
                    same(merged(fed(*specs, tail), wired(4)),
                         merged(fed(*specs, tail), widened(4)));
                }
}

TEST_CASE("a value set counts values equal after widening once") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{1.0, 2.0};
    const dstd::Vector<dstd::StringView> words{"1", "2"};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const Series s = Series::strings(dstd::Span<const dstd::StringView>(words));
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Distinct, 0, "n"},
                                      AggSpec{AggOp::SetUnion, 0, "u"},
                                      AggSpec{AggOp::Sample, 0, "s"}};
    struct Case {
        const Series* a;
        const Series* b;
        std::int64_t n;
        const char* u;
    };
    // An integer meets a float as a float; text meets a number as JSON text.
    for (const Case& c : {Case{&i, &f, 2,
                               "1\x1e"
                               "2"},
                          Case{&f, &i, 2,
                               "1\x1e"
                               "2"},
                          Case{&i, &s, 4,
                               "\"1\"\x1e\"2\"\x1e"
                               "1\x1e"
                               "2"},
                          Case{&s, &i, 4,
                               "\"1\"\x1e\"2\"\x1e"
                               "1\x1e"
                               "2"}}) {
        for (const DataFrame& r : both_ways(specs, {&k, c.a}, {&k, c.b})) {
            CAPTURE(c.n);
            REQUIRE(r.num_rows() == 1);
            CHECK(r.column("n").data<std::int64_t>()[0] == c.n);
            CHECK(r.column("u").string_at(0) == c.u);
        }
    }
}

TEST_CASE("a part of a type a bitwise op refuses fails every merge") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{1.5, 2.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    // A part of nulls only, as a JSON read types it.
    const Series none = Series::nulls(TypeId::Int64, 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::BitwiseOr, 0, "o"}};
    for (const bool bad : {true, false}) {
        CAPTURE(bad);
        const Series* other = bad ? &f : &none;
        for (const bool other_first : {false, true}) {
            CAPTURE(other_first);
            const Series* const keys[] = {&k};
            // Folds `c`; the real column is refused.
            const auto add = [&](dataframe::AggState& st, const Series* c) {
                const Series* const values[] = {c};
                CHECK(dataframe::agg_accumulate(st, keys, values).has_value() ==
                      (c != &f));
            };
            const auto part = [&](bool is_other) {
                auto st = dataframe::agg_new(specs);
                add(*st, is_other ? other : &i);
                return st;
            };
            auto serial = part(other_first);
            if (!bad || !other_first) add(*serial, other_first ? &i : other);
            auto merged = part(other_first);
            CHECK(dataframe::agg_merge(*merged, *part(!other_first))
                      .has_value() == !bad);
            dstd::Vector<dataframe::AggStatePtr> parts;
            parts.push_back(part(other_first));
            parts.push_back(part(!other_first));
            auto many = dataframe::agg_merge_many(std::move(parts));
            CHECK(many.has_value() == !bad);
            CHECK(dataframe::agg_finalize(*serial, "k").has_value() == !bad);
            // A failed partial leaves the one it would join as it was.
            CHECK(dataframe::agg_finalize(*merged, "k").has_value() ==
                  (!bad || !other_first));
            if (bad) continue;
            for (const dataframe::AggState* st :
                 {serial.get(), merged.get(), many->get()}) {
                const DataFrame r =
                    dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
                CHECK(r.column("o").data<std::int64_t>()[0] == 3);
            }
        }
    }
}

TEST_CASE("partials of Int64 and UInt64 keys meet in one domain in any order") {
    const std::uint64_t past = (std::uint64_t{1} << 63) + 5;
    const dstd::Vector<std::int64_t> seven{7};
    const dstd::Vector<std::int64_t> minus{-1};
    const dstd::Vector<std::uint64_t> large{past};
    const Series i7 = Series::flat_i64(seven.data(), 1);
    const Series im = Series::flat_i64(minus.data(), 1);
    const Series ul = Series::flat(TypeId::Uint64, large.data(), 1);
    const dstd::Vector<std::int64_t> zero{0};
    const Series kz = Series::flat_i64(zero.data(), 1);
    dstd::Vector<int> order{0, 1, 2};
    do {
        CAPTURE(order[0]);
        CAPTURE(order[1]);
        const Series* col[3] = {&i7, &ul, &im};
        // Keyed by the values, and one group over them as a field.
        dstd::Vector<dataframe::AggStatePtr> keyed, field;
        for (const int o : order) {
            const dstd::Pair<const Series*, const Series*> kp[] = {
                {col[o], col[o]}};
            keyed.push_back(fed({AggSpec{AggOp::Count, 0, "n"}}, kp));
            const dstd::Pair<const Series*, const Series*> fp[] = {
                {&kz, col[o]}};
            field.push_back(fed(
                {AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Min, 0, "lo"}},
                fp));
        }
        auto keys =
            dftu_utils_test::ok(dataframe::agg_merge_many(std::move(keyed)));
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(*keys, "k"));
        REQUIRE(r.num_rows() == 3);
        REQUIRE(r.column("k").type() == TypeId::Float64);
        dstd::Vector<double> got(r.column("k").data<double>(),
                                 r.column("k").data<double>() + 3);
        std::sort(got.begin(), got.end());
        CHECK(got[0] == -1.0);
        CHECK(got[1] == 7.0);
        CHECK(got[2] == static_cast<double>(past));
        auto one =
            dftu_utils_test::ok(dataframe::agg_merge_many(std::move(field)));
        const DataFrame f =
            dftu_utils_test::ok(dataframe::agg_finalize(*one, "k"));
        REQUIRE(f.column("hi").type() == TypeId::Float64);
        CHECK(f.column("hi").data<double>()[0] == static_cast<double>(past));
        CHECK(f.column("lo").data<double>()[0] == -1.0);
    } while (std::next_permutation(order.begin(), order.end()));
}

TEST_CASE("a merge that widens leaves its source as it was") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{1, 2};
    const dstd::Vector<double> reals{0.5, 3.5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series f = Series::flat_f64(reals.data(), 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Max, 0, "hi"},
                                      AggSpec{AggOp::Min, 0, "lo"}};
    const dstd::Pair<const Series*, const Series*> ip[] = {{&k, &i}};
    const dstd::Pair<const Series*, const Series*> fp[] = {{&k, &f}};
    auto source = fed(specs, ip);
    REQUIRE(source->light_on);
    const dstd::String before =
        dftu_utils_test::ok(dataframe::agg_serialize(*source));
    REQUIRE(source->light_on);
    auto into = fed(specs, fp);
    dftu_utils_test::ok(dataframe::agg_merge(*into, *source));
    CHECK(source->light_on);
    CHECK(dftu_utils_test::ok(dataframe::agg_serialize(*source)) == before);
    const DataFrame r =
        dftu_utils_test::ok(dataframe::agg_finalize(*into, "k"));
    CHECK(r.column("hi").data<double>()[0] == 3.5);
    CHECK(r.column("lo").data<double>()[0] == 0.5);
}

TEST_CASE("arg_max reads exact values when a sibling widens its column") {
    const std::int64_t two53 = std::int64_t{1} << 53;
    const dstd::Vector<std::int64_t> zero{0};
    const dstd::Vector<double> low{static_cast<double>(two53)};
    const dstd::Vector<std::int64_t> high{two53 + 1};
    const Series k = Series::flat_i64(zero.data(), 1);
    const Series f = Series::flat_f64(low.data(), 1);
    const Series i = Series::flat_i64(high.data(), 1);
    for (const bool with_sum : {false, true}) {
        CAPTURE(with_sum);
        dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMaxPos, 0, "am"}};
        if (with_sum) specs.push_back(AggSpec{AggOp::Sum, 0, "s"});
        for (const DataFrame& r : both_ways(specs, {&k, &f}, {&k, &i}))
            CHECK(r.column("am").data<std::int64_t>()[0] == 1);
    }
}

TEST_CASE("a part of nulls only takes the type of a temporal partner") {
    const dstd::Vector<std::int64_t> zero{0, 0};
    const dstd::Vector<std::int64_t> ints{4, 5};
    const Series k = Series::flat_i64(zero.data(), 2);
    const Series i = Series::flat_i64(ints.data(), 2);
    const Series none = Series::nulls(TypeId::Timestamp, 2);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::First, 0, "f"}};
    for (const bool null_first : {true, false}) {
        CAPTURE(null_first);
        const dstd::Pair<const Series*, const Series*> a{&k, &none};
        const dstd::Pair<const Series*, const Series*> b{&k, &i};
        for (const DataFrame& r :
             both_ways(specs, null_first ? a : b, null_first ? b : a)) {
            REQUIRE(r.num_rows() == 1);
            REQUIRE(r.column("f").type() == TypeId::Int64);
            CHECK(r.column("f").data<std::int64_t>()[0] == 4);
        }
    }
}

TEST_CASE("arg_max, first and last pick by row id in any merge order") {
    const dstd::Vector<std::int64_t> zero{0};
    const dstd::Vector<std::int64_t> tie{5};
    const dstd::Vector<std::int64_t> early{10};
    const dstd::Vector<std::int64_t> late{20};
    const Series k = Series::flat_i64(zero.data(), 1);
    const Series by = Series::flat_i64(tie.data(), 1);
    const Series a = Series::flat_i64(early.data(), 1);
    const Series b = Series::flat_i64(late.data(), 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMax, 1, "hi", 0.0, 0},
                                      AggSpec{AggOp::ArgMin, 1, "lo", 0.0, 0},
                                      AggSpec{AggOp::First, 1, "f"},
                                      AggSpec{AggOp::Last, 1, "l"}};
    const std::int64_t later = std::int64_t{1} << 40;
    // A state fed `value` as row `row`.
    auto part = [&](const Series& value, std::int64_t row,
                    dataframe::AggState* into = nullptr) {
        auto st = into ? nullptr : dataframe::agg_new(specs, {});
        dataframe::AggState& s = into ? *into : *st;
        dataframe::agg_set_row_base(s, row);
        const dstd::Vector<const Series*> keys{&k};
        const dstd::Vector<const Series*> values{&by, &value};
        dftu_utils_test::ok(dataframe::agg_accumulate(s, keys, values));
        return st;
    };
    auto expect = [](const dataframe::AggState& st) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        REQUIRE(r.num_rows() == 1);
        CHECK(r.column("hi").string_at(0) == "10");
        CHECK(r.column("lo").string_at(0) == "10");
        CHECK(r.column("f").data<std::int64_t>()[0] == 10);
        CHECK(r.column("l").data<std::int64_t>()[0] == 20);
    };
    SUBCASE("one state sees the later row first") {
        auto st = part(b, later);
        part(a, 0, st.get());
        expect(*st);
    }
    SUBCASE("a merge in either order") {
        for (const bool late_first : {true, false}) {
            CAPTURE(late_first);
            auto x = part(late_first ? b : a, late_first ? later : 0);
            auto y = part(late_first ? a : b, late_first ? 0 : later);
            auto copy = dataframe::agg_deserialize(
                dftu_utils_test::ok(dataframe::agg_serialize(*y)));
            REQUIRE(copy.has_value());
            dftu_utils_test::ok(dataframe::agg_merge(*x, **copy));
            expect(*x);
        }
    }
    SUBCASE("merge_many with the later part first") {
        dstd::Vector<dataframe::AggStatePtr> parts;
        parts.push_back(part(b, later));
        parts.push_back(part(a, 0));
        auto many =
            dftu_utils_test::ok(dataframe::agg_merge_many(std::move(parts)));
        expect(*many);
    }
    SUBCASE("NaN keys tie on the row, not on the merge order") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const Series none = Series::flat_f64(&nan, 1);
        for (const bool late_first : {true, false}) {
            CAPTURE(late_first);
            auto x = dataframe::agg_new(specs, {});
            auto y = dataframe::agg_new(specs, {});
            const auto feed = [&](dataframe::AggState& s, bool is_late) {
                dataframe::agg_set_row_base(s, is_late ? later : 0);
                const dstd::Vector<const Series*> keys{&k};
                const dstd::Vector<const Series*> values{&none,
                                                         is_late ? &b : &a};
                dftu_utils_test::ok(dataframe::agg_accumulate(s, keys, values));
            };
            feed(*x, late_first);
            feed(*y, !late_first);
            dftu_utils_test::ok(dataframe::agg_merge(*x, *y));
            expect(*x);
            auto one = dataframe::agg_new(specs, {});
            feed(*one, late_first);
            feed(*one, !late_first);
            expect(*one);
        }
    }
}

TEST_CASE("arg_max and arg_min order integers that no double equals") {
    const std::int64_t zero = 0;
    const Series k = Series::flat_i64(&zero, 1);
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::ArgMax, 1, "hi", 0.0, 0},
                                      AggSpec{AggOp::ArgMin, 1, "lo", 0.0, 0}};
    constexpr std::int64_t I = std::int64_t{1} << 53;
    constexpr std::uint64_t U = std::uint64_t{1} << 63;
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double real = 9007199254740994.0;
    const std::int64_t up[]{I, I + 1, -I - 1, -I};
    const std::uint64_t past[]{U, U + 1, ~std::uint64_t{0}};
    // Each value is above the one before it; the NaN loses to all of them.
    dstd::Vector<Series> by;
    by.push_back(Series::flat_f64(&nan, 1));
    for (const std::size_t at : {2, 3, 0, 1})
        by.push_back(Series::flat_i64(&up[at], 1));
    by.push_back(Series::flat_f64(&real, 1));
    for (const std::uint64_t& v : past)
        by.push_back(Series::flat(TypeId::Uint64, &v, 1));

    auto part = [&](std::size_t rank, std::int64_t row,
                    dataframe::AggState* into = nullptr) {
        auto st = into ? nullptr : dataframe::agg_new(specs, {});
        dataframe::AggState& s = into ? *into : *st;
        dataframe::agg_set_row_base(s, row);
        const auto id = static_cast<std::int64_t>(rank);
        const Series value = Series::flat_i64(&id, 1);
        const dstd::Vector<const Series*> keys{&k};
        const dstd::Vector<const Series*> values{&by[rank], &value};
        dftu_utils_test::ok(dataframe::agg_accumulate(s, keys, values));
        return st;
    };
    auto expect = [](const dataframe::AggState& st, std::size_t hi,
                     std::size_t lo) {
        const DataFrame r =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        CHECK(r.column("hi").string_at(0) == dstd::fmt<"{}">(hi));
        CHECK(r.column("lo").string_at(0) == dstd::fmt<"{}">(lo));
    };
    for (std::size_t x = 0; x < by.size(); ++x)
        for (std::size_t y = 0; y < by.size(); ++y) {
            if (x == y) continue;
            CAPTURE(x);
            CAPTURE(y);
            const std::size_t hi = std::max(x, y);
            const std::size_t lo = std::min(x, y) == 0 ? hi : std::min(x, y);
            auto rows = part(x, 0);
            part(y, 1, rows.get());
            expect(*rows, hi, lo);
            auto merged = part(x, 0);
            const auto wire = dftu_utils_test::ok(dataframe::agg_deserialize(
                dftu_utils_test::ok(dataframe::agg_serialize(*part(y, 1)))));
            dftu_utils_test::ok(dataframe::agg_merge(*merged, *wire));
            expect(*merged, hi, lo);
        }
}

TEST_CASE("ordered lists keep large integers through a blob and a merge") {
    constexpr std::int64_t I = std::int64_t{1} << 53;
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::ListSorted, 1, "all", 0.0, 0},
        AggSpec{AggOp::TopK, 1, "top", 2.0, 0},
        AggSpec{AggOp::BottomK, 1, "low", 2.0, 0}};
    const std::int64_t keys_of[]{0, 0};
    const Series k = Series::flat_i64(keys_of, 2);
    auto part = [&](std::array<std::int64_t, 2> by) {
        auto st = dataframe::agg_new(specs, {});
        const Series b = Series::flat_i64(by.data(), 2);
        // The text of a value falls as its key grows.
        const std::int64_t names[]{I + 9 - by[0], I + 9 - by[1]};
        const Series v = Series::flat_i64(names, 2);
        const dstd::Vector<const Series*> keys{&k};
        const dstd::Vector<const Series*> values{&b, &v};
        dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, values));
        return st;
    };
    const auto plain =
        dftu_utils_test::ok(dataframe::agg_serialize(*part({I, I + 2})));
    const auto wide =
        dftu_utils_test::ok(dataframe::agg_serialize(*part({I + 1, I + 3})));
    // Only a list with a key that no double holds stores the kinds.
    CHECK(wide.size() == plain.size() + 6);
    auto st = dftu_utils_test::ok(dataframe::agg_deserialize(wide));
    const auto other = dftu_utils_test::ok(dataframe::agg_deserialize(plain));
    dftu_utils_test::ok(dataframe::agg_merge(*st, *other));
    const DataFrame r = dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
    const auto texts = [&](dstd::StringView name) {
        const Series items = r.column(name).child(0);
        dstd::String out;
        for (std::int64_t i = 0; i < items.length(); ++i)
            out += items.string_at(i);
        return out;
    };
    CHECK(texts("all") == "9876");
    CHECK(texts("top") == "67");
    CHECK(texts("low") == "98");
}

TEST_CASE("an order key that a double holds is stored as that double") {
    using dataframe::FieldStatDomain;
    const auto same = [](dataframe::OrderKey key, double v) {
        return key.kind == 1 && key.bits == std::bit_cast<std::uint64_t>(v);
    };
    CHECK(same(dataframe::order_key(FieldStatDomain::F64,
                                    std::bit_cast<std::uint64_t>(2.5)),
               2.5));
    CHECK(same(dataframe::order_key(FieldStatDomain::I64,
                                    std::bit_cast<std::uint64_t>(
                                        std::int64_t{-1766930000000000000})),
               -1766930000000000000.0));
    CHECK(
        same(dataframe::order_key(FieldStatDomain::U64, std::uint64_t{1} << 63),
             9223372036854775808.0));
    CHECK(
        dataframe::order_key(FieldStatDomain::I64, (std::uint64_t{1} << 53) + 1)
            .kind == 2);
    CHECK(dataframe::order_key(FieldStatDomain::U64, ~std::uint64_t{0}).kind ==
          3);
}

namespace {

// A state of one group holding one Float64 cell, as the partial of a morsel
// of one row.
dataframe::AggStatePtr one_float_state(double x) {
    const std::int64_t k = 0;
    const Series key = Series::flat_i64(&k, 1);
    const Series v = Series::flat_f64(&x, 1);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&v};
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    return dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
}

double sum_of(const dataframe::AggState& st) {
    return dftu_utils_test::ok(dataframe::agg_finalize(st, "k"))
        .column("s")
        .data<double>()[0];
}

double mean_of(const dataframe::AggState& st) {
    return dftu_utils_test::ok(dataframe::agg_finalize(st, "k"))
        .column("m")
        .data<double>()[0];
}

}  // namespace

TEST_CASE("merged float partials that pass the largest double keep the sum") {
    constexpr double M = 1e308;
    auto st = one_float_state(M);
    dftu_utils_test::ok(dataframe::agg_merge(*st, *one_float_state(M)));
    CHECK(std::isinf(sum_of(*st)));
    CHECK(mean_of(*st) == M);

    // The wide sum survives the wire, in both formats.
    for (const bool compact : {false, true}) {
        auto back = dftu_utils_test::ok(dataframe::agg_deserialize(
            dftu_utils_test::ok(dataframe::agg_serialize(*st, compact)),
            compact));
        CHECK(std::isinf(sum_of(*back)));
        CHECK(mean_of(*back) == M);
        dftu_utils_test::ok(dataframe::agg_merge(*back, *one_float_state(-M)));
        CHECK(sum_of(*back) == M);
        dftu_utils_test::ok(dataframe::agg_merge(*back, *one_float_state(-M)));
        CHECK(sum_of(*back) == 0.0);
        dftu_utils_test::ok(
            dataframe::agg_merge(*back, *one_float_state(5e-324)));
        CHECK(sum_of(*back) == 5e-324);
    }

    dftu_utils_test::ok(dataframe::agg_merge(*st, *one_float_state(-M)));
    CHECK(sum_of(*st) == M);
    dftu_utils_test::ok(dataframe::agg_merge(*st, *one_float_state(-M)));
    CHECK(sum_of(*st) == 0.0);
    CHECK(mean_of(*st) == 0.0);
}

TEST_CASE(
    "a light state finalizes sum, min, max and mean as its settled form") {
    // Groups 0 to 3 over rows with negatives, a value past 2^63, a NaN, a -0.0
    // and nulls; group 3 holds no value of any column. With `wrap`, group 4
    // wraps an Int64 sum, which the light state keeps in a side table.
    constexpr std::int64_t BIG = std::numeric_limits<std::int64_t>::max();
    for (const bool wrap : {false, true}) {
        CAPTURE(wrap);
        dstd::Vector<std::int64_t> k{0, 0, 0, 1, 1, 2, 2, 2, 3};
        dstd::Vector<std::int64_t> a{-5, 7, 3, 9, -2, 0, 4, -8, 0};
        dstd::Vector<std::uint64_t> u{1, std::uint64_t{1} << 63,       7, 0, 5,
                                      6, (std::uint64_t{1} << 63) + 5, 2, 0};
        dstd::Vector<double> b{1.5,  std::nan(""), -0.0, 2.5, 0.25,
                               -4.0, 8.0,          0.5,  0.0};
        if (wrap) {
            for (const std::int64_t i : {0, 1}) {
                k.push_back(4);
                a.push_back(i == 0 ? BIG : 5);
                u.push_back(static_cast<std::uint64_t>(i + 1));
                b.push_back(1.0 + static_cast<double>(i));
            }
        }
        // Row 3 (group 1) and row 8 (group 3) are null in every value column.
        const std::uint8_t valid[2] = {0xF7, 0x06};
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series va = Series::flat_i64(a.data(), n, valid);
        const Series vu = Series::flat(TypeId::Uint64, u.data(), n, valid);
        const Series vb = Series::flat_f64(b.data(), n, valid);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&va, &vu, &vb};
        dstd::Vector<AggSpec> specs;
        for (std::int32_t c = 0; c < 3; ++c)
            for (const AggOp op : {AggOp::Sum, AggOp::Min, AggOp::Max,
                                   AggOp::Mean, AggOp::CountValid})
                specs.push_back(
                    AggSpec{op, c, dstd::fmt<"c{}_{}">(c, specs.size())});
        auto st = dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
        REQUIRE(st->light_on);
        CHECK(st->light_carry.empty() == !wrap);
        dftu_utils_test::ok(dataframe::agg_sort_groups(*st));
        const DataFrame light =
            dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
        dftu_utils_test::ok(st->settle_light());
        REQUIRE_FALSE(st->light_on);
        const DataFrame settled =
            dftu_utils_test::ok(dataframe::agg_finalize(*st, "k"));
        REQUIRE(light.names == settled.names);
        REQUIRE(light.num_rows() == (wrap ? 5 : 4));
        const auto bits_at = [](const Series& c, std::int64_t r) {
            if (c.type() == TypeId::Float64)
                return std::bit_cast<std::uint64_t>(c.data<double>()[r]);
            if (c.type() == TypeId::Uint64) return c.data<std::uint64_t>()[r];
            return std::bit_cast<std::uint64_t>(c.data<std::int64_t>()[r]);
        };
        for (const dstd::SharedString& name : light.names) {
            const Series x = light.column(name);
            const Series y = settled.column(name);
            CAPTURE(name.view());
            REQUIRE(x.type() == y.type());
            for (std::int64_t r = 0; r < light.num_rows(); ++r) {
                CAPTURE(r);
                REQUIRE(x.is_null(r) == y.is_null(r));
                if (!x.is_null(r)) CHECK(bits_at(x, r) == bits_at(y, r));
            }
        }
        // The values group 0 and the empty group 3 hold.
        CHECK(light.column("c0_0").data<std::int64_t>()[0] == 5);
        CHECK(light.column("c0_1").data<std::int64_t>()[0] == -5);
        CHECK(light.column("c0_2").data<std::int64_t>()[0] == 7);
        CHECK(light.column("c1_7").data<std::uint64_t>()[0] ==
              (std::uint64_t{1} << 63));
        CHECK(light.column("c0_0").data<std::int64_t>()[3] == 0);
        CHECK(light.column("c0_1").is_null(3));
        CHECK(light.column("c2_13").is_null(3));
    }
}

TEST_CASE("agg_overlap is the share of a partial's groups that another holds") {
    const auto state = [](std::int64_t from, std::int64_t to) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> x;
        for (std::int64_t i = from; i < to; ++i) {
            k.push_back(i);
            x.push_back(1.0);
        }
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series v = Series::flat_f64(x.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&v};
        const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"}};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    const auto a = state(0, 100);
    CHECK(dataframe::agg_overlap(*a, *state(0, 100)) == 1.0);
    CHECK(dataframe::agg_overlap(*a, *state(50, 150)) == 0.5);
    CHECK(dataframe::agg_overlap(*a, *state(100, 200)) == 0.0);
    CHECK(dataframe::agg_overlap(*a, *state(0, 10)) == 1.0);
    CHECK(dataframe::agg_overlap(*state(0, 100), *a) == 1.0);
    // A later part of the column can hold text.
    const dstd::Vector<dstd::String> texts(100, dstd::String("a"));
    const Series text = Series::strings(dstd::Span<const dstd::String>(texts));
    const dstd::Vector<const Series*> keys{&text};
    const auto named = dftu_utils_test::ok(dataframe::group_agg_state(
        keys, {}, dstd::Vector<AggSpec>{AggSpec{AggOp::Count, 0, "n"}}));
    CHECK(dataframe::agg_overlap(*a, *named) == 0.0);
    CHECK(dataframe::agg_overlap(*named, *a) == 0.0);
}

TEST_CASE("chunks folded into one state keep a float sum that passes the max") {
    constexpr double M = 1e308;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    // Each chunk is one fold into the shared state, as the chunk drivers of a
    // lazy plan and a trace view make them.
    const auto fold = [&](dstd::Vector<dstd::Vector<double>> chunks) {
        auto st = dataframe::agg_new(specs);
        for (const dstd::Vector<double>& chunk : chunks) {
            const auto n = static_cast<std::int64_t>(chunk.size());
            const dstd::Vector<std::int64_t> k(chunk.size(), 0);
            const Series key = Series::flat_i64(k.data(), n);
            const Series v = Series::flat_f64(chunk.data(), n);
            const dstd::Vector<const Series*> keys{&key};
            const dstd::Vector<const Series*> values{&v};
            auto folded = dataframe::agg_accumulate_exact(
                *st, keys, values, dstd::Span<const dataframe::AggDynInput>{},
                n);
            REQUIRE(folded.has_value());
        }
        return st;
    };
    SUBCASE("one row a chunk") {
        auto st = fold({{M}, {M}});
        CHECK(std::isinf(sum_of(*st)));
        CHECK(mean_of(*st) == M);
        st = fold({{M}, {M}, {-M}});
        CHECK(sum_of(*st) == M);
        st = fold({{M}, {M}, {-M}, {-M}});
        CHECK(sum_of(*st) == 0.0);
        CHECK(mean_of(*st) == 0.0);
        st = fold({{M}, {M}, {-M}, {-M}, {5e-324}});
        CHECK(sum_of(*st) == 5e-324);
    }
    SUBCASE("chunks that pass the max alone") {
        auto st = fold({{M, M}, {-M, -M}});
        CHECK(sum_of(*st) == 0.0);
        CHECK(mean_of(*st) == 0.0);
        st = fold({{M, M, -M}, {-M}});
        CHECK(sum_of(*st) == 0.0);
        st = fold({{M, M}, {-M}});
        CHECK(sum_of(*st) == M);
        CHECK(mean_of(*st) == doctest::Approx(M / 3.0).epsilon(1e-12));
    }
    SUBCASE("sums that stay far from the max fold as they did") {
        auto st = fold({{1.0, 2.0}, {3.0}, {4.0, 5.0, 6.0}});
        CHECK(sum_of(*st) == 21.0);
        CHECK(mean_of(*st) == 3.5);
    }
}

namespace {

// Each chunk is one fold into a shared state of a sum and a mean, as the chunk
// drivers make them.
dataframe::AggStatePtr fold_chunks(
    dstd::Span<const dstd::Vector<double>> chunks) {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"}};
    auto st = dataframe::agg_new(specs);
    for (const dstd::Vector<double>& chunk : chunks) {
        const auto n = static_cast<std::int64_t>(chunk.size());
        const dstd::Vector<std::int64_t> k(chunk.size(), 0);
        const Series key = Series::flat_i64(k.data(), n);
        const Series v = Series::flat_f64(chunk.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&v};
        auto folded = dataframe::agg_accumulate_exact(
            *st, keys, values, dstd::Span<const dataframe::AggDynInput>{}, n);
        REQUIRE(folded.has_value());
    }
    return st;
}

}  // namespace

TEST_CASE(
    "cells that add up to the largest double give it or inf, in any order") {
    const double max = std::numeric_limits<double>::max();
    const double half = std::ldexp(1.0, 1023);
    std::array<double, 4> cells{max, half, -half / 2, -half / 2};
    std::sort(cells.begin(), cells.end());
    std::int64_t orders = 0;
    do {
        ++orders;
        for (std::size_t per_chunk = 1; per_chunk <= 2; ++per_chunk) {
            dstd::Vector<dstd::Vector<double>> chunks;
            for (std::size_t i = 0; i < cells.size(); i += per_chunk)
                chunks.push_back(dstd::Vector<double>(
                    cells.begin() + static_cast<std::ptrdiff_t>(i),
                    cells.begin() +
                        static_cast<std::ptrdiff_t>(i + per_chunk)));
            const auto st = fold_chunks(chunks);
            const double sum = sum_of(*st);
            CAPTURE(per_chunk);
            CHECK((sum == max || std::isinf(sum)));
            const double mean = mean_of(*st);
            CHECK(std::isfinite(mean));
            CHECK(mean == doctest::Approx(max / 4.0).epsilon(1e-12));
        }
    } while (std::next_permutation(cells.begin(), cells.end()));
    CHECK(orders == 12);
}

TEST_CASE(
    "light partials that overflow merge to inf or the sum, never to another "
    "number") {
    // agg_merge_many keeps a light cell as its one total, so a partial that
    // overflowed holds inf and the exact sum of the rows is gone. The merge
    // may give inf, as a plain add does, and a driver then redoes the cells
    // that are not finite (repair_float_sums); it never gives a finite number
    // that is not the sum.
    constexpr double M = 1e308;
    dstd::Vector<dataframe::AggStatePtr> partials;
    for (const double x : {M, M, -M, -M}) {
        partials.push_back(one_float_state(x));
        CHECK(partials.back()->light_on);
    }
    const auto merged =
        dftu_utils_test::ok(dataframe::agg_merge_many(std::move(partials)));
    REQUIRE(merged);
    const double sum = sum_of(*merged);
    CHECK((sum == 0.0 || !std::isfinite(sum)));
}

namespace {

// A state of a sum, minimum, maximum, mean and valid count of one Float64
// column over the groups 0 to 2 (cell i is in group i % 3), `settled` or in the
// light form. Cell i is null where bit i of `valid` is 0.
dataframe::AggStatePtr cells_state(dstd::Span<const double> cells,
                                   std::uint8_t valid, bool settled) {
    const auto n = static_cast<std::int64_t>(cells.size());
    dstd::Vector<std::int64_t> k(cells.size());
    for (std::size_t i = 0; i < k.size(); ++i)
        k[i] = static_cast<std::int64_t>(i % 3);
    const Series key = Series::flat_i64(k.data(), n);
    const Series v = Series::flat_f64(cells.data(), n, &valid);
    const dstd::Vector<const Series*> keys{&key};
    const dstd::Vector<const Series*> values{&v};
    const dstd::Vector<AggSpec> specs{
        AggSpec{AggOp::Sum, 0, "s"}, AggSpec{AggOp::Min, 0, "lo"},
        AggSpec{AggOp::Max, 0, "hi"}, AggSpec{AggOp::Mean, 0, "m"},
        AggSpec{AggOp::CountValid, 0, "n"}};
    auto st =
        dftu_utils_test::ok(dataframe::group_agg_state(keys, values, specs));
    REQUIRE(st->light_on);
    if (settled) dftu_utils_test::ok(st->settle_light());
    return st;
}

}  // namespace

TEST_CASE(
    "float partials merge in the light form to the bits the settled merge "
    "gives") {
    const double nan = std::nan("");
    struct Part {
        dstd::Vector<double> cells;
        std::uint8_t valid;
    };
    // NaN cells, a negative zero, null cells, a group with only NaN cells and
    // a group with no valid cell.
    const dstd::Vector<Part> parts{
        Part{{1.5, nan, -0.0, 4.0, -2.0, 7.0, nan, 0.5}, 0xFB},
        Part{{nan, 3.0, 0.0, -9.0, nan, 1.0, 2.0, 6.0}, 0xBF},
        Part{{nan, nan, nan, nan, nan, nan, nan, nan}, 0xFF},
        Part{{1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0}, 0x00}};
    const auto bits = [](const Series& c, std::int64_t r) {
        if (c.type() == TypeId::Float64)
            return std::bit_cast<std::uint64_t>(c.data<double>()[r]);
        return std::bit_cast<std::uint64_t>(c.data<std::int64_t>()[r]);
    };
    for (std::size_t into = 0; into < parts.size(); ++into)
        for (std::size_t from = 0; from < parts.size(); ++from) {
            if (into == from) continue;
            CAPTURE(into);
            CAPTURE(from);
            auto light =
                cells_state(parts[into].cells, parts[into].valid, false);
            auto settled =
                cells_state(parts[into].cells, parts[into].valid, true);
            dftu_utils_test::ok(dataframe::agg_merge(
                *light,
                *cells_state(parts[from].cells, parts[from].valid, false)));
            dftu_utils_test::ok(dataframe::agg_merge(
                *settled,
                *cells_state(parts[from].cells, parts[from].valid, true)));
            CHECK(light->light_on);
            dftu_utils_test::ok(dataframe::agg_sort_groups(*light));
            dftu_utils_test::ok(dataframe::agg_sort_groups(*settled));
            const DataFrame a =
                dftu_utils_test::ok(dataframe::agg_finalize(*light, "k"));
            const DataFrame b =
                dftu_utils_test::ok(dataframe::agg_finalize(*settled, "k"));
            REQUIRE(a.names == b.names);
            REQUIRE(a.num_rows() == 3);
            for (const dstd::SharedString& name : a.names) {
                const Series x = a.column(name);
                const Series y = b.column(name);
                CAPTURE(name.view());
                REQUIRE(x.type() == y.type());
                for (std::int64_t r = 0; r < a.num_rows(); ++r) {
                    CAPTURE(r);
                    REQUIRE(x.is_null(r) == y.is_null(r));
                    if (!x.is_null(r)) CHECK(bits(x, r) == bits(y, r));
                }
            }
        }
}

TEST_CASE(
    "a merge of many groups finds each group, in blocks, as one fold does") {
    // More groups than one block of probes holds; the groups of `a` are the
    // even keys, those of `b` all keys, so a block mixes groups that exist and
    // groups that are new.
    constexpr std::int64_t N = 4000;
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Sum, 0, "s"},
                                      AggSpec{AggOp::Mean, 0, "m"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    const auto build = [&](std::int64_t step, std::int64_t first,
                           std::int64_t base) {
        dstd::Vector<std::int64_t> k;
        dstd::Vector<double> v;
        for (std::int64_t i = first; i < N; i += step)
            for (std::int64_t rep = 0; rep < 3; ++rep) {
                k.push_back(i);
                v.push_back(static_cast<double>(i * 3 + rep + base));
            }
        const auto n = static_cast<std::int64_t>(k.size());
        const Series key = Series::flat_i64(k.data(), n);
        const Series val = Series::flat_f64(v.data(), n);
        const dstd::Vector<const Series*> keys{&key};
        const dstd::Vector<const Series*> values{&val};
        return dftu_utils_test::ok(
            dataframe::group_agg_state(keys, values, specs));
    };
    const auto read = [&](dataframe::AggState& st) {
        dftu_utils_test::ok(dataframe::agg_sort_groups(st));
        const DataFrame f =
            dftu_utils_test::ok(dataframe::agg_finalize(st, "k"));
        REQUIRE(f.num_rows() == N);
        dstd::Vector<double> out;
        for (std::int64_t r = 0; r < N; ++r) {
            CHECK(f.column("k").data<std::int64_t>()[r] == r);
            out.push_back(f.column("s").data<double>()[r]);
            out.push_back(f.column("m").data<double>()[r]);
            out.push_back(f.column("hi").data<double>()[r]);
        }
        return out;
    };
    // The same rows folded one way: `a` and `b` merged in either order.
    auto ab = build(2, 0, 0);
    dftu_utils_test::ok(dataframe::agg_merge(*ab, *build(1, 0, 1000)));
    auto ba = build(1, 0, 1000);
    dftu_utils_test::ok(dataframe::agg_merge(*ba, *build(2, 0, 0)));
    const dstd::Vector<double> x = read(*ab);
    const dstd::Vector<double> y = read(*ba);
    REQUIRE(x.size() == y.size());
    for (std::size_t i = 0; i < x.size(); ++i) CHECK(x[i] == y[i]);
    // Group 2 holds the cells 6, 7, 8 of `a` and 1006, 1007, 1008 of `b`.
    CHECK(x[6] == 3042.0);
    CHECK(x[7] == 3042.0 / 6.0);
    CHECK(x[8] == 1008.0);
    // Group 1 is only in `b`: 1003, 1004, 1005.
    CHECK(x[3] == 3012.0);
}

TEST_CASE("a group min keeps -0.0 and its max +0.0 in any fold order") {
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Min, 0, "lo"},
                                      AggSpec{AggOp::Max, 0, "hi"}};
    auto check_zeros = [](const DataFrame& out) {
        REQUIRE(out.num_rows() == 1);
        CHECK(std::signbit(out.columns[1].data<double>()[0]));
        CHECK(!std::signbit(out.columns[2].data<double>()[0]));
    };
    std::int64_t k[2] = {7, 7};
    const Series key = Series::flat_i64(k, 2);
    const dstd::Vector<const Series*> keys{&key};
    for (const double first : {-0.0, 0.0}) {
        CAPTURE(first);
        // In one state: both rows reach one group's cell.
        double v[2] = {first, -first};
        const Series sv = Series::flat_f64(v, 2);
        const dstd::Vector<const Series*> values{&sv};
        AggStatePtr one = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(*one, keys, values));
        check_zeros(dftu_utils_test::ok(agg_finalize(*one, "k")));
        // In two states, merged in either order.
        const Series a = Series::flat_f64(&v[0], 1);
        const Series b = Series::flat_f64(&v[1], 1);
        const Series ka = Series::flat_i64(k, 1);
        const dstd::Vector<const Series*> kk{&ka};
        const dstd::Vector<const Series*> va{&a}, vb{&b};
        AggStatePtr sa = agg_new(specs), sb = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(*sa, kk, va));
        dftu_utils_test::ok(agg_accumulate(*sb, kk, vb));
        dftu_utils_test::ok(agg_merge(*sa, *sb));
        check_zeros(dftu_utils_test::ok(agg_finalize(*sa, "k")));
    }
}

TEST_CASE("agg_accumulate reads its columns in each layout") {
    const std::int64_t rows = 12;
    const Sample s(rows);
    dstd::Vector<std::int64_t> all(rows);
    std::iota(all.begin(), all.end(), std::int64_t{0});
    const auto fold = [&](dstd::Span<const AggSpec> of, auto layout) {
        const dstd::Vector<AggSpec> specs(of.begin(), of.end());
        dstd::Vector<Series> held;
        held.push_back(layout(s.sk1));
        for (const Series* c : s.values) held.push_back(layout(*c));
        dstd::Vector<const Series*> values;
        for (std::size_t i = 1; i < held.size(); ++i)
            values.push_back(&held[i]);
        AggStatePtr st = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(
            *st, dstd::Span<const Series* const>(s.keys1), values));
        const Series* const key = &held[0];
        AggStatePtr keyed = agg_new(specs);
        dftu_utils_test::ok(agg_accumulate(
            *keyed, dstd::Span<const Series* const>(&key, 1), s.values));
        dftu_utils_test::ok(agg_merge(*st, *keyed));
        return sorted_frame(*st, "k1");
    };
    const auto flat = [](const Series& c) { return c.share(); };
    const auto check = [&](auto layout) {
        check_mixed_match(fold(mixed_specs(), layout),
                          fold(mixed_specs(), flat));
        const dstd::Vector<AggSpec> sum{AggSpec{AggOp::Sum, 0, "sum"}};
        check_columns_match(fold(sum, layout), fold(sum, flat),
                            {{"sum", Cmp::Int}});
    };
    SUBCASE("a selection, as a frame filter gives") {
        check([&](const Series& c) { return selection_over(c, all); });
    }
    SUBCASE("a dictionary of text") {
        check([](const Series& c) {
            return c.type() == TypeId::String ? c.dictionary_encode()
                                              : c.share();
        });
    }
}

TEST_CASE("a sum over a selection that passes the max on the way is finite") {
    const dstd::Vector<std::int64_t> k{0, 0, 0, 0};
    const dstd::Vector<double> v{1e308, 1e308, -1e308, 1.0};
    const Series key = Series::flat_i64(k.data(), 4);
    const Series value =
        selection_over(Series::flat_f64(v.data(), 4), {0, 1, 2, 3});
    const Series* keys[] = {&key};
    const Series* values[] = {&value};
    const DataFrame r = dftu_utils_test::ok(
        dataframe::group_agg(keys, values, {AggSpec{AggOp::Sum, 0, "s"}},
                             dstd::Vector<dstd::String>{"k"}));
    CHECK(r.column("s").data<double>()[0] == 1e308);
}

TEST_CASE("argmax reads a fixed-width value in a later chunk") {
    const std::int64_t head[] = {1, 2}, tail[] = {345, 4};
    const std::int64_t k[] = {7, 7, 7, 7}, by[] = {0, 1, 9, 2};
    const Series key = Series::flat_i64(k, 4), order = Series::flat_i64(by, 4);
    const auto text_of = [&](const Series& first, const Series& rest) {
        const Series whole{
            make_chunked({adopt_series(first.share().release()),
                          adopt_series(rest.share().release())})};
        const Series* const keys[] = {&key};
        const Series* const values[] = {&whole, &order};
        AggSpec most{AggOp::ArgMax, 0, "most"};
        most.by_col = 1;
        AggStatePtr st = agg_new({most});
        dftu_utils_test::ok(agg_accumulate(*st, keys, values));
        return dstd::String(dftu_utils_test::ok(agg_finalize(*st, "k"))
                                .columns[1]
                                .string_at(0));
    };
    CHECK(text_of(make_decimal128(head, 10, 2), make_decimal128(tail, 10, 2)) ==
          "3.45");
    CHECK(text_of(make_decimal256(head, 40, 2), make_decimal256(tail, 40, 2)) ==
          "3.45");
    const dstd::String front[] = {"aa", "bb"}, back[] = {"cd", "ee"};
    CHECK(text_of(make_fixed_size_binary(front, 2),
                  make_fixed_size_binary(back, 2)) == "cd");
}

TEST_CASE("a dynamic input that holds no numbers is refused") {
    const std::int64_t k[] = {1, 1};
    const dstd::String words[] = {"a", "b"};
    const Series key = Series::flat_i64(k, 2);
    const Series text = Series::strings(dstd::Span<const dstd::String>(words));
    const Series* const keys[] = {&key};
    AggStatePtr st = agg_new({}, {{AggOp::Sum, 0.0, "sum_"}});
    const AggDynInput dyn[] = {{"w", &text}};
    const auto fed = agg_accumulate(*st, keys, {}, dyn);
    REQUIRE_FALSE(fed);
    CHECK(fed.error().message().find("argument 'w'") != dstd::String::npos);
}

TEST_CASE("SetUnion refuses a nested type that a later batch brings") {
    const std::int64_t k[] = {1, 1}, v[] = {5, 6};
    const Series key = Series::flat_i64(k, 2);
    const Series* const keys[] = {&key};
    const auto one_each = [](Series items) {
        return Series::list(dstd::Vector<std::int32_t>{0, 1, 2},
                            std::move(items));
    };
    const Series numbers = one_each(Series::flat_i64(v, 2));
    dstd::Vector<Series> fields;
    fields.push_back(Series::flat_i64(v, 2));
    const Series records = Series::structs({"a"}, std::move(fields));
    const Series lists = one_each(one_each(Series::flat_i64(v, 2)));
    for (const Series* later : {&records, &lists}) {
        AggStatePtr st = agg_new({AggSpec{AggOp::SetUnion, 0, "u"}});
        const Series* const first[] = {&numbers};
        dftu_utils_test::ok(agg_accumulate(*st, keys, first));
        const Series* const second[] = {later};
        const auto fed = agg_accumulate(*st, keys, second);
        REQUIRE_FALSE(fed);
        CHECK(fed.error().message().find("does not support") !=
              dstd::String::npos);
    }
}

TEST_CASE("SetUnion refuses a list of dates that a later batch brings") {
    const std::int64_t k[] = {1, 1}, v[] = {5, 6};
    const Series key = Series::flat_i64(k, 2);
    const Series* const keys[] = {&key};
    const dstd::Vector<std::int32_t> days{7, 8};
    const dstd::Vector<std::int32_t> ends{0, 1, 2};
    const Series numbers = Series::list(ends, Series::flat_i64(v, 2));
    const Series dates =
        Series::list(ends, make_fixed<std::int32_t>(TypeId::Date32, days));
    AggStatePtr st = agg_new({AggSpec{AggOp::SetUnion, 0, "u"}});
    const Series* const first[] = {&numbers};
    dftu_utils_test::ok(agg_accumulate(*st, keys, first));
    const Series* const second[] = {&dates};
    const auto fed = agg_accumulate(*st, keys, second);
    REQUIRE_FALSE(fed);
    CHECK(fed.error().message().find("a list of ") != dstd::String::npos);
}

TEST_CASE("a set or sketch takes a later batch of no rows of any type") {
    const std::int64_t k[] = {1, 1}, v[] = {5, 6};
    const Series key = Series::flat_i64(k, 2);
    const Series* const keys[] = {&key};
    const Series numbers = Series::flat_i64(v, 2);
    const Series text = make_string({"", ""});
    dstd::Vector<Series> fields;
    fields.push_back(Series::flat_i64(v, 2));
    const Series records = Series::structs({"a"}, std::move(fields));
    AggStatePtr st = agg_new({AggSpec{AggOp::SetUnion, 0, "u"},
                              AggSpec{AggOp::SketchQuantile, 1, "q", 0.5}});
    const Series* const first[] = {&numbers, &text};
    dftu_utils_test::ok(agg_accumulate(*st, keys, first));
    const Series* const second[] = {&records, &numbers};
    dftu_utils_test::ok(agg_accumulate(*st, keys, second, 0, 0));
}

TEST_CASE("a set, a sketch and an argmax refuse a later type") {
    const std::int64_t k[] = {1};
    const Series key = Series::flat_i64(k, 1);
    const Series* const keys[] = {&key};
    const Series number = Series::flat_i64(k, 1);
    const Series text = make_string({""});
    dstd::Vector<Series> fields;
    fields.push_back(Series::flat_i64(k, 1));
    const Series records = Series::structs({"a"}, std::move(fields));
    struct Case {
        AggSpec spec;
        const Series *held, *later;
    };
    const Case cases[] = {
        {AggSpec{AggOp::SetUnion, 1, "u"}, &number, &records},
        {AggSpec{AggOp::SketchQuantile, 1, "q", 0.5}, &text, &number},
        {AggSpec{AggOp::ArgMax, 1, "a", 0.0, 0}, &number, &records}};
    for (const Case& c : cases) {
        CAPTURE(c.spec.out);
        AggStatePtr st = agg_new({c.spec});
        const Series* const first[] = {&number, c.held};
        dftu_utils_test::ok(agg_accumulate(*st, keys, first));
        const Series* const second[] = {&number, c.later};
        CHECK_FALSE(agg_accumulate(*st, keys, second));
    }
}

TEST_CASE("Count reads no value column, whatever its spec names") {
    const std::int64_t k[] = {1, 1};
    const Series key = Series::flat_i64(k, 2);
    const Series* const keys[] = {&key};
    AggStatePtr st = agg_new({AggSpec{AggOp::Count, 0, "n"}});
    dftu_utils_test::ok(agg_accumulate(*st, keys, {}));
    CHECK(dftu_utils_test::ok(agg_finalize(*st, "k"))
              .columns[1]
              .data<std::int64_t>()[0] == 2);
}

namespace {

// Two parts of one column, folded into one state and merged from two.
struct Parts {
    const Series &held, &later;

    bool one_state(const AggSpec& spec) const {
        const std::int64_t k[] = {1};
        const Series key = Series::flat_i64(k, 1);
        const Series* const keys[] = {&key};
        AggStatePtr st = agg_new({spec});
        const Series* const first[] = {&held, &key};
        dftu_utils_test::ok(agg_accumulate(*st, keys, first));
        const Series* const second[] = {&later, &key};
        return agg_accumulate(*st, keys, second).has_value();
    }
    bool merged(const AggSpec& spec) const {
        const std::int64_t k[] = {1};
        const Series key = Series::flat_i64(k, 1);
        const Series* const keys[] = {&key};
        AggStatePtr a = agg_new({spec}), b = agg_new({spec});
        const Series* const first[] = {&held, &key};
        const Series* const second[] = {&later, &key};
        dftu_utils_test::ok(agg_accumulate(*a, keys, first));
        dftu_utils_test::ok(agg_accumulate(*b, keys, second));
        return agg_merge(*a, *b).has_value();
    }
};

}  // namespace

TEST_CASE("parts of a column in two units are refused, not read as one") {
    const dstd::Vector<std::int64_t> tick{1000};
    const Series milli = make_timestamp(tick, TimeUnit::Milli);
    const Series micro = make_timestamp(tick, TimeUnit::Micro);
    const Series tokyo = make_timestamp(tick, TimeUnit::Milli, "Asia/Tokyo");
    const Series number = Series::flat_i64(tick.data(), 1);
    const Series span_ms = make_duration(tick, TimeUnit::Milli);
    const Series span_us = make_duration(tick, TimeUnit::Micro);
    const Parts apart[] = {{milli, micro},
                           {milli, tokyo},
                           {number, milli},
                           {milli, number},
                           {span_ms, span_us}};
    const AggSpec reads[] = {AggSpec{AggOp::Last, 0, "last"},
                             AggSpec{AggOp::Max, 0, "max"},
                             AggSpec{AggOp::Distinct, 0, "distinct"},
                             AggSpec{AggOp::TopK, 1, "top", 2.0, 0},
                             AggSpec{AggOp::ArgMax, 1, "arg", 0.0, 0}};
    for (const Parts& parts : apart)
        for (const AggSpec& spec : reads) {
            CAPTURE(spec.out);
            CAPTURE(static_cast<int>(&parts - apart));
            CHECK_FALSE(parts.one_state(spec));
            CHECK_FALSE(parts.merged(spec));
        }
    const Parts same{milli, milli};
    for (const AggSpec& spec : reads) {
        CAPTURE(spec.out);
        CHECK(same.one_state(spec));
        CHECK(same.merged(spec));
    }
    const AggSpec valid{AggOp::CountValid, 0, "n"};
    CHECK(apart[0].one_state(valid));
}

TEST_CASE("key parts in two units are refused, not grouped as one") {
    const dstd::Vector<std::int64_t> tick{1000};
    const Series milli = make_timestamp(tick, TimeUnit::Milli);
    const Series micro = make_timestamp(tick, TimeUnit::Micro);
    const Series cents = make_decimal128(tick, 10, 2);
    const Series mills = make_decimal128(tick, 10, 3);
    const Series wide = make_decimal128(tick, 12, 2);
    const auto meets = [](const Series& held, const Series& later) {
        const Series* const first[] = {&held};
        const Series* const second[] = {&later};
        const AggSpec count{AggOp::Count, -1, "n"};
        AggStatePtr one = agg_new({count});
        dftu_utils_test::ok(agg_accumulate(*one, first, {}));
        const bool fed = agg_accumulate(*one, second, {}).has_value();
        AggStatePtr a = agg_new({count}), b = agg_new({count});
        dftu_utils_test::ok(agg_accumulate(*a, first, {}));
        dftu_utils_test::ok(agg_accumulate(*b, second, {}));
        CHECK(agg_merge(*a, *b).has_value() == fed);
        return fed;
    };
    CHECK_FALSE(meets(milli, micro));
    CHECK_FALSE(meets(cents, mills));
    CHECK(meets(milli, milli));
    CHECK(meets(cents, wide));
}

TEST_CASE("a typed SetUnion reads each part under one element type") {
    const std::int64_t v[] = {5}, minus[] = {-1};
    const double half[] = {2.5};
    const std::uint64_t past[] = {std::uint64_t{1} << 63};
    const dstd::Vector<std::int32_t> ends{0, 1};
    const dstd::Vector<std::int64_t> tick{7};
    const auto list = [&](Series items) {
        return Series::list(ends, std::move(items));
    };
    const Series ints = list(Series::flat_i64(v, 1));
    const Series floats = list(Series::flat_f64(half, 1));
    const Series texts = list(make_string({"abc"}));
    const Series below = list(Series::flat_i64(minus, 1));
    const Series big = list(Series::flat(TypeId::Uint64, past, 1));
    const Series stamps = list(make_timestamp(tick, TimeUnit::Milli));
    const Series micros = list(make_timestamp(tick, TimeUnit::Micro));
    const Series halves = list(Series::flat_f64(half, 1).cast(TypeId::Float32));
    const Series number = Series::flat_i64(v, 1);
    const Series real = Series::flat_f64(half, 1);
    const std::uint8_t yes[] = {1};
    const Series flag = Series::flat(TypeId::Bool, yes, 1);
    const AggSpec typed{AggOp::SetUnion, 0, "u", 1.0};
    const Parts apart[] = {{ints, floats},   {ints, texts},  {below, big},
                           {stamps, micros}, {ints, stamps}, {ints, real},
                           {halves, floats}, {flag, number}};
    for (const Parts& parts : apart) {
        CAPTURE(static_cast<int>(&parts - apart));
        CHECK_FALSE(parts.one_state(typed));
        CHECK_FALSE(parts.merged(typed));
    }
    const Series stamp = make_timestamp(tick, TimeUnit::Milli);
    const Series unread = with_nulls(list(Series::flat_f64(half, 1)), 0);
    for (const Parts& parts :
         {Parts{stamps, stamp}, Parts{stamp, stamps}, Parts{ints, unread}})
        CHECK(parts.one_state(typed));
    CHECK(Parts{ints, ints}.one_state(typed));
    CHECK(Parts{ints, number}.one_state(typed));
    CHECK(Parts{number, real}.one_state(typed));
    CHECK(Parts{number, real}.merged(typed));
    const Series word = make_string({"abc"});
    CHECK(Parts{word, word.cast(TypeId::LargeString)}.one_state(typed));
    CHECK(Parts{word, word.cast(TypeId::LargeString)}.merged(typed));
    CHECK(Parts{ints, floats}.one_state(AggSpec{AggOp::SetUnion, 0, "u"}));
}

TEST_CASE("a typed SetUnion takes its type from the first part with a value") {
    const std::int64_t k[] = {1}, v[] = {5};
    const std::uint8_t none[] = {0};
    const Series key = Series::flat_i64(k, 1);
    const Series* const keys[] = {&key};
    const Series blank = Series::flat(TypeId::Int64, v, 1, none);
    const dstd::Vector<std::int64_t> tick{7};
    const Series stamp = make_timestamp(tick, TimeUnit::Nano, "Asia/Tokyo");
    AggStatePtr st = agg_new({AggSpec{AggOp::SetUnion, 0, "u", 1.0}});
    for (const Series* part : {&blank, &stamp, &blank}) {
        const Series* const values[] = {part};
        dftu_utils_test::ok(agg_accumulate(*st, keys, values));
    }
    const auto out = dftu_utils_test::ok(agg_finalize(*st, "k"));
    const DataType item = out.columns[1].data_type().fields[0].type;
    CHECK(item.id == TypeId::Timestamp);
    CHECK(item.time_unit() == TimeUnit::Nano);
    CHECK(item.timezone() == "Asia/Tokyo");
    CHECK(out.columns[1].child(0).data<std::int64_t>()[0] == 7);
}

TEST_CASE("a part of nulls only leaves the unit to the first value") {
    const dstd::Vector<std::int64_t> tick{2000000};
    const std::int64_t one[] = {1};
    const Series number = Series::flat_i64(one, 1);
    const Series blank = with_nulls(make_timestamp(tick, TimeUnit::Milli), 0);
    const Series micro = make_timestamp(tick, TimeUnit::Micro);
    const auto check = [&](const AggState& st) {
        const auto out = dftu_utils_test::ok(agg_finalize(st, "k"));
        CHECK(out.columns[0].data_type().time_unit() == TimeUnit::Micro);
        CHECK(out.columns[1].data_type().time_unit() == TimeUnit::Micro);
    };
    const dstd::Vector<AggSpec> specs{AggSpec{AggOp::Last, 0, "last"}};
    const Series* const none[] = {&blank};
    const Series* const some[] = {&micro};
    AggStatePtr one_state = agg_new(specs);
    dftu_utils_test::ok(agg_accumulate(*one_state, none, none));
    dftu_utils_test::ok(agg_accumulate(*one_state, some, some));
    check(*one_state);
    AggStatePtr a = agg_new(specs), b = agg_new(specs);
    dftu_utils_test::ok(agg_accumulate(*a, none, none));
    dftu_utils_test::ok(agg_accumulate(*b, some, some));
    dftu_utils_test::ok(agg_merge(*a, *b));
    check(*a);
}

TEST_CASE("an argument in two units is refused, not added up") {
    const std::int64_t one[] = {1};
    const dstd::Vector<std::int64_t> tick{1000};
    const Series key = Series::flat_i64(one, 1);
    const Series* const keys[] = {&key};
    const Series milli = make_duration(tick, TimeUnit::Milli);
    const Series micro = make_duration(tick, TimeUnit::Micro);
    const auto fold = [&](AggState& st, const Series& c) {
        const AggDynInput in[] = {{"wait", &c}};
        return agg_accumulate(st, keys, {}, in).has_value();
    };
    const auto fresh = [] {
        return agg_new({}, {AggDynSpec{AggOp::Sum, 0.0, "sum_"}});
    };
    AggStatePtr st = fresh();
    CHECK(fold(*st, milli));
    CHECK(fold(*st, milli));
    CHECK_FALSE(fold(*st, micro));
    AggStatePtr a = fresh(), b = fresh(), c = fresh();
    CHECK(fold(*a, milli));
    CHECK(fold(*b, milli));
    CHECK(fold(*c, micro));
    CHECK(agg_merge(*a, *b).has_value());
    CHECK_FALSE(agg_merge(*a, *c).has_value());
}

TEST_CASE("a typed SetUnion takes the integer type that holds both parts") {
    const std::int64_t five[] = {5}, minus[] = {-1};
    const std::uint64_t past[] = {std::uint64_t{1} << 63}, six[] = {6};
    const dstd::Vector<std::int32_t> ends{0, 1};
    const auto list = [&](const Series& items) {
        return Series::list(ends, items.share());
    };
    const Series small = Series::flat_i64(five, 1);
    const Series below = Series::flat_i64(minus, 1);
    const Series big = Series::flat(TypeId::Uint64, past, 1);
    const Series count = Series::flat(TypeId::Uint64, six, 1);
    const AggSpec typed{AggOp::SetUnion, 0, "u", 1.0};
    const std::int64_t k[] = {1};
    const Series key = Series::flat_i64(k, 1);
    const Series* const keys[] = {&key};
    // The items of the set of `held` and `later`, in one state and merged.
    const auto items = [&](const Series& held, const Series& later) {
        const Series* const first[] = {&held};
        const Series* const second[] = {&later};
        AggStatePtr one = agg_new({typed}), a = agg_new({typed}),
                    b = agg_new({typed});
        dftu_utils_test::ok(agg_accumulate(*one, keys, first));
        dftu_utils_test::ok(agg_accumulate(*one, keys, second));
        dftu_utils_test::ok(agg_accumulate(*a, keys, first));
        dftu_utils_test::ok(agg_accumulate(*b, keys, second));
        dftu_utils_test::ok(agg_merge(*a, *b));
        Series fed =
            dftu_utils_test::ok(agg_finalize(*one, "k")).columns[1].child(0);
        const Series merged =
            dftu_utils_test::ok(agg_finalize(*a, "k")).columns[1].child(0);
        CHECK(fed.type() == merged.type());
        REQUIRE(fed.length() == merged.length());
        for (std::int64_t i = 0; i < fed.length(); ++i)
            CHECK(fed.data<std::uint64_t>()[i] ==
                  merged.data<std::uint64_t>()[i]);
        return fed;
    };
    for (const bool first_list : {false, true})
        for (const bool second_list : {false, true}) {
            CAPTURE(first_list);
            CAPTURE(second_list);
            const auto one = [&](const Series& c) {
                return first_list ? list(c) : c.share();
            };
            const auto two = [&](const Series& c) {
                return second_list ? list(c) : c.share();
            };
            const Series wide = items(one(small), two(big));
            CHECK(wide.type() == TypeId::Uint64);
            REQUIRE(wide.length() == 2);
            CHECK(wide.data<std::uint64_t>()[0] == 5);
            CHECK(wide.data<std::uint64_t>()[1] == past[0]);
            const Series sign = items(one(count), two(below));
            CHECK(sign.type() == TypeId::Int64);
            REQUIRE(sign.length() == 2);
            CHECK(sign.data<std::int64_t>()[0] == -1);
            CHECK(sign.data<std::int64_t>()[1] == 6);
            if (!first_list && !second_list) continue;
            CHECK_FALSE(Parts{one(below), two(big)}.one_state(typed));
            CHECK_FALSE(Parts{one(below), two(big)}.merged(typed));
        }
}

TEST_CASE("a typed SetUnion with no value takes the type of the merged one") {
    const std::int64_t five[] = {5};
    const double none[] = {0.0};
    const dstd::Vector<std::int64_t> tick{7};
    const dstd::Vector<std::int32_t> ends{0, 1}, empty{0, 0};
    const Series number = Series::flat_i64(five, 1);
    const Series ints = Series::list(ends, Series::flat_i64(five, 1));
    const Series floats = Series::list(empty, Series::flat_f64(none, 0));
    const Series unread = with_nulls(Series::flat_f64(none, 1), 0);
    const Series milli = with_nulls(make_timestamp(tick, TimeUnit::Milli), 0);
    const Series micro = make_timestamp(tick, TimeUnit::Micro);
    const AggSpec typed{AggOp::SetUnion, 0, "u", 1.0};
    const std::int64_t k[] = {1};
    const Series key = Series::flat_i64(k, 1);
    const Series* const keys[] = {&key};
    const Parts pairs[] = {{floats, ints},
                           {ints, floats},
                           {unread, number},
                           {number, unread},
                           {milli, micro}};
    for (const Parts& parts : pairs) {
        CAPTURE(static_cast<int>(&parts - pairs));
        const Series* const first[] = {&parts.held};
        const Series* const second[] = {&parts.later};
        AggStatePtr a = agg_new({typed}), b = agg_new({typed});
        dftu_utils_test::ok(agg_accumulate(*a, keys, first));
        dftu_utils_test::ok(agg_accumulate(*b, keys, second));
        dftu_utils_test::ok(agg_merge(*a, *b));
        const Series got =
            dftu_utils_test::ok(agg_finalize(*a, "k")).columns[1].child(0);
        const bool timed = &parts == &pairs[4];
        CHECK(got.type() == (timed ? TypeId::Timestamp : TypeId::Int64));
        if (timed) CHECK(got.data_type().time_unit() == TimeUnit::Micro);
        REQUIRE(got.length() == 1);
        CHECK(got.data<std::int64_t>()[0] == (timed ? 7 : 5));
    }
}

TEST_CASE("agg_merge_many reads each typed set under one element type") {
    const std::int64_t k[] = {1}, five[] = {5}, minus[] = {-1};
    const std::uint64_t past[] = {std::uint64_t{1} << 63};
    const dstd::Vector<std::int32_t> ends{0, 1};
    const Series key = Series::flat_i64(k, 1);
    const Series* const keys[] = {&key};
    const Series small = Series::list(ends, Series::flat_i64(five, 1));
    const Series below = Series::list(ends, Series::flat_i64(minus, 1));
    const Series big =
        Series::list(ends, Series::flat(TypeId::Uint64, past, 1));
    const auto merged = [&](dstd::Span<const Series* const> parts) {
        dstd::Vector<AggStatePtr> states;
        for (const Series* part : parts) {
            const Series* const values[] = {part};
            states.push_back(agg_new({AggSpec{AggOp::SetUnion, 0, "u", 1.0}}));
            dftu_utils_test::ok(agg_accumulate(*states.back(), keys, values));
        }
        return agg_merge_many(std::move(states));
    };
    const Series* const apart[] = {&small, &big, &below};
    CHECK_FALSE(merged(apart).has_value());
    const Series* const meet[] = {&small, &big, &small};
    const AggStatePtr st = dftu_utils_test::ok(merged(meet));
    const Series got =
        dftu_utils_test::ok(agg_finalize(*st, "k")).columns[1].child(0);
    CHECK(got.type() == TypeId::Uint64);
    REQUIRE(got.length() == 2);
    CHECK(got.data<std::uint64_t>()[1] == past[0]);
}

TEST_CASE("dynamic population moments distinguish empty and constant groups") {
    DynSample s;
    const std::uint8_t valid = 3;
    const Series x = Series::flat_f64(s.y.data(), 4, &valid);
    auto st = dataframe::agg_new(
        {AggSpec{AggOp::Count, -1, "n"}},
        {{AggOp::Skew, 0.0, "skew_"}, {AggOp::Kurt, 0.0, "kurt_"}});
    dftu_utils_test::ok(agg_accumulate(
        *st, s.keys, {}, dstd::Vector<AggDynInput>{{"x", &x}, {"k", &s.sk}}));
    DataFrame r = sorted_frame(*st, "k");
    CHECK(r.column("skew_x").data<double>()[0] == doctest::Approx(0.0));
    CHECK(r.column("kurt_x").data<double>()[0] == doctest::Approx(-2.0));
    CHECK(r.column("skew_x").is_null(1));
    CHECK(r.column("kurt_x").is_null(1));
    CHECK(std::isnan(r.column("skew_k").data<double>()[0]));
    CHECK(std::isnan(r.column("kurt_k").data<double>()[0]));
}

namespace {

// The bytes that a write asks for a blob of `st`: what the state holds, or
// what its cells take at their full size when that is more.
std::size_t blob_price(const AggState& st) {
    const std::size_t held = agg_approx_bytes(st);
    const std::size_t inner = held - std::min(held, agg_cell_bytes(st));
    const auto groups = static_cast<std::size_t>(agg_group_count(st));
    const std::size_t cells =
        groups * (agg_group_bytes(st.specs) + GROUP_KEY_BYTES +
                  KEY_CELL_BYTES * st.nkeys);
    return agg_empty_bytes(st.specs) + std::max(held, cells + inner);
}

// A sum with a state that is not plain bytes.
struct TextTotal {
    std::int64_t total = 0;
    dstd::String text;
};
struct TextSum : TotalUdaf<TextSum, TextTotal> {
    static constexpr const char* NAME = "text_sum";
    void serialize(const State& s, dstd::String& out) const {
        out.append(reinterpret_cast<const char*>(&s.total), sizeof(s.total));
    }
    dstd::Result<void> deserialize(State& s, dstd::StringView in) const {
        std::memcpy(&s.total, in.data(), sizeof(s.total));
        return {};
    }
};

}  // namespace

TEST_CASE("a blob takes its bytes and never more than its price") {
    constexpr std::int64_t ROWS = 1 << 20;
    dstd::Vector<std::int64_t> many, one, ints;
    dstd::Vector<double> floats;
    dstd::Vector<dstd::String> texts;
    for (std::int64_t i = 0; i < ROWS; ++i) {
        one.push_back(7);
        floats.push_back(static_cast<double>(i));
    }
    constexpr std::int64_t GROUPS = 5000;
    for (std::int64_t i = 0; i < GROUPS; ++i) {
        many.push_back(i);
        ints.push_back(i * 1'000'003);
        texts.push_back(dstd::fmt<"a text of some length {}">(i));
    }
    const Series hot = Series::flat_i64(one.data(), ROWS);
    const Series f = Series::flat_f64(floats.data(), ROWS);
    const Series k = Series::flat_i64(many.data(), GROUPS);
    const Series v = Series::flat_i64(ints.data(), GROUPS);
    const Series t = Series::strings(texts);
    const auto check = [](const AggState& st, dstd::CStringView what) {
        INFO(doctest::String(what.c_str()));
        const dstd::String blob = dftu_utils_test::ok(agg_serialize(st, true));
        // The heap can round a block up.
        CHECK(blob.capacity() <= blob.size() + 64);
        CHECK(blob.capacity() <= blob_price(st));
        CHECK(agg_deserialize(blob, true).has_value());
        const dstd::String full = dftu_utils_test::ok(agg_serialize(st, false));
        CHECK(full.capacity() <= full.size() + 64);
        CHECK(agg_deserialize(full, false).has_value());
    };
    const auto fold = [](dstd::Vector<AggSpec> specs, const Series& key,
                         const Series& value) {
        return dftu_utils_test::ok(group_agg_state(
            dstd::Vector<const Series*>{&key},
            dstd::Vector<const Series*>{&value}, std::move(specs)));
    };
    const AggStatePtr light = fold({AggSpec{AggOp::Sum, 0, "s"}}, k, v);
    CHECK(light->light_on);
    check(*light, "light");
    check(
        *fold({AggSpec{AggOp::Skew, 0, "s"}, AggSpec{AggOp::Pct, 0, "p", 0.5}},
              k, v),
        "full with a sketch");
    check(*fold({AggSpec{AggOp::SetUnion, 0, "s"}}, k, t), "sets");
    check(*fold({AggSpec{AggOp::First, 0, "s"}}, t, t), "texts");
    check(*fold({AggSpec{AggOp::Quantile, 0, "m", 0.5}}, hot, f), "one group");
    for (const AggOp op : {AggOp::Sum, AggOp::Skew, AggOp::Pct}) {
        AggStatePtr dyn = agg_new({}, {{op, 0.5, "d_"}});
        const dstd::String names[] = {"a0", "a1", "a2", "a3"};
        dstd::Vector<AggDynInput> inputs;
        for (const dstd::String& name : names)
            inputs.push_back(AggDynInput{name, &v});
        dftu_utils_test::ok(
            agg_accumulate(*dyn, dstd::Vector<const Series*>{&k}, {}, inputs));
        for (const dstd::String& name : names)
            CHECK(dyn->dyn_ids.contains(name));
        CHECK(dyn->dyn_ids.size() == 4);
        check(*dyn, "dynamic");
    }
}

namespace {

// Says FIRST bytes when asked for the size, and then writes SECOND.
template <std::uint64_t FIRST, std::uint64_t SECOND>
dftu_status two_sizes(dftu_ctx*, void*, const void*, std::uint8_t* out,
                      std::uint64_t, std::uint64_t* size) {
    *size = out == nullptr ? FIRST : SECOND;
    return DFTU_OK;
}

// One group for each of `groups` rows.
AggStatePtr with_serialize(std::int64_t groups,
                           decltype(dftu_udaf_desc::serialize) serialize) {
    dftu_udaf_desc desc = dataframe::detail::udaf_desc_of<TextSum>(
        TextSum::NAME, UdafOptions{UdafFlag::ParallelSafe});
    desc.serialize = serialize;
    const auto reg = make_udaf(desc);
    REQUIRE(reg.has_value());
    dstd::Vector<std::int64_t> ids(static_cast<std::size_t>(groups));
    std::iota(ids.begin(), ids.end(), std::int64_t{0});
    const Series c = Series::flat_i64(ids.data(), groups);
    AggSpec spec{AggOp::Udaf, 0, "s"};
    spec.fn = TextSum::NAME;
    return dftu_utils_test::ok(group_agg_state(dstd::Vector<const Series*>{&c},
                                               dstd::Vector<const Series*>{&c},
                                               {spec}));
}

}  // namespace

TEST_CASE("a UDAF that reports a huge state under a hard cap is an error") {
    const AggStatePtr st =
        with_serialize(1, two_sizes<(1ull << 30), (1ull << 30)>);
    const std::size_t cap = cap_with(std::size_t{64} << 20);
    const CapGuard guard(cap);
    if (memory::config().backend == memory::Backend::System) return;
    const auto refused = agg_serialize(*st, true);
    REQUIRE_FALSE(refused.has_value());
    CHECK(refused.error().condition() == dstd::Condition::OutOfMemory);
}

TEST_CASE("UDAF states too large to add up are a size error") {
    constexpr std::uint64_t HUGE_SIZE =
        std::numeric_limits<std::uint64_t>::max();
    constexpr std::uint64_t HALF = std::uint64_t{1} << 63;
    const AggStatePtr states[] = {
        with_serialize(1, two_sizes<HUGE_SIZE, HUGE_SIZE>),
        // They add up to zero in 64 bits.
        with_serialize(2, two_sizes<HALF, HALF>)};
    for (const AggStatePtr& st : states) {
        CAPTURE(agg_group_count(*st));
        const auto failed = agg_serialize(*st, true);
        REQUIRE_FALSE(failed.has_value());
        CHECK(failed.error().condition() == dstd::Condition::InvalidArgument);
        CHECK(failed.error().format().find("take more than") !=
              dstd::String::npos);
    }
}

TEST_CASE("a UDAF that writes another size than it said gives no blob") {
    const AggStatePtr states[] = {with_serialize(3, two_sizes<8, 4>),
                                  with_serialize(3, two_sizes<8, 16>)};
    for (const AggStatePtr& st : states)
        CHECK_FALSE(agg_serialize(*st, true).has_value());
}

TEST_CASE("the room of UDAF bytes is held until the last state is written") {
    static bool taken;
    constexpr std::uint64_t SIZE = std::uint64_t{16} << 20;
    const AggStatePtr st = with_serialize(
        1,
        [](dftu_ctx*, void*, const void*, std::uint8_t* out, std::uint64_t,
           std::uint64_t* size) -> dftu_status {
            *size = SIZE;
            if (out != nullptr)
                taken = static_cast<bool>(
                    memory::detail::current_pool().try_reserve(3 * SIZE / 2));
            return DFTU_OK;
        });
    const CapGuard guard(cap_with(std::size_t{64} << 20));
    if (memory::config().backend == memory::Backend::System) return;
    taken = true;
    CHECK(dftu_utils_test::ok(agg_serialize(*st, true)).size() > SIZE);
    CHECK_FALSE(taken);
}

TEST_CASE("the blob of a UDAF piece takes the room that its writer holds") {
    const auto reg = make_udaf<TextSum>();
    REQUIRE(reg.has_value());
    constexpr std::int64_t GROUPS = 20'000;
    dstd::Vector<std::int64_t> ids(static_cast<std::size_t>(GROUPS));
    std::iota(ids.begin(), ids.end(), std::int64_t{0});
    const Series c = Series::flat_i64(ids.data(), GROUPS);
    AggSpec spec{AggOp::Udaf, 0, "s"};
    spec.fn = TextSum::NAME;
    const AggStatePtr st = dftu_utils_test::ok(
        group_agg_state(dstd::Vector<const Series*>{&c},
                        dstd::Vector<const Series*>{&c}, {spec}));
    const dstd::String want = dftu_utils_test::ok(agg_serialize(*st, true));
    const CapGuard guard(cap_with(std::size_t{64} << 20));
    if (memory::config().backend == memory::Backend::System) return;
    memory::Pool& pool = memory::detail::current_pool();
    const memory::Reservation held =
        pool.try_reserve(2 * (agg_approx_bytes(*st) + want.size()));
    REQUIRE(static_cast<bool>(held));
    // Others take the rest of the hard cap.
    dstd::Vector<memory::Reservation> taken;
    for (std::size_t bytes = std::size_t{64} << 20; bytes >= 4096; bytes /= 2)
        while (memory::Reservation some = pool.try_reserve(bytes))
            taken.push_back(std::move(some));
    CHECK(dftu_utils_test::ok(agg_serialize_piece(*st, held.bytes(), 0)) ==
          want);
    // With no room of its own the writer gets an error.
    CHECK_FALSE(agg_serialize(*st, true).has_value());
}

namespace {

std::uint64_t widest_of(dstd::Span<const AggStatePtr> states) {
    std::uint64_t most = 0;
    for (const AggStatePtr& st : states)
        for (std::int64_t g = 0; st && g < agg_group_count(*st); ++g) {
            const AggInner in =
                agg_inner_bytes(*st, static_cast<std::size_t>(g));
            most = std::max<std::uint64_t>(most, in.rest + in.values);
        }
    return most;
}

// Each group that is new has one row, and so has each that a merge brings.
static std::size_t growth_of(const AggState& st, const StateBytes& bytes,
                             std::size_t fresh) {
    return agg_growth_bytes(st, agg_list_growth(st), bytes.inner(),
                            bytes.most_inner(), fresh, fresh,
                            std::numeric_limits<std::size_t>::max());
}

// The states of one test, in a pool of their own.
struct Pooled {
    memory::PoolHandle pool = memory::detail::current_pool().child(
        "state_bytes_test", memory::PoolKind::Results);
    AggStatePtr states[2];
    StateBytes bytes;
    std::int64_t rows = 0;

    // Gives the most that a group got.
    std::uint64_t fold(std::size_t at, const AggSpec& spec, const Series& key,
                       const Series& value, const Series& by) {
        const memory::detail::Scope scope(*pool);
        if (!states[at]) states[at] = agg_new({spec});
        const Series* const keys[] = {&key};
        const Series* const values[] = {&value, &by};
        agg_set_row_base(*states[at], rows);
        rows += key.length();
        dftu_utils_test::ok(agg_accumulate(*states[at], keys, values));
        return spill::group_gain_bytes(*states[at], key.length(), keys, values,
                                       0);
    }
    void read(std::uint64_t limit, std::uint64_t gain = 0) {
        bytes.read(*pool, states, limit, gain);
    }
    // The second state goes into the first one.
    void merge() {
        const std::uint64_t inner =
            agg_approx_bytes(*states[1]) - agg_cell_bytes(*states[1]);
        {
            const memory::detail::Scope scope(*pool);
            dftu_utils_test::ok(agg_merge(*states[0], *states[1]));
        }
        states[1].reset();
        bytes.merged(inner);
    }
};

}  // namespace

TEST_CASE("no group holds more than the bound of its states") {
    constexpr std::int64_t ROWS = 4096;
    constexpr std::uint64_t LIMIT = std::uint64_t{64} << 10;
    for (const AggOp op :
         {AggOp::Quantile, AggOp::SetUnion, AggOp::ListSorted, AggOp::First,
          AggOp::Sample, AggOp::Last, AggOp::ArgMax, AggOp::TopK,
          AggOp::ApproxTopK, AggOp::Distinct}) {
        CAPTURE(static_cast<int>(op));
        AggSpec spec{op, 0, "s"};
        if (op == AggOp::Quantile) spec.param = 0.5;
        if (op == AggOp::Sample || op == AggOp::TopK || op == AggOp::ApproxTopK)
            spec.param = 500;
        if (op == AggOp::ListSorted || op == AggOp::ArgMax || op == AggOp::TopK)
            spec.by_col = 1;
        const bool text = op != AggOp::Quantile && op != AggOp::ListSorted;
        Pooled at;
        for (std::int64_t step = 0; step < 48; ++step) {
            dstd::Vector<std::int64_t> k;
            dstd::Vector<double> f;
            dstd::Vector<dstd::String> t;
            for (std::int64_t r = 0; r < ROWS; ++r) {
                // One key has half of the rows.
                k.push_back(r % 2 == 0 ? 0 : (step * ROWS + r) % 3000);
                f.push_back(static_cast<double>(step * ROWS + r));
                t.push_back(dstd::fmt<"a text that is long enough {} {}">(
                    step, r % 500));
            }
            const Series key = Series::flat_i64(k.data(), ROWS);
            const Series value =
                text ? Series::strings(t) : Series::flat_f64(f.data(), ROWS);
            at.read(LIMIT, at.fold(step % 3 == 0 ? 0 : 1, spec, key, value,
                                   Series::flat_f64(f.data(), ROWS)));
            CHECK(at.bytes.most_inner() >= widest_of(at.states));
            if (step % 3 != 2) continue;
            at.merge();
            at.read(LIMIT);
            CHECK(at.bytes.most_inner() >= widest_of(at.states));
        }
        CHECK(at.bytes.held >= agg_approx_bytes(*at.states[0]));
        // The bound follows the largest group and not the whole state.
        at.bytes.walk(*at.pool, at.states, LIMIT);
        CHECK(at.bytes.widest == widest_of(at.states));
        CHECK(at.bytes.piece <= at.bytes.widest);
    }
}

TEST_CASE("a float sum does not depend on where its rows are parted") {
    // The large cells cancel, and the small one is what is left.
    constexpr double TINY = 5e-324;
    constexpr unsigned ROWS = 5;
    for (const double m : {1e308, 5e307, 1e300}) {
        const double cells[ROWS] = {m, m, -m, TINY, -m};
        for (unsigned cuts = 0; cuts < 1u << (ROWS - 1); ++cuts) {
            CAPTURE(m);
            CAPTURE(cuts);
            const AggSpec spec{AggOp::Sum, 0, "s"};
            const AggStatePtr all = agg_new({spec});
            AggStatePtr part = agg_new({spec});
            for (unsigned r = 0; r < ROWS; ++r) {
                const std::int64_t k = 7;
                const Series key = Series::flat_i64(&k, 1);
                const Series value = Series::flat_f64(cells + r, 1);
                const Series* const keys[] = {&key};
                const Series* const values[] = {&value};
                dftu_utils_test::ok(
                    agg_accumulate_exact(*part, keys, values, {}, 1));
                if (r + 1 < ROWS && (cuts >> r & 1) == 0) continue;
                const AggStatePtr back = dftu_utils_test::ok(
                    agg_deserialize(dftu_utils_test::ok(agg_serialize(*part))));
                dftu_utils_test::ok(agg_merge(*all, *back));
                part = agg_new({spec});
            }
            const DataFrame got = sorted_frame(*all, "k");
            CHECK(got.column("s").data<double>()[0] == TINY);
        }
    }
}

TEST_CASE("a long text that comes as others go keeps the bound true") {
    constexpr std::uint64_t LIMIT = std::uint64_t{64} << 10;
    constexpr std::size_t LONG = std::size_t{1} << 20;
    const std::int64_t k[] = {1, 2, 3};
    const Series key = Series::flat_i64(k, 3);
    const dstd::Pair<AggOp, bool> CASES[] = {
        {AggOp::TopK, false}, {AggOp::TopK, true},    {AggOp::Last, false},
        {AggOp::Last, true},  {AggOp::ArgMax, false}, {AggOp::ArgMax, true}};
    for (const auto& [op, merges] : CASES) {
        CAPTURE(static_cast<int>(op));
        CAPTURE(merges);
        const AggSpec spec{op, 0, "s", 1.0, 1};
        Pooled at;
        const auto fold = [&](std::size_t to, std::int64_t step,
                              dstd::Span<const std::size_t> sizes) {
            dstd::Vector<dstd::String> texts;
            for (const std::size_t n : sizes) texts.emplace_back(n, 'a');
            const std::int64_t by[] = {step, step, step};
            return at.fold(to, spec, key, Series::strings(texts),
                           Series::flat_i64(by, 3));
        };
        const std::size_t two[] = {LONG, LONG, 1};
        const std::size_t last[] = {1, 1, 2 * LONG};
        fold(0, 1, two);
        at.bytes.walk(*at.pool, at.states, LIMIT);
        const std::uint64_t before = at.bytes.held;
        // The long text comes in, and the two others go.
        std::uint64_t gain = fold(merges ? 1 : 0, 2, last);
        if (merges) {
            gain =
                agg_approx_bytes(*at.states[1]) - agg_cell_bytes(*at.states[1]);
            const memory::detail::Scope scope(*at.pool);
            dftu_utils_test::ok(agg_merge(*at.states[0], *at.states[1]));
            at.states[1].reset();
        }
        at.read(std::uint64_t{1} << 40, gain);
        CHECK(at.bytes.held <= before + LONG / 8);
        CHECK(widest_of(at.states) >= 2 * LONG);
        CHECK(at.bytes.most_inner() >= widest_of(at.states));
    }
}

TEST_CASE("a merge of two full groups leaves room for their next value") {
    constexpr std::int64_t ROWS = 1 << 17;
    AggSpec spec{AggOp::Quantile, 0, "m"};
    spec.param = 0.5;
    const dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS), 7);
    const dstd::Vector<double> v(static_cast<std::size_t>(ROWS), 1.0);
    const Series key = Series::flat_i64(k.data(), ROWS);
    const Series value = Series::flat_f64(v.data(), ROWS);
    Pooled at;
    for (const std::size_t z : {0, 1}) at.fold(z, spec, key, value, value);
    at.bytes.walk(*at.pool, at.states, 1 << 20);
    const std::uint64_t one = at.bytes.widest;
    CHECK(one >= static_cast<std::uint64_t>(ROWS) * sizeof(double));
    at.merge();
    at.read(std::uint64_t{1} << 40);
    const std::uint64_t held = widest_of(at.states);
    CHECK(held >= 2 * static_cast<std::uint64_t>(ROWS) * sizeof(double));
    CHECK(at.bytes.most_inner() >= held);
    // A full list doubles, and the old one is there until the copy is done.
    const std::uint64_t room = at.bytes.most_inner();
    at.fold(0, spec, key.slice(0, 1), value.slice(0, 1), value.slice(0, 1));
    CHECK(widest_of(at.states) - held <= room);
}

#if DFTRACER_UTILS_TEST_PROBES
TEST_CASE("the price of a fold covers a state that grows or changes its form") {
    constexpr std::int64_t GROUPS = 1 << 16;
    dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(GROUPS));
    std::iota(ints.begin(), ints.end(), std::int64_t{0});
    dstd::Vector<double> floats(ints.begin(), ints.end());
    dstd::Vector<dstd::String> texts, controls;
    for (std::int64_t r = 0; r < GROUPS; ++r) {
        texts.push_back(dstd::fmt<"a text that is long enough {}">(r));
        controls.push_back(dstd::String(24, '\x01') + dstd::to_string(r));
    }
    const Series i64 = Series::flat_i64(ints.data(), GROUPS);
    const Series f64 = Series::flat_f64(floats.data(), GROUPS);
    const Series text = Series::strings(texts);
    const Series control = Series::strings(controls);
    const double half[] = {0.5};
    const std::int64_t fresh[] = {GROUPS};
    const Series frac = Series::flat_f64(half, 1);
    const Series next = Series::flat_i64(fresh, 1);
    const dstd::String longer[] = {dstd::String(100, 'y')};
    const Series word = Series::strings(longer);
    struct Case {
        const char* name;
        AggOp op;
        const Series& keys;
        const Series& values;
        const Series& key;
        const Series& value;
        bool changes;
    };
    const Case cases[] = {
        {"a new group", AggOp::Sum, i64, i64, next, next, false},
        {"a new text key", AggOp::Sum, text, i64, word, next, false},
        {"a float key", AggOp::Sum, i64, i64, frac, next, true},
        {"a float value", AggOp::Sum, i64, i64, next, frac, true},
        {"a number key among texts", AggOp::Sum, text, i64, next, next, true},
        {"a number key among control bytes", AggOp::Sum, control, i64, next,
         next, true},
        {"a text key among floats", AggOp::Sum, f64, i64, word, next, true},
        {"a text in place of numbers", AggOp::First, i64, i64, next, word,
         true},
        {"a number in place of texts", AggOp::First, i64, text, next, next,
         true},
        {"floats in a set", AggOp::SetUnion, i64, i64, next, frac, true},
        {"a new set", AggOp::SetUnion, i64, text, next, word, false},
        {"a number in lists of texts", AggOp::ListSorted, i64, text, next, next,
         true},
    };
    for (const Case& c : cases) {
        INFO("case " << c.name);
        const AggSpec spec{c.op, 0, "s", 0.0,
                           c.op == AggOp::ListSorted ? 1 : -1};
        Pooled at;
        at.fold(0, spec, c.keys, c.values, i64);
        at.read(1 << 20);
        AggBatch batch;
        batch.keys = {&c.key};
        batch.values = {&c.value, &next};
        const std::size_t rewrite = agg_rewrite_bytes(
            *at.states[0], dstd::Span<const AggBatch>(&batch, 1));
        CHECK((rewrite != 0) == c.changes);
        const std::size_t growth = growth_of(*at.states[0], at.bytes, 1);
        CHECK(growth <= 2 * at.bytes.held);
        const std::size_t price =
            rewrite + growth +
            spill::fold_bytes(*at.states[0], 1, batch.keys, batch.values, 0, 0);
        const std::uint64_t held = at.bytes.held;
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { at.fold(0, spec, c.key, c.value, next); });
        CHECK(peak <= price);
        at.read(1 << 20);
        CHECK(at.bytes.held <= held + price);
    }
}

TEST_CASE("rows give a sketch the keys of the values that they have") {
    constexpr double NONE = std::numeric_limits<double>::infinity();
    const AggStatePtr st = agg_new({AggSpec{AggOp::Pct, 0, "p"}});
    DDSketch sketch;
    sketch.add(2.0);
    sketch.add(1024.0);
    const auto keys = sketch.key_range();
    // The fourth row is null.
    const std::uint8_t valid[1] = {0x77};
    for (const double last : {2.0, -8.0, NONE, -NONE, std::nan("")}) {
        CAPTURE(last);
        const double cells[] = {0.0, 1024.0, -0.0, -1e300, 2.0, 2.0, last};
        const Series value = Series::flat_f64(cells, 7, valid);
        const Series* const values[] = {&value};
        const AggSketches met = spill::sketches_of(*st, values, 1);
        const AggSketchUse& use = met.slots.front();
        CHECK(use.least == keys.first - 1);
        CHECK(use.most == keys.second + 1);
        CHECK(use.has_extra == (last != 2.0));
    }
    const double zeros[] = {0.0, -0.0};
    const Series value = Series::flat_f64(zeros, 2);
    const Series* const values[] = {&value};
    const AggSketches met = spill::sketches_of(*st, values, 1);
    CHECK(met.slots.front().least > met.slots.front().most);
    CHECK_FALSE(met.slots.front().has_extra);
}

TEST_CASE("a part of a column in chunks gives a sketch its own keys") {
    const AggStatePtr st = agg_new({AggSpec{AggOp::Pct, 0, "p"}});
    const double cells[] = {1e30, 2.0, 1024.0, -1e30};
    const Series whole = Series::flat_f64(cells, 4);
    dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
    parts.push_back(adopt_series(whole.slice(0, 2).release()));
    parts.push_back(adopt_series(whole.slice(2, 2).release()));
    const Series chunks{make_chunked(std::move(parts))};
    const auto use_of = [&](const Series& value, std::int64_t first,
                            std::int64_t rows) {
        const Series* const values[] = {&value};
        return spill::sketches_of(*st, values, 1, 1, 0, {first, rows})
            .slots.front();
    };
    for (const std::int64_t first : {0, 1, 2, 3})
        for (std::int64_t rows = 1; first + rows <= 4; ++rows)
            CHECK(use_of(chunks, first, rows) == use_of(whole, first, rows));
    CHECK(use_of(chunks, 1, 2).most < use_of(chunks, 0, 4).most);
}

TEST_CASE("the price of a row with a sketch has the bins of both signs") {
    constexpr std::int64_t GROUPS = 100;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS));
    std::iota(k.begin(), k.end(), std::int64_t{0});
    const Series key = Series::flat_i64(k.data(), GROUPS);
    const Series* const keys[] = {&key};
    // One row for each group, with a sketch of the two values.
    const auto rows_of = [&](double low, double high) {
        DDSketch sketch;
        sketch.add(low);
        sketch.add(high);
        const auto bytes = sketch.serialize();
        const dstd::String text =
            dstd::base64_encode(bytes.data(), bytes.size());
        return Series::strings(
            dstd::Vector<dstd::StringView>(k.size(), dstd::StringView(text)));
    };
    const AggStatePtr st =
        agg_new({AggSpec{AggOp::SketchQuantile, 0, "q", 0.5}});
    const auto held = [&] { return agg_sketches(*st).slots.front().held; };
    const dstd::Pair<double, double> steps[] = {{-1.0, 1.0}, {-1e30, 1e30}};
    for (const auto& [low, high] : steps) {
        CAPTURE(high);
        const Series value = rows_of(low, high);
        const Series* const values[] = {&value};
        const bool is_new = agg_group_count(*st) == 0;
        const std::size_t price = agg_sketch_bytes(
            agg_sketches(*st),
            spill::sketches_of(*st, values, is_new ? GROUPS : 0));
        const std::size_t before = held();
        dftu_utils_test::ok(agg_accumulate(*st, keys, values));
        CHECK(held() <= before + price);
    }
    CHECK(held() >= 2 * GROUPS * DDSketch::MAX_BINS * sizeof(std::uint32_t));
    // Rows of a column that is not there can open one sketch to its full size.
    AggSketches one;
    one.slots.emplace_back().count = 1;
    one.slots.front().opened = 1;
    CHECK(agg_sketch_bytes(one, spill::sketches_of(*st, {}, 0)) >=
          2 * DDSketch::MAX_BINS * sizeof(std::uint32_t));
}

TEST_CASE("the price of sketches covers what they gain") {
    constexpr std::int64_t ROWS = 3000;
    struct Case {
        const char* name;
        double (*value)(std::int64_t row);
        // The most bytes of a group, or 0 for no such limit.
        std::size_t most = 0;
    };
    const Case cases[] = {
        {"zeros", [](std::int64_t) { return 0.0; }, 1},
        {"one value", [](std::int64_t) { return 7.0; }, 256},
        {"near values",
         [](std::int64_t r) { return 100.0 + static_cast<double>(r % 97); },
         1024},
        {"far values",
         [](std::int64_t r) {
             return std::ldexp(1.0, static_cast<int>(r % 90));
         }},
        {"both signs",
         [](std::int64_t r) { return static_cast<double>(r % 501 - 250); }},
        {"large values",
         [](std::int64_t r) { return 1e297 * static_cast<double>(1000 + r); }},
        {"the smallest values",
         [](std::int64_t r) { return 5e-324 * static_cast<double>(r + 1); }},
        {"values that are not finite",
         [](std::int64_t r) {
             return r % 5 == 0   ? std::nan("")
                    : r % 7 == 0 ? std::numeric_limits<double>::infinity()
                                 : 1.0;
         }},
        {"one far value late", [](std::int64_t r) {
             return r == 2 * ROWS + 5 ? 1e30 : 1.0 + static_cast<double>(r % 5);
         }}};
    for (const Case& c : cases) {
        for (const std::int64_t groups : {1, 60, 2000}) {
            for (const bool is_dyn : {false, true}) {
                CAPTURE(c.name);
                CAPTURE(groups);
                CAPTURE(is_dyn);
                AggStatePtr states[2];
                const auto held = [&](const AggStatePtr& st) {
                    const AggSketches all = agg_sketches(*st);
                    return all.slots.front().held;
                };
                for (std::int64_t step = 0; step < 6; ++step) {
                    dstd::Vector<std::int64_t> k;
                    dstd::Vector<double> v;
                    for (std::int64_t r = 0; r < ROWS; ++r) {
                        k.push_back(r % groups);
                        v.push_back(c.value(step * ROWS + r));
                    }
                    const Series key = Series::flat_i64(k.data(), ROWS);
                    const Series value = Series::flat_f64(v.data(), ROWS);
                    const Series* const keys[] = {&key};
                    const Series* const values[] = {&value};
                    AggStatePtr& st = states[step % 2];
                    if (!st)
                        st = is_dyn ? agg_new({}, {{AggOp::Pct, 0.5, "p_"}})
                                    : agg_new({AggSpec{AggOp::Pct, 0, "p"}});
                    const std::size_t fresh =
                        agg_group_count(*st) == 0
                            ? static_cast<std::size_t>(groups)
                            : 0;
                    const std::size_t price = agg_sketch_bytes(
                        agg_sketches(*st),
                        spill::sketches_of(*st, values, fresh,
                                           static_cast<std::size_t>(groups),
                                           is_dyn ? 1 : 0));
                    const std::size_t before = held(st);
                    if (is_dyn)
                        accumulate_dyn(*st, {&key}, {{"x", &value}});
                    else
                        dftu_utils_test::ok(agg_accumulate(*st, keys, values));
                    CHECK(held(st) <= before + price);
                    if (c.most != 0 && !is_dyn)
                        CHECK(price <=
                              static_cast<std::size_t>(groups + 1) * c.most);
                    if (step % 2 == 0) continue;
                    const std::size_t merge = agg_sketch_bytes(
                        agg_sketches(*states[0]), agg_sketches(*states[1]));
                    const std::size_t apart = held(states[0]);
                    dftu_utils_test::ok(agg_merge(*states[0], *states[1]));
                    CHECK(held(states[0]) <= apart + merge);
                    states[1].reset();
                }
            }
        }
    }
}

TEST_CASE("a piece has room for the bins between two far keys") {
    const std::int64_t k[] = {1, 1, 2, 2};
    const double v[] = {1.0, 1e15, -1e15, -1.0};
    const Series key = Series::flat_i64(k, 4);
    const Series value = Series::flat_f64(v, 4);
    const AggSpec spec{AggOp::Pct, 0, "p", 0.5};
    Pooled at;
    at.fold(0, spec, key, value, key);
    at.read(1 << 20);
    const std::size_t blob =
        dftu_utils_test::ok(agg_serialize(*at.states[0], true)).size();
    CHECK(blob > 2 * 4096);
    CHECK(blob <= agg_empty_bytes({&spec, 1}) +
                      2 * (agg_group_bytes({&spec, 1}) + GROUP_KEY_BYTES +
                           KEY_CELL_BYTES) +
                      at.bytes.blob_inner());
    CHECK(at.bytes.most_piece() >= blob / 2 - agg_group_bytes({&spec, 1}));
    CHECK(at.bytes.most_piece() < blob);
}

TEST_CASE("the price of an output covers the columns and what makes them") {
    std::int64_t groups = 1 << 15;
    dstd::String tail = "is on the heap";
    SUBCASE("short texts") {}
    SUBCASE("texts in their cells") { tail.clear(); }
    SUBCASE("long texts") {
        groups = 1 << 9;
        tail = dstd::String(4096, 'x');
    }
    SUBCASE("texts of control bytes") {
        groups = 1 << 9;
        tail = dstd::String(4096, '\x01');
    }
    const std::int64_t rows = 4 * groups;
    dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(rows));
    dstd::Vector<std::int64_t> by(ints.size());
    dstd::Vector<dstd::String> names, texts;
    for (std::int64_t r = 0; r < rows; ++r) {
        ints[static_cast<std::size_t>(r)] = r % groups;
        by[static_cast<std::size_t>(r)] = r;
        names.push_back(dstd::fmt<"a key {} {}">(r % groups, tail));
        texts.push_back(dstd::fmt<"a text {} {}">(r, tail));
    }
    const Series number = Series::flat_i64(ints.data(), rows);
    const Series order = Series::flat_i64(by.data(), rows);
    const Series name = Series::strings(names);
    const Series text = Series::strings(texts);
    const Series* const values[] = {&text, &order};
    struct Case {
        AggOp op;
        std::int32_t value;
        double param;
        std::int32_t by;
    };
    const Case cases[] = {
        {AggOp::Sum, 1, 0.0, -1},      {AggOp::Var, 1, 0.0, -1},
        {AggOp::First, 0, 0.0, -1},    {AggOp::ArgMax, 0, 0.0, 1},
        {AggOp::SetUnion, 0, 0.0, -1}, {AggOp::SetUnion, 0, 1.0, -1},
        {AggOp::Sample, 0, 3.0, -1},   {AggOp::ListSorted, 0, 0.0, 1},
        {AggOp::TopK, 0, 3.0, 1},      {AggOp::ApproxTopK, 0, 3.0, -1},
        {AggOp::Hist, 1, 0.0, -1},     {AggOp::Quantile, 1, 0.5, -1}};
    for (const Series* key : {&number, &name})
        for (const std::size_t specs : {1, 2})
            for (const Case& c : cases) {
                CAPTURE(static_cast<int>(c.op));
                CAPTURE(c.param);
                CAPTURE(key == &name);
                CAPTURE(specs);
                const dstd::Vector<AggSpec> all(
                    specs, AggSpec{c.op, c.value, "a", c.param, c.by});
                const AggStatePtr st = dftu_utils_test::ok(group_agg_state(
                    dstd::Vector<const Series*>{key}, values, all));
                AggOutputBytes price(*st);
                price.add_all();
                DataFrame out;
                const std::size_t peak = dftu_utils_test::peak_of([&] {
                    out = dftu_utils_test::ok(agg_finalize(*st, "k"));
                    for (Series& column : out.columns)
                        column = column.materialize();
                });
                CHECK(out.num_rows() == groups);
                CHECK(peak <= price.bytes());
            }
}

TEST_CASE("the price of an output of one row has its many columns") {
    const std::int64_t one[] = {1};
    const Series c = Series::flat_i64(one, 1);
    const Series* const columns[] = {&c};
    dstd::Vector<AggSpec> specs;
    for (int i = 0; i < 4096; ++i)
        specs.push_back(AggSpec{AggOp::Sum, 0, dstd::fmt<"s{}">(i)});
    const AggStatePtr st =
        dftu_utils_test::ok(group_agg_state(columns, columns, specs));
    AggOutputBytes price(*st);
    price.add_all();
    DataFrame out;
    CHECK(dftu_utils_test::peak_of([&] {
              out = dftu_utils_test::ok(agg_finalize(*st, "k"));
          }) <= price.bytes());
}

TEST_CASE("the price of an output has the names of its columns") {
    constexpr std::size_t NAMES = 512;
    const std::int64_t one[] = {1};
    const Series c = Series::flat_i64(one, 1);
    const Series* const columns[] = {&c};
    const dstd::String tail(4096, 'n');
    AggDynLayout layout;
    const dstd::String keys[] = {"k" + tail};
    dstd::Vector<AggSpec> specs;
    dstd::Vector<AggDynSpec> dyn;
    SUBCASE("dynamic ones") {
        dyn = {{AggOp::Sum, 0.0, "sum_"},
               {AggOp::Min, 0.0, "min_"},
               {AggOp::Max, 0.0, "max_"},
               {AggOp::Count, 0.0, "count_"}};
        for (std::size_t i = 0; i < NAMES; ++i)
            layout.emplace(dstd::fmt<"{}{}">(i, tail), FieldStatDomain::I64);
    }
    SUBCASE("the prefixes of dynamic ones") {
        dyn = {{AggOp::Sum, 0.0, tail}, {AggOp::Count, 0.0, "c" + tail}};
        for (std::size_t i = 0; i < NAMES; ++i)
            layout.emplace(dstd::to_string(i), FieldStatDomain::I64);
    }
    SUBCASE("those of the specs") {
        for (std::size_t i = 0; i < NAMES; ++i)
            specs.push_back(AggSpec{AggOp::Sum, 0, dstd::fmt<"{}{}">(i, tail)});
    }
    const AggStatePtr st = agg_new(specs, dyn);
    dftu_utils_test::ok(agg_accumulate(*st, columns, columns));
    const auto check = [&](const AggOutputBytes& price, auto&& finalize) {
        DataFrame out;
        const std::size_t peak =
            dftu_utils_test::peak_of([&] { out = finalize(); });
        CHECK(out.columns.size() >= NAMES);
        CHECK(peak <= price.bytes());
        CHECK(price.bytes() <= 2 * peak);
    };
    AggOutputBytes price(*st, keys, &layout);
    price.add_all();
    check(price,
          [&] { return dftu_utils_test::ok(agg_finalize(*st, keys, layout)); });
}

TEST_CASE("the price of an output has the zeros of null keys") {
    constexpr std::int64_t ROWS = 4096;
    constexpr std::int32_t WIDTH = 4096;
    const dstd::Vector<dstd::String> same(static_cast<std::size_t>(ROWS),
                                          dstd::String(WIDTH, 'w'));
    dstd::Vector<std::uint8_t> valid(ROWS / 8, 0);
    SUBCASE("in all rows") {}
    SUBCASE("in half of the rows") {
        std::fill(valid.begin(), valid.end(), std::uint8_t{0x55});
    }
    const Series wide = make_fixed_size_binary(same, WIDTH);
    wide.handle()->validity = copy_bitmap(valid.data(), ROWS);
    wide.handle()->null_count = valid.front() == 0 ? ROWS : ROWS / 2;
    dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(ROWS));
    std::iota(ints.begin(), ints.end(), std::int64_t{0});
    const Series number = Series::flat_i64(ints.data(), ROWS);
    const Series* const keys[] = {&number, &wide};
    const Series* const values[] = {&number};
    const AggStatePtr st = dftu_utils_test::ok(group_agg_state(
        keys, values, dstd::Vector<AggSpec>{AggSpec{AggOp::Sum, 0, "s"}}));
    AggOutputBytes price(*st);
    price.add_all();
    const dstd::String names[] = {"a", "b"};
    DataFrame out;
    // An idle run of the heap can be larger than the block that takes it.
    heap_base();
    const std::size_t peak = dftu_utils_test::peak_of(
        [&] { out = dftu_utils_test::ok(agg_finalize(*st, names)); });
    CHECK(out.num_rows() == ROWS);
    CHECK(peak >= static_cast<std::size_t>(ROWS) * WIDTH);
    CHECK(peak <= price.bytes());
    CHECK(price.bytes() <= 3 * peak);
}

TEST_CASE("the cells of one key have one width") {
    const dstd::String two[] = {"aa", "bb"};
    const dstd::String four[] = {"cccc", "dddd"};
    const std::int64_t ones[] = {1, 1};
    const Series narrow = make_fixed_size_binary(two, 2);
    const Series wide = make_fixed_size_binary(four, 4);
    const Series blank = make_fixed_size_binary(two, 2);
    const std::uint8_t none[] = {0};
    blank.handle()->validity = copy_bitmap(none, 2);
    blank.handle()->null_count = 2;
    const Series value = Series::flat_i64(ones, 2);
    const auto folded = [&](const Series& first, const Series& second,
                            bool merges) -> dstd::Result<DataFrame> {
        AggStatePtr states[2];
        for (AggStatePtr& st : states)
            st = agg_new({AggSpec{AggOp::Sum, 0, "s"}});
        const Series* const values[] = {&value};
        const Series* const a[] = {&first};
        const Series* const b[] = {&second};
        AggState& st = *states[0];
        if (auto done = agg_accumulate(st, a, values); !done)
            return done.error();
        AggState& next = merges ? *states[1] : st;
        if (auto done = agg_accumulate(next, b, values); !done)
            return done.error();
        if (merges) DFTRACER_UTILS_TRY_VOID(agg_merge(st, next));
        return dftu_utils_test::ok(agg_finalize(st, "k"));
    };
    for (const bool merges : {false, true}) {
        CAPTURE(merges);
        dftu_utils_test::expect_error(folded(narrow, wide, merges),
                                      common::ErrorCode::InvalidArgument);
        for (const bool first : {false, true}) {
            CAPTURE(first);
            const DataFrame out =
                dftu_utils_test::ok(first ? folded(blank, wide, merges)
                                          : folded(wide, blank, merges));
            const Series& key = out.columns[0];
            CHECK(out.num_rows() == 3);
            CHECK(key.data_type().fixed_size() == 4);
            CHECK(key.handle()->data.size() == 12);
        }
    }
}

TEST_CASE("the fast count of a state is no less than a walk of its groups") {
    constexpr std::size_t LONG = 200'000;
    constexpr std::uint64_t LIMIT = std::uint64_t{1} << 20;
    const dstd::String texts[] = {dstd::String(LONG, 'a'), dstd::String("b"),
                                  dstd::String("c"), dstd::String(LONG, 'd')};
    const std::int64_t groups[] = {1, 2, 3, 1};
    const Series key = Series::flat_i64(groups, 4);
    const Series value = Series::strings(texts);
    const Series* const keys[] = {&key};
    const Series* const values[] = {&value};
    const memory::PoolHandle pool = memory::detail::current_pool().child(
        "count_test", memory::PoolKind::Results);
    dstd::Vector<AggStatePtr> states;
    {
        const memory::detail::Scope scope(*pool);
        states.push_back(agg_new(
            {AggSpec{AggOp::First, 0, "f"}, AggSpec{AggOp::Last, 0, "l"}}));
        dftu_utils_test::ok(agg_accumulate(*states.back(), keys, values));
    }
    StateBytes walked;
    walked.walk(*pool, states, LIMIT);
    StateBytes counted;
    counted.count(*pool, states, LIMIT);
    CHECK(walked.most_piece() >= 2 * LONG);
    CHECK(counted.held == walked.held);
    CHECK(counted.cells == walked.cells);
    CHECK(counted.most_inner() >= walked.most_inner());
    CHECK(counted.most_piece() >= walked.most_piece());
}

TEST_CASE("only the arrays that are full grow") {
    const auto keys_from = [](std::int64_t first, std::int64_t count) {
        dstd::Vector<std::int64_t> k(static_cast<std::size_t>(count));
        std::iota(k.begin(), k.end(), first);
        return Series::flat_i64(k.data(), count);
    };
    const AggSpec spec{AggOp::Sum, 0, "s"};
    Pooled at;
    const auto fold = [&](std::int64_t first, std::int64_t count) {
        const Series k = keys_from(first, count);
        at.fold(0, spec, k, k, k);
        at.read(1 << 20);
    };
    const auto growth = [&](std::size_t fresh) {
        return growth_of(*at.states[0], at.bytes, fresh);
    };
    constexpr std::int64_t FULL = 1 << 16;
    fold(0, FULL);
    CHECK(growth(1) > at.bytes.held);
    CHECK(growth(0) == 0);
    // All have twice the room now.
    fold(FULL, 1);
    CHECK(growth(1) == 0);
    // The buckets of the keys are full before the arrays are.
    const auto& buckets = at.states[0]->key_buckets;
    const auto most = static_cast<std::int64_t>(
        static_cast<double>(buckets.bucket_count()) *
        static_cast<double>(buckets.max_load_factor()));
    REQUIRE(most < 2 * FULL);
    fold(FULL + 1, most - FULL - 1);
    CHECK(growth(1) > 0);
    CHECK(growth(1) < at.bytes.held / 2);
}

// The heap has a page more for the old size of a block and for the new one.
static constexpr std::size_t PAGES_AHEAD = 2 * memory::detail::HEAP_PAGE_SIZE;

TEST_CASE("a row of a group with many names grows the table of that group") {
    constexpr std::size_t GROUPS = 16;
    constexpr std::uint64_t WIDEST = 1 << 20;
    dstd::Vector<std::int64_t> k(GROUPS);
    std::iota(k.begin(), k.end(), 0);
    const Series key = Series::flat_i64(k.data(), GROUPS);
    const Series* const keys[] = {&key};
    const dstd::Vector<AggSpec> specs{{AggOp::Count, -1, "n"}};
    AggStatePtr st = agg_new(specs, dyn_specs());
    REQUIRE(
        agg_accumulate(*st, keys, {}, dstd::Vector<AggDynInput>{{"x", &key}}));
    const auto growth = [&](std::size_t groups) {
        return agg_growth_bytes(*st, {}, GROUPS * WIDEST, WIDEST, 0, groups,
                                groups);
    };
    CHECK(growth(1) >= WIDEST);
    CHECK(growth(1) <= 3 * WIDEST);
    CHECK(growth(GROUPS) >= GROUPS * WIDEST);
}

TEST_CASE("long lists cost what the rows of a fold can make grow") {
    constexpr std::int64_t GROUPS = 512;
    constexpr std::int64_t EACH = 300;
    dstd::Vector<std::int64_t> k, v;
    for (std::int64_t r = 0; r < GROUPS * EACH; ++r) {
        k.push_back(r % GROUPS);
        v.push_back(r);
    }
    // Each fold brings values that no list has.
    std::int64_t next = GROUPS * EACH;
    const auto first = [](dstd::Span<const std::int64_t> of,
                          std::int64_t rows) {
        return Series::flat_i64(of.data(), rows);
    };
    for (const AggOp op :
         {AggOp::Quantile, AggOp::ListSorted, AggOp::SetUnion}) {
        CAPTURE(static_cast<int>(op));
        const AggSpec spec{op, 0, "s", op == AggOp::Quantile ? 0.5 : 0.0,
                           op == AggOp::ListSorted ? 1 : -1};
        Pooled at;
        const Series all = first(v, GROUPS * EACH);
        at.fold(0, spec, first(k, GROUPS * EACH), all, all);
        // Folds `rows` rows and gives the price of what the lists grow by.
        const auto fold = [&](std::int64_t rows) {
            at.read(1 << 20);
            const AggState& st = *at.states[0];
            const auto of = static_cast<std::size_t>(rows);
            const std::size_t growth =
                agg_growth_bytes(st, agg_list_growth(st), at.bytes.inner(),
                                 at.bytes.most_inner(), 0,
                                 std::min<std::size_t>(of, GROUPS), of);
            CAPTURE(rows);
            const Series key = first(k, rows);
            std::iota(v.begin(), v.begin() + rows, next);
            next += rows;
            const Series value = first(v, rows);
            const Series* const keys[] = {&key};
            const Series* const values[] = {&value, &value};
            const std::size_t price =
                growth + spill::fold_bytes(st, agg_spec_bytes({&spec, 1}), rows,
                                           0, keys, values, 0, 0, {}, true);
            const std::size_t peak = dftu_utils_test::peak_of(
                [&] { at.fold(0, spec, key, value, value); });
            CHECK(peak <= price + PAGES_AHEAD);
            return growth;
        };
        // Only the lists that a few rows can fill have a price.
        for (const std::int64_t rows : {std::int64_t{1}, GROUPS}) {
            const std::size_t growth = fold(rows);
            CHECK(growth <= at.bytes.held / 8);
        }
        // Row by row all of them get full.
        std::size_t most = 0;
        for (int round = 0; round < 100; ++round)
            most = std::max(most, fold(GROUPS));
        CHECK(most >= at.bytes.held / 16);
        fold(80 * GROUPS);
    }
}

TEST_CASE("sums of integers that wrap have a price") {
    constexpr std::int64_t GROUPS = 1 << 14;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(GROUPS));
    std::iota(k.begin(), k.end(), std::int64_t{0});
    const dstd::Vector<std::int64_t> v(
        k.size(), std::numeric_limits<std::int64_t>::max());
    const Series key = Series::flat_i64(k.data(), GROUPS);
    const Series value = Series::flat_i64(v.data(), GROUPS);
    CHECK(agg_int_peak(value) == std::ldexp(1.0, 63));
    CHECK(agg_int_peak(Series::flat_f64(dstd::Vector<double>(4, 1e300).data(),
                                        4)) == 0.0);
    const AggSpec spec{AggOp::Sum, 0, "s"};
    Pooled at;
    at.fold(0, spec, key, value, value);
    // Few values and small ones give no wrap.
    CHECK(agg_wrap_bytes(*at.states[0], 1e9 * GROUPS, k.size()) == 0);
    double magnitude = std::ldexp(static_cast<double>(GROUPS), 63);
    for (int round = 0; round < 4; ++round) {
        CAPTURE(round);
        at.read(1 << 20);
        magnitude += std::ldexp(static_cast<double>(GROUPS), 63);
        const Series* const keys[] = {&key};
        const Series* const values[] = {&value};
        const std::size_t price =
            agg_wrap_bytes(*at.states[0], magnitude, k.size()) +
            growth_of(*at.states[0], at.bytes, 0) +
            spill::fold_bytes(*at.states[0], agg_spec_bytes({&spec, 1}), GROUPS,
                              0, keys, values, 0, 0, {}, true);
        const std::size_t peak = dftu_utils_test::peak_of(
            [&] { at.fold(0, spec, key, value, value); });
        CHECK(peak <= price + PAGES_AHEAD);
    }
    CHECK(at.states[0]->light_carry.size() == k.size());
}

TEST_CASE("one wrap more than the table of wraps holds has a price") {
    constexpr std::int64_t MOST = std::numeric_limits<std::int64_t>::max();
    dstd::HashMap<std::size_t, std::int64_t> table;
    table.reserve(std::size_t{1} << 17);
    const auto full =
        static_cast<std::int64_t>(static_cast<double>(table.bucket_count()) *
                                  static_cast<double>(table.max_load_factor()));
    const std::int64_t groups = full + 1;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(groups));
    std::iota(k.begin(), k.end(), std::int64_t{0});
    const dstd::Vector<std::int64_t> v(k.size(), MOST);
    const AggSpec spec{AggOp::Sum, 0, "s"};
    Pooled at;
    double magnitude = 0;
    for (const std::int64_t rows : {groups, full}) {
        const Series value = Series::flat_i64(v.data(), rows);
        at.fold(0, spec, Series::flat_i64(k.data(), rows), value, value);
        magnitude += std::ldexp(static_cast<double>(rows), 63);
    }
    REQUIRE(at.states[0]->light_carry.size() == static_cast<std::size_t>(full));
    at.read(1 << 20);
    const std::int64_t one = 1;
    const Series key = Series::flat_i64(&k.back(), 1);
    const Series value = Series::flat_i64(&one, 1);
    const std::size_t price =
        agg_wrap_bytes(*at.states[0], magnitude + 1, k.size());
    const std::size_t peak =
        dftu_utils_test::peak_of([&] { at.fold(0, spec, key, value, value); });
    REQUIRE(at.states[0]->light_carry.size() == k.size());
    CHECK(peak <= price + PAGES_AHEAD);
}

TEST_CASE("a state grows no more than the groups that can still come") {
    constexpr std::int64_t FULL = 1 << 14;
    constexpr std::int64_t FRESH = 100;
    dstd::Vector<std::int64_t> ints(static_cast<std::size_t>(FULL + FRESH));
    std::iota(ints.begin(), ints.end(), std::int64_t{0});
    dstd::Vector<dstd::String> texts;
    for (const std::int64_t i : ints)
        texts.push_back(dstd::fmt<"a text that is long enough {}">(i));
    const Series numbers = Series::flat_i64(ints.data(), FULL + FRESH);
    const Series words = Series::strings(texts);
    for (const AggOp op : {AggOp::Sum, AggOp::Last, AggOp::SetUnion,
                           AggOp::Quantile, AggOp::ListSorted})
        for (const Series* key : {&numbers, &words})
            // The groups that can still come: each one there, and more.
            for (const std::int64_t most :
                 {FULL + FRESH, 3 * FULL, 64 * FULL}) {
                CAPTURE(static_cast<int>(op));
                CAPTURE(key == &words);
                CAPTURE(most);
                const AggSpec spec{op, 0, "s", 0.5,
                                   op == AggOp::ListSorted ? 1 : -1};
                Pooled at;
                const auto fold = [&](std::size_t to, std::int64_t first,
                                      std::int64_t rows) {
                    const Series value = numbers.slice(first, rows);
                    at.fold(to, spec, key->slice(first, rows), value, value);
                };
                fold(0, 0, FULL);
                fold(1, FULL, FRESH);
                at.bytes.walk(*at.pool, at.states, 1 << 20);
                AggState& into = *at.states[0];
                const auto growth = [&] {
                    return growth_of(into, at.bytes, FRESH);
                };
                const std::size_t twice = growth();
                into.most_groups = static_cast<std::size_t>(most);
                const std::size_t price =
                    growth() + at.bytes.inner() + FRESH * sizeof(std::int64_t);
                if (most == FULL + FRESH) CHECK(growth() < twice * 3 / 4);
                const std::size_t peak = dftu_utils_test::peak_of([&] {
                    const memory::detail::Scope scope(*at.pool);
                    dftu_utils_test::ok(agg_merge(into, *at.states[1]));
                });
                CHECK(agg_group_count(into) == FULL + FRESH);
                CHECK(into.counts.capacity() <=
                      std::min<std::size_t>(into.most_groups,
                                            2 * std::size_t{FULL} + 2));
                CHECK(peak <= price);
            }
}

TEST_CASE("few keys that are far apart have the room of their table") {
    constexpr std::int64_t ROWS = 1 << 16;
    constexpr std::int64_t KEYS = 10;
    constexpr std::int64_t STEP = 20'000;
    constexpr std::int64_t LAST = (KEYS - 1) * STEP;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(ROWS));
    for (std::int64_t r = 0; r < ROWS; ++r)
        k[static_cast<std::size_t>(r)] = r % KEYS * STEP;
    const Series key = Series::flat_i64(k.data(), ROWS);
    const AggSpec spec{AggOp::Sum, 0, "s"};
    const AggStatePtr none = agg_new({spec});
    const Series* const in[] = {&key};
    const std::size_t rest = spill::fold_bytes(
        *none, agg_spec_bytes({&spec, 1}), ROWS, KEYS, in, in, 0, 0, {});
    const std::size_t table = agg_direct_bytes(*none, 0, LAST, ROWS);
    Pooled at;
    at.fold(0, spec, key, key, key);
    at.read(1 << 20);
    CHECK(at.bytes.held > rest);
    CHECK(at.bytes.held <= rest + table);
    // The table is there now, and another span needs a new one.
    const AggState& has = *at.states[0];
    CHECK(agg_direct_bytes(has, 0, LAST, ROWS) == 0);
    CHECK(agg_direct_bytes(has, 0, LAST + STEP, ROWS) > table);
    // Keys with no table.
    CHECK(agg_direct_bytes(has, -1, 0, ROWS) == 0);
    CHECK(agg_direct_bytes(*none, 0, 4 * ROWS + 1024, ROWS) == 0);
}

TEST_CASE("the price of a merge covers parts of any forms") {
    constexpr std::int64_t GROUPS = 1 << 14;
    const auto size = static_cast<std::size_t>(GROUPS);
    dstd::Vector<std::int64_t> ints(size), low(size), high(size);
    dstd::Vector<dstd::String> texts, controls;
    for (std::int64_t r = 0; r < GROUPS; ++r) {
        ints[static_cast<std::size_t>(r)] = r;
        low[static_cast<std::size_t>(r)] = -r;
        high[static_cast<std::size_t>(r)] = r + GROUPS;
        texts.push_back(dstd::fmt<"a text that is long enough {}">(r));
        controls.push_back(dstd::String(400, '\x01') + dstd::to_string(r));
    }
    const dstd::Vector<double> floats(ints.begin(), ints.end());
    const Series key = Series::flat_i64(ints.data(), GROUPS);
    const Series below = Series::flat_i64(low.data(), GROUPS);
    const Series above = Series::flat_i64(high.data(), GROUPS);
    const Series real = Series::flat_f64(floats.data(), GROUPS);
    const Series text = Series::strings(texts);
    const Series control = Series::strings(controls);
    const Series none = Series::nulls(TypeId::Int64, GROUPS);
    const Series no_bytes = Series::nulls(TypeId::Binary, GROUPS);
    struct Part {
        const Series& key;
        const Series& value;
        // The name of a dynamic input of the value, or none.
        const char* name = nullptr;
    };
    struct Case {
        const char* label;
        AggOp op;
        dstd::Vector<Part> parts;
        bool changes;
    };
    const Case cases[] = {
        {"other groups", AggOp::Sum, {{key, key}, {above, key}}, false},
        {"the same groups", AggOp::Sum, {{key, key}, {key, key}}, false},
        {"float keys", AggOp::Sum, {{key, key}, {real, key}}, true},
        {"float values", AggOp::Sum, {{key, key}, {key, real}}, true},
        {"text keys", AggOp::Sum, {{key, key}, {control, key}}, true},
        {"text values", AggOp::First, {{key, key}, {key, text}}, true},
        {"numbers and texts after null keys",
         AggOp::Sum,
         {{none, key}, {key, key}, {control, key}},
         true},
        {"numbers and controls after null keys of bytes",
         AggOp::Sum,
         {{no_bytes, key}, {key, key}, {control, key}},
         true},
        {"numbers and texts after null values",
         AggOp::First,
         {{key, none}, {above, key}, {below, text}},
         true},
        {"numbers and controls after null values",
         AggOp::First,
         {{key, none}, {above, key}, {below, control}},
         true},
        {"a dynamic name of one type",
         AggOp::Sum,
         {{key, key, "a"}, {above, key, "a"}, {key, key, "b"}},
         false},
        {"a dynamic name of two types",
         AggOp::Sum,
         {{key, key, "a"}, {key, real, "a"}},
         true},
        {"a dynamic name of two types that the first part has not",
         AggOp::Sum,
         {{key, key, "a"}, {key, key, "b"}, {key, real, "b"}},
         true},
    };
    for (const Case& c : cases) {
        INFO("case " << c.label);
        memory::PoolHandle pool = memory::detail::current_pool().child(
            "merge_price_test", memory::PoolKind::Results);
        dstd::Vector<AggStatePtr> states;
        dstd::Vector<const AggState*> parts;
        StateBytes bytes;
        std::size_t groups = 0;
        {
            const memory::detail::Scope scope(*pool);
            for (const Part& p : c.parts) {
                const Series* const keys[] = {&p.key};
                if (p.name) {
                    states.push_back(agg_new({}, {{AggOp::Sum, 0.0, "s_"}}));
                    accumulate_dyn(*states.back(), {&p.key},
                                   {{p.name, &p.value}});
                } else {
                    states.push_back(agg_new({AggSpec{c.op, 0, "s"}}));
                    const Series* const values[] = {&p.value};
                    dftu_utils_test::ok(
                        agg_accumulate(*states.back(), keys, values));
                }
                parts.push_back(states.back().get());
            }
        }
        bytes.walk(*pool, states, std::uint64_t{1} << 20);
        for (std::size_t p = 1; p < parts.size(); ++p)
            groups += static_cast<std::size_t>(agg_group_count(*parts[p]));
        const std::size_t rewrite = agg_rewrite_bytes(parts);
        CHECK((rewrite != 0) == c.changes);
        const std::size_t price = rewrite + bytes.inner() +
                                  groups * sizeof(std::int64_t) +
                                  growth_of(*parts.front(), bytes, groups);
        const std::size_t peak = dftu_utils_test::peak_of([&] {
            const memory::detail::Scope scope(*pool);
            for (std::size_t p = 1; p < states.size(); ++p)
                dftu_utils_test::ok(agg_merge(*states.front(), *states[p]));
        });
        CHECK(peak <= price);
    }
}

TEST_CASE("the price of some rows is that of a copy of them") {
    constexpr std::int64_t ROWS = 512;
    dstd::Vector<std::int32_t> ends{0};
    dstd::Vector<dstd::String> items;
    dstd::Vector<dstd::String> texts;
    for (std::int64_t r = 0; r < ROWS; ++r) {
        // One row has most of the text.
        const std::size_t size = r == 7 ? 100'000 : 50;
        for (std::int64_t i = 0; i < r % 4; ++i)
            items.push_back(dstd::String(size, 'x') +
                            dstd::to_string(r * 4 + i));
        ends.push_back(static_cast<std::int32_t>(items.size()));
        texts.push_back(dstd::String(size, 'k') + dstd::to_string(r));
    }
    const Series list = Series::list(ends, Series::strings(items));
    const Series text = Series::strings(texts);
    dstd::Vector<std::int64_t> odd;
    for (std::int64_t r = 1; r < ROWS; r += 2) odd.push_back(r);
    const auto chunks_of = [&](const Series& c) {
        dstd::Vector<dstd::SharedPtr<dftu_series>> parts;
        for (const std::int64_t at : {0, 5, 200}) {
            const std::int64_t end = at == 0 ? 5 : at == 5 ? 200 : ROWS;
            dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(end - at));
            std::iota(rows.begin(), rows.end(), at);
            parts.push_back(adopt_series(c.take(rows).release()));
        }
        return Series{make_chunked(std::move(parts))};
    };
    const dstd::Pair<AggOp, const Series*> CASES[] = {{AggOp::SetUnion, &list},
                                                      {AggOp::First, &text}};
    for (const auto& [op, column] : CASES) {
        CAPTURE(static_cast<int>(op));
        const AggSpec spec{op, 0, "s"};
        const AggStatePtr st = agg_new({spec});
        const AggSpecBytes each = agg_spec_bytes({&spec, 1});
        const auto price = [&](const Series& key, const Series& value,
                               std::int64_t rows, const spill::RowSpan& span) {
            const Series* const keys[] = {&key};
            const Series* const values[] = {&value};
            return dstd::Pair<std::size_t, std::size_t>{
                spill::fold_bytes(*st, each, rows, rows, keys, values, 0, 0,
                                  span),
                spill::group_gain_bytes(*st, rows, keys, values, 0, span)};
        };
        const Series held[][2] = {
            {text.share(), column->share()},
            {chunks_of(text), chunks_of(*column)},
            {selection_over(text, odd), selection_over(*column, odd)}};
        for (const auto& [key, value] : held) {
            CAPTURE(static_cast<int>(value.encoding()));
            for (const std::int64_t first : {0, 3, 7, 100, 190}) {
                CAPTURE(first);
                for (const std::int64_t rows : {1, 3, 20, 60}) {
                    CAPTURE(rows);
                    dstd::Vector<std::int64_t> at(
                        static_cast<std::size_t>(rows));
                    std::iota(at.begin(), at.end(), first);
                    const auto copy = price(key.take(at), value.take(at), rows,
                                            spill::RowSpan{});
                    const auto part = price(key, value, rows, {first, rows});
                    CHECK(part.first >= copy.first);
                    CHECK(part.first <= copy.first + copy.first / 4);
                    CHECK(part.second >= copy.second);
                    // No group gets more than all of these rows.
                    CHECK(part.second <= part.first);
                }
            }
        }
    }
}

TEST_CASE("lists and sets of more values than a count holds are an error") {
    dstd::Vector<std::int64_t> ids(100), values(100);
    std::iota(values.begin(), values.end(), std::int64_t{1});
    for (std::size_t i = 0; i < ids.size(); ++i)
        ids[i] = static_cast<std::int64_t>(i % 2);
    const Series k = Series::flat_i64(ids.data(), 100);
    const Series v = Series::flat_i64(values.data(), 100);
    const auto fold = [&](AggSpec spec) {
        return dftu_utils_test::ok(
            group_agg_state(dstd::Vector<const Series*>{&k},
                            dstd::Vector<const Series*>{&v}, {spec}));
    };
    const AggSpec list{AggOp::ListSorted, 0, "l", 0.0, 0};
    for (const AggSpec& spec : {list, AggSpec{AggOp::SetUnion, 0, "l"}})
        for (const std::uint64_t limit : {49, 50}) {
            INFO("op " << static_cast<int>(spec.op));
            const AggStatePtr st = fold(spec);
            agg_size_probe().list = limit;
            const auto blob = agg_serialize(*st, true);
            agg_size_probe().list = 0;
            CHECK(blob.has_value() == (limit == 50));
        }
    for (const AggSpec& spec :
         {list, AggSpec{AggOp::Hist, 0, "l"},
          AggSpec{AggOp::ApproxTopK, 0, "l", 50},
          AggSpec{AggOp::SetUnion, 0, "l",
                  1.0 + static_cast<double>(TypeId::Int64)},
          AggSpec{AggOp::Sample, 0, "l", 50}}) {
        INFO("op " << static_cast<int>(spec.op));
        for (const std::uint64_t limit : {60, 100}) {
            const AggStatePtr st = fold(spec);
            agg_size_probe().list_column = limit;
            const auto out = agg_finalize(*st, "k");
            agg_size_probe().list_column = 0;
            CHECK(out.has_value() == (limit == 100));
            if (out) CHECK(out->num_rows() == 2);
        }
    }
}
#endif
