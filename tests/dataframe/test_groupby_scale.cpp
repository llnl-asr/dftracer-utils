// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <random>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// The library folds a frame in morsels of this many rows (AGG_GRAIN in
// agg/group.cpp). The by-key and batched drivers take more than four morsels,
// the partitioned driver more than sixteen. The cases that reach it use
// PACKED_ROWS and the rest stop a sixteenth of a morsel past four.
constexpr std::int64_t MORSEL = std::int64_t{1} << 16;
// Not scaled down under Valgrind. Each is the smallest size that crosses its
// driver's threshold, so a smaller input would test another path.
constexpr std::int64_t ROWS = 4 * MORSEL + MORSEL / 16;
constexpr std::int64_t PACKED_ROWS = 17 * MORSEL;
// Eight rows per group, so nearly every row opens or extends a small group.
constexpr std::int64_t ROWS_PER_GROUP = 8;
// Repeats of one group-by that must give the same bits, to look for a race.
// Valgrind does not check scheduling, so it runs two. A coverage build reaches
// the same lines with two and runs the kernels many times slower.
#if defined(DFTRACER_UTILS_COVERAGE_BUILD)
const int REPEATS =
    static_cast<int>(DFTRACER_UTILS_VALGRIND_SCALE_MIN(2, 10, 2));
#else
const int REPEATS =
    static_cast<int>(DFTRACER_UTILS_VALGRIND_SCALE_MIN(4, 10, 2));
#endif

// Value columns, by index in `values`.
enum : std::int32_t { X = 0, Y = 1, S = 2, U = 3 };

struct Input {
    std::int64_t rows;
    std::int64_t groups;
    dstd::Vector<dstd::String> key_text;
    dstd::Vector<dstd::StringView> key_views;
    dstd::Vector<std::uint8_t> key_valid;
    dstd::Vector<std::int64_t> time;
    dstd::Vector<std::int64_t> bigkey;
    dstd::Vector<double> x, u;
    dstd::Vector<std::uint8_t> x_valid;
    dstd::Vector<std::int64_t> y;
    dstd::Vector<dstd::String> sval;
    dstd::Vector<dstd::StringView> sval_views;
    dstd::Vector<dstd::String> short_text;
    dstd::Vector<dstd::StringView> short_views;
    Series skey, nkey, tkey, bkey, xs, ys, ss, us, shortkey;

    // A string key longer than 16 bytes (the packed driver's limit) once with
    // no nulls (skey) and once with nulls (nkey), a short string key, a small
    // integer key, and four value columns: a float with nulls, an integer, a
    // string, and a float no two rows share (for ArgMax).
    explicit Input(std::int64_t row_count)
        : rows(row_count), groups(row_count / ROWS_PER_GROUP) {
        std::mt19937_64 rng(7);
        const std::int64_t procs = groups / 10;
        key_text.resize(rows);
        short_text.resize(rows);
        time.resize(rows);
        bigkey.resize(rows);
        x.resize(rows);
        u.resize(rows);
        y.resize(rows);
        sval.resize(rows);
        x_valid.assign(static_cast<std::size_t>((rows + 7) / 8), 0);
        key_valid.assign(static_cast<std::size_t>((rows + 7) / 8), 0);
        for (std::int64_t i = 0; i < rows; ++i) {
            const auto p = static_cast<std::int64_t>(rng() % procs);
            key_text[i] = dstd::fmt<"app#host#{}#{}">(p, p);
            short_text[i] = dstd::fmt<"k{}">((i * 7919) % groups);
            time[i] = static_cast<std::int64_t>(rng() % 10);
            bigkey[i] = static_cast<std::int64_t>(rng() % groups) * 1000003;
            x[i] = static_cast<double>(rng() % 100000) / 7.0;
            if (rng() % 20 != 0)
                x_valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
            u[i] = static_cast<double>(i);
            y[i] = static_cast<std::int64_t>(rng() % 1000) - 500;
            sval[i] = dstd::fmt<"v{}">(rng() % 50);
            if (rng() % 20 != 0)
                key_valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        }
        for (const auto& s : key_text) key_views.push_back(s);
        for (const auto& s : short_text) short_views.push_back(s);
        for (const auto& s : sval) sval_views.push_back(s);
        skey = Series::strings(dstd::Span<const dstd::StringView>(key_views));
        nkey = Series::strings(dstd::Span<const dstd::StringView>(key_views),
                               key_valid.data());
        shortkey =
            Series::strings(dstd::Span<const dstd::StringView>(short_views));
        tkey = Series::flat(TypeId::Int64, time.data(), rows);
        bkey = Series::flat(TypeId::Int64, bigkey.data(), rows);
        xs = Series::flat_f64(x.data(), rows, x_valid.data());
        ys = Series::flat_i64(y.data(), rows);
        ss = Series::strings(dstd::Span<const dstd::StringView>(sval_views));
        us = Series::flat_f64(u.data(), rows);
    }

    dstd::Vector<const Series*> values() const { return {&xs, &ys, &ss, &us}; }
};

// Built once for the binary. A case reads them and changes nothing.
const Input& input() {
    static const Input in(ROWS);
    return in;
}

const Input& packed_input() {
    static const Input in(PACKED_ROWS);
    return in;
}

// The aggregates every many-group driver takes. arg_max is not here: its
// result depends on the order rows reach a group, and the driver that streams
// blocks refuses it (specs_with_arg_max).
dstd::Vector<AggSpec> specs() {
    auto s = [](AggOp op, std::int32_t col, dstd::StringView out,
                double param = 0.0, std::int32_t by = -1) {
        AggSpec sp;
        sp.op = op;
        sp.value_col = col;
        sp.out = out;
        sp.param = param;
        sp.by_col = by;
        return sp;
    };
    return {s(AggOp::Count, -1, "n"),
            s(AggOp::CountValid, X, "nx"),
            s(AggOp::Sum, X, "sum_x"),
            s(AggOp::Mean, X, "mean_x"),
            s(AggOp::Var, X, "var_x"),
            s(AggOp::Std, X, "std_x"),
            s(AggOp::Min, X, "min_x"),
            s(AggOp::Max, X, "max_x"),
            s(AggOp::First, X, "first_x"),
            s(AggOp::Last, X, "last_x"),
            s(AggOp::SumSq, X, "sq_x"),
            s(AggOp::Pct, X, "p50_x", 0.5),
            s(AggOp::Sum, Y, "sum_y"),
            s(AggOp::Min, Y, "min_y"),
            s(AggOp::Max, Y, "max_y"),
            s(AggOp::SetUnion, S, "set_s"),
            s(AggOp::Distinct, S, "distinct_s", 1024.0)};
}

dstd::Vector<AggSpec> specs_with_arg_max() {
    dstd::Vector<AggSpec> all = specs();
    AggSpec sp;
    sp.op = AggOp::ArgMax;
    sp.value_col = X;
    sp.out = "argmax_x";
    sp.by_col = U;
    all.push_back(sp);
    return all;
}

// A single-threaded fold of the whole frame: the reference every driver must
// equal.
DataFrame reference(dstd::Span<const Series* const> keys, const Input& in,
                    dstd::Span<const dstd::String> key_names,
                    dstd::Vector<AggSpec> with = specs()) {
    dataframe::AggStatePtr st = dataframe::agg_new(std::move(with));
    dftu_utils_test::ok(dataframe::agg_accumulate(*st, keys, in.values()));
    return dataframe::agg_finalize(*st, key_names);
}

// Every column equal to the fold (floats to 1e-9 relative, the order of float
// additions may differ), except the names in `skip`. The quantile sketch
// (p50_x) is skipped by the many-group cases: its 128 collapsing bins make a
// sketch built from rows in another order differ from the fold in the tail
// bins.
void expect_equal(const DataFrame& a, const DataFrame& b,
                  dstd::Span<const dstd::String> skip = {}) {
    REQUIRE(a.num_rows() == b.num_rows());
    REQUIRE(a.columns.size() == b.columns.size());
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        if (std::find(skip.begin(), skip.end(), a.names[c]) != skip.end())
            continue;
        const Series& p = a.columns[c];
        const Series& q = b.columns[c];
        INFO("column " << a.names[c]);
        REQUIRE(p.type() == q.type());
        std::int64_t bad = 0;
        for (std::int64_t i = 0; i < p.length() && bad < 3; ++i) {
            if (p.is_null(i) != q.is_null(i)) {
                ++bad;
                continue;
            }
            if (p.is_null(i)) continue;
            switch (p.type()) {
                case TypeId::Float64: {
                    const double u = p.data<double>()[i],
                                 v = q.data<double>()[i];
                    const double tol =
                        1e-9 * std::max({1.0, std::fabs(u), std::fabs(v)});
                    if (!(std::fabs(u - v) <= tol ||
                          (std::isnan(u) && std::isnan(v))))
                        ++bad;
                    break;
                }
                case TypeId::Int64:
                    if (p.data<std::int64_t>()[i] != q.data<std::int64_t>()[i])
                        ++bad;
                    break;
                case TypeId::Uint64:
                    if (p.data<std::uint64_t>()[i] !=
                        q.data<std::uint64_t>()[i])
                        ++bad;
                    break;
                case TypeId::Int32:
                    if (p.data<std::int32_t>()[i] != q.data<std::int32_t>()[i])
                        ++bad;
                    break;
                case TypeId::String:
                    if (p.string_at(i) != q.string_at(i)) ++bad;
                    break;
                default:
                    FAIL("unexpected output type in " << a.names[c]);
            }
        }
        CHECK(bad == 0);
    }
}

// group_agg over `keys` equals the one-thread fold, but for the quantile
// sketch (see expect_equal). Returns the grouped frame.
DataFrame group_equals_fold(const Input& in,
                            dstd::Span<const Series* const> keys,
                            dstd::Vector<dstd::String> key_names,
                            dstd::Vector<AggSpec> with = specs()) {
    DataFrame got = dftu_utils_test::ok(
        dataframe::group_agg(keys, in.values(), with, key_names));
    expect_equal(got, reference(keys, in, key_names, with),
                 dftu_utils_test::span_of<dstd::String>({"p50_x"}));
    return got;
}

// Bits, not tolerances: every output column of two frames identical, the float
// sums and the sketch included.
bool bit_equal(const DataFrame& a, const DataFrame& b, dstd::String* why) {
    if (a.num_rows() != b.num_rows() || a.columns.size() != b.columns.size()) {
        *why = "shape";
        return false;
    }
    for (std::size_t c = 0; c < a.columns.size(); ++c) {
        const Series& p = a.columns[c];
        const Series& q = b.columns[c];
        if (p.type() != q.type()) {
            *why = dstd::fmt<"{} type">(a.names[c]);
            return false;
        }
        for (std::int64_t i = 0; i < p.length(); ++i) {
            if (p.is_null(i) != q.is_null(i)) {
                *why = dstd::fmt<"{} validity at {}">(a.names[c], i);
                return false;
            }
            if (p.is_null(i)) continue;
            bool same = true;
            switch (p.type()) {
                case TypeId::Float64:
                    same = std::memcmp(&p.data<double>()[i],
                                       &q.data<double>()[i], 8) == 0;
                    break;
                case TypeId::Int64:
                case TypeId::Uint64:
                    same =
                        p.data<std::int64_t>()[i] == q.data<std::int64_t>()[i];
                    break;
                case TypeId::Int32:
                    same =
                        p.data<std::int32_t>()[i] == q.data<std::int32_t>()[i];
                    break;
                case TypeId::String:
                    same = p.string_at(i) == q.string_at(i);
                    break;
                default:
                    break;
            }
            if (!same) {
                *why = dstd::fmt<"{} at row {}">(a.names[c], i);
                return false;
            }
        }
    }
    return true;
}

// The same group-by REPEATS times on the thread pool and once serial: the bits
// must not change with the scheduling or with the number of threads.
void expect_deterministic(dstd::Span<const Series* const> keys, const Input& in,
                          dstd::Span<const AggSpec> with,
                          dstd::Span<const dstd::String> names) {
    const DataFrame first = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    dstd::String why;
    for (int run = 0; run < REPEATS; ++run) {
        const DataFrame again = dftu_utils_test::ok(dataframe::group_agg(
            keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
            names));
        INFO("run " << run << ": " << why);
        REQUIRE(bit_equal(first, again, &why));
    }
    dataframe::set_parallel_backend(nullptr, nullptr);  // serial
    const DataFrame serial = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    dataframe::install_runtime_parallel_backend();
    INFO("serial: " << why);
    REQUIRE(bit_equal(first, serial, &why));
}

struct Backend {
    Backend() { dataframe::install_runtime_parallel_backend(); }
} backend;

}  // namespace

TEST_CASE("many groups on a long string key equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.skey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"proc", "t"});
    REQUIRE(dataframe::parallel_backend_installed());
    CHECK(got.num_rows() > in.groups * 2 / 3);
}

TEST_CASE("many groups on an integer key equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.bkey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"big", "t"});
    CHECK(got.num_rows() > in.groups * 2 / 3);
}

TEST_CASE("null keys form one group and equal the one-thread fold") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.nkey, &in.tkey};
    DataFrame got = group_equals_fold(in, keys, {"proc", "t"});
    // the null string key is one group per time bucket, not one per partition
    std::int64_t nulls = 0;
    for (std::int64_t i = 0; i < got.columns[0].length(); ++i)
        nulls += got.columns[0].is_null(i);
    CHECK(nulls <= 10);
}

TEST_CASE("a float key keeps the existing path and still equals the fold") {
    const Input& in = input();
    dstd::Vector<double> fk(in.rows);
    for (std::int64_t i = 0; i < in.rows; ++i)
        fk[i] = static_cast<double>(i % (in.groups / 3)) * 0.25;
    Series fkey = Series::flat_f64(fk.data(), in.rows);
    const dstd::Vector<const Series*> keys{&fkey};
    DataFrame got = group_equals_fold(in, keys, {"f"});
    // The quantile sketch is left out: its 128 collapsing bins make a merge of
    // per-thread partial sketches differ from one sketch run to run (a
    // separate, existing limitation).
}

TEST_CASE("arg_max over many groups equals the fold, the first row on a tie") {
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.skey, &in.tkey};
    // The sketch quantile is left out for the reason given above.
    group_equals_fold(in, keys, {"proc", "t"}, specs_with_arg_max());
}

TEST_CASE("many groups give the same bits on every run and thread count") {
    const Input& in = input();
    SUBCASE("long string key") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.nkey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}));
    }
    SUBCASE("integer key") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.bkey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"big", "t"}));
    }
    SUBCASE("short string key, float sums") {
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.shortkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"k"}));
    }
    SUBCASE("short string key, order-free aggregates (the packed driver)") {
        const Input& big = packed_input();
        dstd::Vector<AggSpec> sp;
        for (const AggSpec& a : specs())
            if (a.op == AggOp::Count || a.op == AggOp::Min ||
                a.op == AggOp::Max || (a.op == AggOp::Sum && a.value_col == Y))
                sp.push_back(a);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&big.shortkey}), big, sp,
            dftu_utils_test::span_of<dstd::String>({"k"}));
    }
}

TEST_CASE("few groups give the same bits on every run and thread count") {
    const Input& in = input();
    expect_deterministic(dftu_utils_test::span_of<const Series*>({&in.tkey}),
                         in, specs(),
                         dftu_utils_test::span_of<dstd::String>({"t"}));
}

TEST_CASE("a few thousand groups over a long frame keep their bits") {
    // Past 4 * AGG_GRAIN rows, the fixed lanes take up to LANE_CAP_GROUPS
    // estimated groups: the bits hold on every run and thread count, and
    // the values equal the one-thread fold.
    const Input& in = input();
    dstd::Vector<std::int64_t> mid(static_cast<std::size_t>(in.rows));
    for (std::int64_t i = 0; i < in.rows; ++i)
        mid[static_cast<std::size_t>(i)] = (i * 7919) % 5000;
    const Series key = Series::flat_i64(mid.data(), in.rows);
    const dstd::Vector<const Series*> keys{&key};
    DataFrame got = group_equals_fold(in, keys, {"mid"});
    CHECK(got.num_rows() == 5000);
    expect_deterministic(dftu_utils_test::span_of<const Series*>({&key}), in,
                         specs(),
                         dftu_utils_test::span_of<dstd::String>({"mid"}));
}

namespace {

// The aggregates the fixed lanes take: counts, sums, means, minima and maxima
// of the float and the integer column.
dstd::Vector<AggSpec> lane_specs() {
    dstd::Vector<AggSpec> out;
    for (const AggSpec& a : specs()) {
        switch (a.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Sum:
            case AggOp::Mean:
            case AggOp::Min:
            case AggOp::Max:
                // A float sum or mean adds in row order, off the lanes.
                if ((a.op == AggOp::Sum || a.op == AggOp::Mean) &&
                    a.value_col == X)
                    break;
                if (a.value_col < 0 || a.value_col == X || a.value_col == Y)
                    out.push_back(a);
                break;
            default:
                break;
        }
    }
    return out;
}

// Integer keys with few groups: one of a small range, one whose range grows
// along the rows (so a lane widens its table as it goes), the first as Int32,
// one of two values, one of values far apart and the pair key with nulls.
struct LaneKeys {
    dstd::Vector<std::int64_t> small, grow, pair, far, step;
    dstd::Vector<dstd::String> long_text;
    dstd::Vector<dstd::StringView> long_views;
    dstd::Vector<std::int32_t> small32;
    dstd::Vector<std::uint8_t> valid;
    Series ks, kg, kp, k32, kf, kn, kstep, klong;
    explicit LaneKeys(std::int64_t rows) {
        std::mt19937_64 rng(11);
        const auto n = static_cast<std::size_t>(rows);
        small.resize(n);
        grow.resize(n);
        pair.resize(n);
        far.resize(n);
        step.resize(n);
        long_text.resize(n);
        small32.resize(n);
        valid.assign((n + 7) / 8, 0);
        for (std::size_t i = 0; i < n; ++i) {
            small[i] = static_cast<std::int64_t>(rng() % 200) - 100;
            small32[i] = static_cast<std::int32_t>(small[i]);
            grow[i] = static_cast<std::int64_t>(i) / (rows / 10) * 3;
            pair[i] = static_cast<std::int64_t>(rng() % 2) - 7;
            far[i] = static_cast<std::int64_t>(rng() % 100) * 1000003 - 5;
            step[i] = static_cast<std::int64_t>(i) / (rows / 27) * 1000003;
            long_text[i] =
                dstd::fmt<"a_rather_long_function_name_{}">(rng() % 20);
            if (rng() % 9 != 0)
                valid[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
        }
        ks = Series::flat_i64(small.data(), rows);
        kg = Series::flat_i64(grow.data(), rows);
        kp = Series::flat_i64(pair.data(), rows);
        k32 = Series::flat(TypeId::Int32, small32.data(), rows);
        kf = Series::flat_i64(far.data(), rows);
        kn = Series::flat_i64(pair.data(), rows, valid.data());
        kstep = Series::flat_i64(step.data(), rows);
        for (const dstd::String& t : long_text) long_views.push_back(t);
        klong = Series::strings(dstd::Span<const dstd::StringView>(long_views));
    }
};

}  // namespace

TEST_CASE("few groups fold in fixed lanes by key value or by row id") {
    const Input& in = input();
    const LaneKeys lk(in.rows);
    const dstd::Vector<AggSpec> with = lane_specs();
    REQUIRE(with.size() >= 6);
    SUBCASE("integer keys, numbered from their values") {
        const std::uint64_t before =
            dataframe::agg_lane_folds(LaneRoute::Value);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}),
            {"s", "g"}, with);
        group_equals_fold(
            in,
            dftu_utils_test::span_of<const Series*>({&lk.k32, &lk.kg, &lk.kp}),
            {"s", "g", "p"}, with);
        group_equals_fold(in,
                          dftu_utils_test::span_of<const Series*>({&in.tkey}),
                          {"t"}, with);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Value) == before + 3);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.k32, &lk.kg, &lk.kp}),
            in, with, dftu_utils_test::span_of<dstd::String>({"s", "g", "p"}));
    }
    SUBCASE("text keys and far-apart integers, hashed in each lane") {
        const std::uint64_t before = dataframe::agg_lane_folds(LaneRoute::Hash);
        group_equals_fold(in, dftu_utils_test::span_of<const Series*>({&in.ss}),
                          {"v"}, with);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&in.ss, &in.tkey}),
            {"v", "t"}, with);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.kf, &in.ss}),
            {"f", "v"}, with);
        // A key far apart that takes new values along the rows: a lane's
        // radix grows past its first block and its cells move.
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.kstep, &in.ss}),
            {"st", "v"}, with);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Hash) == before + 4);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.kstep, &in.ss}), in,
            with, dftu_utils_test::span_of<dstd::String>({"st", "v"}));
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&in.ss, &in.tkey}), in,
            with, dftu_utils_test::span_of<dstd::String>({"v", "t"}));
    }
    SUBCASE("a key with nulls or long text, numbered by row ids") {
        const std::uint64_t before = dataframe::agg_lane_folds(LaneRoute::Ids);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.kn, &in.ss}),
            {"kn", "kv"}, with);
        // Text past 16 bytes leaves the dictionaries for the row ids.
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.klong, &lk.ks}),
            {"lt", "s"}, with);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Ids) == before + 2);
        // A float sum keeps pandas' row order, so the lanes leave it.
        const std::uint64_t value = dataframe::agg_lane_folds(LaneRoute::Value);
        dstd::Vector<AggSpec> float_sum = with;
        AggSpec sx;
        sx.op = AggOp::Sum;
        sx.value_col = X;
        sx.out = "sum_x";
        float_sum.push_back(sx);
        group_equals_fold(
            in, dftu_utils_test::span_of<const Series*>({&lk.ks, &lk.kg}),
            {"s", "g"}, float_sum);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Value) == value);
        expect_deterministic(
            dftu_utils_test::span_of<const Series*>({&lk.kn, &in.ss}), in, with,
            dftu_utils_test::span_of<dstd::String>({"kn", "kv"}));
    }
    SUBCASE("tumbling time windows fold by window number") {
        // Window starts far apart; their numbers are dense from 0.
        dstd::Vector<std::int64_t> ts(static_cast<std::size_t>(in.rows));
        for (std::size_t i = 0; i < ts.size(); ++i)
            ts[i] = 1'000'003 + static_cast<std::int64_t>(i) * 3;
        DataFrame df;
        df.names.push_back(dstd::SharedString{"ts"});
        df.columns.push_back(Series::flat_i64(ts.data(), in.rows));
        const std::uint64_t before =
            dataframe::agg_lane_folds(LaneRoute::Value);
        const dstd::Vector<GroupAgg> aggs = {GroupAgg{Agg::Count, "ts", "n"}};
        const DataFrame out = dftu_utils_test::ok(df.group_by_dynamic(
            "ts", 1000, 0, dstd::Span<const GroupAgg>(aggs.data(), 1)));
        CHECK(dataframe::agg_lane_folds(LaneRoute::Value) == before + 1);
        const std::int64_t windows = out.columns[0].length();
        REQUIRE(windows > 1);
        const std::int64_t* starts = out.columns[0].data<std::int64_t>();
        CHECK(starts[0] == 1'000'000);
        CHECK(starts[windows - 1] - starts[0] == (windows - 1) * 1000);
    }
    SUBCASE("many groups stay with the drivers") {
        const std::uint64_t value = dataframe::agg_lane_folds(LaneRoute::Value);
        const std::uint64_t hash = dataframe::agg_lane_folds(LaneRoute::Hash);
        const std::uint64_t ids = dataframe::agg_lane_folds(LaneRoute::Ids);
        group_equals_fold(in,
                          dftu_utils_test::span_of<const Series*>({&in.bkey}),
                          {"b"}, with);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Value) == value);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Hash) == hash);
        CHECK(dataframe::agg_lane_folds(LaneRoute::Ids) == ids);
    }
}

TEST_CASE("the group-by of many groups equals the serial one-pass sum") {
    // A sum in row order per group is what the serial fold computes; the
    // by-key driver keeps that order, so its sums are the fold's bits.
    const Input& in = input();
    const dstd::Vector<const Series*> keys{&in.bkey};
    DataFrame got = dftu_utils_test::ok(
        dataframe::group_agg(keys, in.values(), specs(),
                             dftu_utils_test::span_of<dstd::String>({"big"})));
    DataFrame ref =
        reference(keys, in, dftu_utils_test::span_of<dstd::String>({"big"}));
    dstd::String why;
    // Only the columns whose bits do not depend on how partials merge.
    const dstd::Vector<dstd::String> same{"n",     "nx",      "sum_y",
                                          "min_x", "max_x",   "min_y",
                                          "max_y", "first_x", "last_x"};
    for (const dstd::String& name : same) {
        std::size_t c = 0;
        while (got.names[c] != name) ++c;
        DataFrame a, b;
        a.names = dstd::make_shared_strings({got.names[0], name});
        a.columns.push_back(got.columns[0].share());
        a.columns.push_back(got.columns[c].share());
        b.names = dstd::make_shared_strings({ref.names[0], name});
        b.columns.push_back(ref.columns[0].share());
        b.columns.push_back(ref.columns[c].share());
        INFO(name << ": " << why);
        CHECK(bit_equal(a, b, &why));
    }
}

namespace {

// The aggregates the in-place finalize writes: light cells over a float with
// nulls and an integer, the row count and the count of present values.
dstd::Vector<AggSpec> light_specs() {
    dstd::Vector<AggSpec> out;
    for (const AggSpec& a : specs()) {
        switch (a.op) {
            case AggOp::Count:
            case AggOp::CountValid:
            case AggOp::Sum:
            case AggOp::Mean:
            case AggOp::Var:
            case AggOp::Std:
            case AggOp::Min:
            case AggOp::Max:
                if (a.value_col == X || a.value_col == Y || a.value_col < 0)
                    out.push_back(a);
                break;
            default:
                break;
        }
    }
    return out;
}

// The group-by once in place and once with the stitch path forced (the test
// switch), bit for bit: values, null masks, key columns, group order.
void expect_in_place_equals_stitch(dstd::Span<const Series* const> keys,
                                   const Input& in,
                                   dstd::Span<const AggSpec> with,
                                   dstd::Span<const dstd::String> names,
                                   bool in_place) {
    const std::uint64_t before = dataframe::agg_in_place_finalizes();
    const DataFrame got = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    CHECK((dataframe::agg_in_place_finalizes() > before) == in_place);
    REQUIRE(setenv("DFTRACER_UTILS_GROUPBY_STITCH", "1", 1) == 0);
    const std::uint64_t mid = dataframe::agg_in_place_finalizes();
    const DataFrame ref = dftu_utils_test::ok(dataframe::group_agg(
        keys, in.values(), dstd::Vector<AggSpec>(with.begin(), with.end()),
        names));
    unsetenv("DFTRACER_UTILS_GROUPBY_STITCH");
    CHECK(dataframe::agg_in_place_finalizes() == mid);
    CHECK(got.num_rows() > 1000);
    dstd::String why;
    INFO(why);
    REQUIRE(bit_equal(got, ref, &why));
    REQUIRE(got.names == ref.names);
    for (std::size_t c = 0; c < got.columns.size(); ++c)
        CHECK(got.columns[c].null_count() == ref.columns[c].null_count());
}

}  // namespace

TEST_CASE("the in-place finalize writes the bits of the stitch path") {
    const Input& in = input();
    SUBCASE("long string key and an integer key") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            light_specs(),
            dftu_utils_test::span_of<dstd::String>({"proc", "t"}), true);
    }
    SUBCASE("integer keys") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.bkey, &in.tkey}), in,
            light_specs(), dftu_utils_test::span_of<dstd::String>({"big", "t"}),
            true);
    }
    SUBCASE("a single long string key") {
        // More groups than the lanes take, so the by-key driver runs.
        dstd::Vector<dstd::String> text(static_cast<std::size_t>(in.rows));
        dstd::Vector<dstd::StringView> views(text.size());
        for (std::int64_t i = 0; i < in.rows; ++i) {
            const auto at = static_cast<std::size_t>(i);
            text[at] =
                dstd::fmt<"app#host#{}#{}">(i % in.groups, i % in.groups);
            views[at] = text[at];
        }
        const Series wide =
            Series::strings(dstd::Span<const dstd::StringView>(views));
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&wide}), in, light_specs(),
            dftu_utils_test::span_of<dstd::String>({"proc"}), true);
    }
    SUBCASE("every aggregate, text and list columns included, falls back") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}),
            false);
    }
    SUBCASE("arg_max is order-dependent state and falls back") {
        expect_in_place_equals_stitch(
            dftu_utils_test::span_of<const Series*>({&in.skey, &in.tkey}), in,
            specs_with_arg_max(),
            dftu_utils_test::span_of<dstd::String>({"proc", "t"}), false);
    }
}

TEST_CASE(
    "the in-place finalize keeps the null key groups and the null cells") {
    const Input& in = input();
    expect_in_place_equals_stitch(
        dftu_utils_test::span_of<const Series*>({&in.nkey, &in.tkey}), in,
        light_specs(), dftu_utils_test::span_of<dstd::String>({"proc", "t"}),
        true);
}

TEST_CASE("the in-place finalize handles the packed driver's short keys") {
    const Input& in = packed_input();
    dstd::Vector<AggSpec> order_free;  // count, min, max, an integer sum
    for (const AggSpec& a : specs())
        if (a.op == AggOp::Count || a.op == AggOp::Min || a.op == AggOp::Max ||
            (a.op == AggOp::Sum && a.value_col == Y))
            order_free.push_back(a);
    expect_in_place_equals_stitch(
        dftu_utils_test::span_of<const Series*>({&in.shortkey}), in, order_free,
        dftu_utils_test::span_of<dstd::String>({"k"}), true);
}
