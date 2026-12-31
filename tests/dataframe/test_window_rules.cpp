// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/frame_values.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/frame_ops.h>
#include <dftracer/utils/dataframe/internal/native_transform.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

// Every sum, mean, extreme, variance, running and fill function against a
// reference that makes each row from the rows of its frame alone.

namespace {

constexpr double NAN_VALUE = std::numeric_limits<double>::quiet_NaN();
constexpr double INF = std::numeric_limits<double>::infinity();
constexpr double LARGEST = std::numeric_limits<double>::max();
constexpr std::int64_t ALL = WINDOW_UNBOUNDED;
// The reference adds doubles at this scale, so it cannot overflow.
constexpr double DOWN = 0x1p-64;

using Int = dstd::int128_t;

enum class Of { Real, Signed, Natural };
constexpr Of EACH_TYPE[] = {Of::Real, Of::Signed, Of::Natural};

struct Values {
    Of of = Of::Real;
    dstd::Vector<double> d;  // the values, or the integers as doubles
    dstd::Vector<Int> i;
    dstd::Vector<std::uint8_t> ok;

    TypeId type() const {
        return of == Of::Real     ? TypeId::Float64
               : of == Of::Signed ? TypeId::Int64
                                  : TypeId::Uint64;
    }
    Series series() const {
        dstd::Vector<std::uint64_t> bits(d.size());
        for (std::size_t r = 0; r < d.size(); ++r)
            bits[r] = of == Of::Real ? std::bit_cast<std::uint64_t>(d[r])
                                     : static_cast<std::uint64_t>(i[r]);
        return Series::flat(type(), bits.data(),
                            static_cast<std::int64_t>(bits.size()),
                            test_types::pack_bits(ok).data());
    }
};

Values random_values(std::mt19937_64& rng, Of of, std::size_t n) {
    const double special[] = {NAN_VALUE, INF,      -INF,   1e300,  -1e300,
                              1.7e308,   -1.7e308, 1e-300, 5e-324, 0.0,
                              -0.0,      -0.0,     0.0};
    constexpr std::int64_t MOST = std::numeric_limits<std::int64_t>::max();
    // One in `rare` values is a special one, one in `gaps` a null.
    const std::uint64_t rare = 2 + rng() % 9;
    const std::uint64_t gaps = 2 + rng() % 9;
    Values v;
    v.of = of;
    for (std::size_t r = 0; r < n; ++r) {
        const bool pick = rng() % rare == 0;
        const std::uint64_t x = rng();
        Int whole = static_cast<Int>(x % 9);
        double real = static_cast<double>(x % 9) * 0.1;
        if (of == Of::Signed) {
            whole -= 4;
            if (pick) whole += x % 2 ? Int{MOST} - 4 : 3 - Int{MOST};
        } else if (of == Of::Natural && pick) {
            whole += static_cast<Int>(std::uint64_t{1} << 63);
        }
        if (of == Of::Real && pick)
            real = special[x % (sizeof special / sizeof *special)];
        v.i.push_back(whole);
        v.d.push_back(of == Of::Real ? real : static_cast<double>(whole));
        v.ok.push_back(rng() % gaps != 0);
    }
    return v;
}

struct Answer {
    bool null = false;
    bool fits = true;     // an integer sum inside its type
    Int i = 0;
    double d = 0.0;
    double slack = 0.0;   // scaled as `d` is
    double scale = 1.0;   // `d` is the answer times this
    bool either = false;  // too near the largest double to tell
};

// A finite number at a scale, or infinite where it passes the largest double.
// A `mean` of finite values never does.
Answer near(double at_scale, double slack, double scale, bool mean) {
    Answer a;
    a.d = at_scale;
    a.slack = slack;
    a.scale = scale;
    const double top = LARGEST * scale;
    if (mean) return a;
    if (std::fabs(at_scale) - slack > top) {
        a.d = std::copysign(INF, at_scale);
        a.scale = 1.0;
    } else {
        a.either = std::fabs(at_scale) + slack >= top;
    }
    return a;
}

Answer number(double d) {
    Answer a;
    a.d = d;
    return a;
}

Answer spread_of(dstd::Span<const double> x, bool root) {
    double largest = 0.0;
    for (const double v : x) largest = std::max(largest, std::fabs(v));
    if (!std::isfinite(largest) ||
        std::any_of(x.begin(), x.end(), [](double v) { return std::isnan(v); }))
        return number(NAN_VALUE);
    if (std::all_of(x.begin(), x.end(), [&](double v) { return v == x[0]; }))
        return number(0.0);
    const auto n = static_cast<double>(x.size());
    double mean = 0.0;
    for (const double v : x) mean += v / largest / n;
    double squares = 0.0;
    for (const double v : x)
        squares += (v / largest - mean) * (v / largest - mean);
    const double var = squares / (n - 1.0);
    // The kernel keeps the sum of squares, which has to fit.
    const double size = std::log10(largest) * 2.0 + std::log10(squares + 1e-40);
    if (size > 309.0) return number(NAN_VALUE);
    Answer a;
    a.either = size > 307.0 || std::log10(largest) < -140.0;
    a.d = root ? std::sqrt(var) : var;
    a.slack = root ? 1e-9 * a.d + 1e-11 : 1e-9 * var + 1e-24;
    a.scale = root ? 1.0 / largest : 1.0 / largest / largest;
    return a;
}

// The answer of a frame function over the rows `at` of `v`.
Answer reference(WindowFunc func, const Values& v,
                 dstd::Span<const std::size_t> at, std::int64_t least) {
    dstd::Vector<double> x;
    dstd::Vector<Int> whole;
    for (const std::size_t r : at) {
        if (!v.ok[r]) continue;
        x.push_back(v.d[r]);
        whole.push_back(v.i[r]);
    }
    const bool spread =
        func == WindowFunc::FrameVar || func == WindowFunc::FrameStd;
    const auto n = static_cast<std::int64_t>(x.size());
    Answer a;
    a.null = n < std::max<std::int64_t>(least, spread ? 2 : 1);
    if (a.null) return a;
    if (spread) return spread_of(x, func == WindowFunc::FrameStd);

    const bool smallest = func == WindowFunc::FrameMin;
    if (smallest || func == WindowFunc::FrameMax) {
        a.i = smallest ? *std::min_element(whole.begin(), whole.end())
                       : *std::max_element(whole.begin(), whole.end());
        // A number is better than a NaN, and -0.0 is less than 0.0.
        a.d = NAN_VALUE;
        for (const double d : x) {
            if (std::isnan(d)) continue;
            const bool less =
                d < a.d || (d == a.d && std::signbit(d) && !std::signbit(a.d));
            const bool more =
                d > a.d || (d == a.d && !std::signbit(d) && std::signbit(a.d));
            if (std::isnan(a.d) || (smallest ? less : more)) a.d = d;
        }
        return a;
    }

    const bool mean = func == WindowFunc::FrameMean;
    if (v.of != Of::Real) {
        for (const Int w : whole) a.i += w;
        const Int low = v.of == Of::Signed
                            ? Int{std::numeric_limits<std::int64_t>::min()}
                            : Int{0};
        const Int high =
            v.of == Of::Signed
                ? Int{std::numeric_limits<std::int64_t>::max()}
                : static_cast<Int>(std::numeric_limits<std::uint64_t>::max());
        a.fits = mean || (a.i >= low && a.i <= high);
        a.d = static_cast<double>(a.i) / static_cast<double>(n);
        a.slack = std::fabs(a.d) * 4e-16;
        return a;
    }
    double sum = 0.0, all = 0.0, exact = 0.0;
    for (const double d : x) {
        exact += d * DOWN;
        all += std::fabs(d * DOWN);
    }
    if (!std::isfinite(exact)) return number(exact);
    // The rows are added from the largest down, so a sum that cancels keeps
    // the small ones.
    std::sort(x.begin(), x.end(),
              [](double l, double r) { return std::fabs(l) > std::fabs(r); });
    for (const double d : x) sum += d * DOWN;
    const double k = mean ? static_cast<double>(n) : 1.0;
    return near(sum / k, all / k * 1e-13 + 1e-320, DOWN, mean);
}

void check_cell(const Series& got, std::size_t row, const Answer& want) {
    const auto r = static_cast<std::int64_t>(row);
    CAPTURE(row);
    REQUIRE(got.is_null(r) == want.null);
    if (want.null) return;
    if (got.type() == TypeId::Int64) {
        CHECK(Int{got.data<std::int64_t>()[r]} == want.i);
        return;
    }
    if (got.type() == TypeId::Uint64) {
        CHECK(static_cast<Int>(got.data<std::uint64_t>()[r]) == want.i);
        return;
    }
    REQUIRE(got.type() == TypeId::Float64);
    const double d = got.data<double>()[r];
    CAPTURE(d);
    CAPTURE(want.d);
    CAPTURE(want.scale);
    if (want.either) return;
    if (std::isnan(want.d)) {
        CHECK(std::isnan(d));
    } else if (want.slack == 0.0 || std::isinf(want.d)) {
        CHECK(std::bit_cast<std::uint64_t>(d) ==
              std::bit_cast<std::uint64_t>(want.d));
    } else {
        CHECK(std::fabs(d * want.scale - want.d) <= want.slack);
    }
}

// Partitions of a few rows each, in the order of the window: `p` and then `o`,
// a key with ties and, at the end of a partition, rows with no value.
struct Rows {
    dstd::Vector<std::int64_t> p;
    dstd::Vector<double> o;
    dstd::Vector<std::uint8_t> o_ok;
    dstd::Vector<std::size_t> first, end;  // the partition of each row

    bool missing(std::size_t r) const { return !o_ok[r] || std::isnan(o[r]); }
};

Rows random_rows(std::mt19937_64& rng) {
    Rows t;
    const std::size_t parts = 1 + rng() % 6;
    for (std::size_t k = 0; k < parts; ++k) {
        const std::size_t begin = t.p.size();
        const std::size_t size = 1 + rng() % (rng() % 4 == 0 ? 60 : 9);
        const std::size_t with_order =
            rng() % 3 == 0 ? rng() % (size + 1) : size;
        double o = 0.0;
        for (std::size_t r = 0; r < size; ++r) {
            o += static_cast<double>(rng() % 3) * 0.5;
            const bool null = r >= with_order;
            t.p.push_back(static_cast<std::int64_t>(k));
            t.o.push_back(null && rng() % 2 ? NAN_VALUE : o);
            t.o_ok.push_back(!null);
            t.first.push_back(begin);
            t.end.push_back(begin + size);
        }
    }
    return t;
}

dstd::Vector<std::size_t> frame_rows(const Rows& t, std::size_t r,
                                     std::int64_t before, std::int64_t after,
                                     bool range) {
    dstd::Vector<std::size_t> out;
    for (std::size_t k = t.first[r]; k < t.end[r]; ++k) {
        bool in = true;
        if (!range) {
            const auto at =
                static_cast<std::int64_t>(k) - static_cast<std::int64_t>(r);
            in = (before == ALL || at >= -before) &&
                 (after == ALL || at <= after);
        } else if (t.missing(r) || t.missing(k)) {
            in = t.missing(r) && t.missing(k);
        } else {
            in =
                (before == ALL ||
                 t.o[k] >= t.o[r] - static_cast<double>(before)) &&
                (after == ALL || t.o[k] <= t.o[r] + static_cast<double>(after));
        }
        if (in) out.push_back(k);
    }
    return out;
}

DataFrame to_frame(const Rows& t, const Values& v) {
    const auto n = static_cast<std::int64_t>(t.p.size());
    return test_types::frame(
        {"p", "o", "v"}, Series::flat_i64(t.p.data(), n),
        Series::flat_f64(t.o.data(), n, test_types::pack_bits(t.o_ok).data()),
        v.series());
}

dstd::Result<DataFrame> window_of(const DataFrame& in, const WindowColumn& w,
                                  bool range) {
    // The rows are in order. A RANGE frame reads the key, a ROWS frame none.
    const dstd::Vector<dstd::String> part{"p"};
    dstd::Vector<dstd::String> order;
    if (range) order.emplace_back("o");
    return dataframe::window(in, part, order, {&w, 1});
}

WindowColumn column_of(WindowFunc func) {
    WindowColumn w{};
    w.func = func;
    w.set_value("v");
    w.out = "out";
    return w;
}

constexpr WindowFunc FRAMES[] = {WindowFunc::FrameSum, WindowFunc::FrameMean,
                                 WindowFunc::FrameMin, WindowFunc::FrameMax,
                                 WindowFunc::FrameVar, WindowFunc::FrameStd};

struct Bounds {
    std::int64_t before, after;
};
constexpr Bounds BOUNDS[] = {{0, 0},   {1, 0},    {4, 0},   {0, 2},
                             {2, 3},   {ALL, 0},  {ALL, 2}, {0, ALL},
                             {3, ALL}, {ALL, ALL}};

}  // namespace

TEST_CASE("window rules - a frame answers from its own rows alone") {
    for (const Of of : EACH_TYPE)
        for (std::uint64_t seed = 0; seed < 60; ++seed) {
            std::mt19937_64 rng(seed);
            const Rows t = random_rows(rng);
            const Values v = random_values(rng, of, t.p.size());
            const DataFrame in = to_frame(t, v);
            CAPTURE(static_cast<int>(of));
            CAPTURE(seed);
            for (const WindowFunc func : FRAMES)
                for (const Bounds& b : BOUNDS)
                    for (const bool range : {false, true}) {
                        CAPTURE(static_cast<int>(func));
                        CAPTURE(b.before);
                        CAPTURE(b.after);
                        CAPTURE(range);
                        const std::int64_t least = seed % 3 == 0 ? 3 : 0;
                        dstd::Vector<Answer> want;
                        bool fits = true;
                        for (std::size_t r = 0; r < t.p.size(); ++r) {
                            want.push_back(reference(
                                func, v,
                                frame_rows(t, r, b.before, b.after, range),
                                least));
                            fits = fits && want.back().fits;
                        }
                        WindowColumn w = column_of(func);
                        w.params.frame = {least, b.before, b.after,
                                          range ? WindowFrameMode::Range
                                                : WindowFrameMode::Rows,
                                          0.0};
                        const auto out = window_of(in, w, range);
                        REQUIRE(out.has_value() == fits);
                        if (!fits) continue;
                        const Series col = out->columns.back().materialize();
                        for (std::size_t r = 0; r < want.size(); ++r)
                            check_cell(col, r, want[r]);
                    }
        }
}

TEST_CASE("window rules - a running sum is a null before the first value") {
    for (const Of of : EACH_TYPE)
        for (std::uint64_t seed = 0; seed < 200; ++seed) {
            std::mt19937_64 rng(seed);
            const Rows t = random_rows(rng);
            const Values v = random_values(rng, of, t.p.size());
            const DataFrame in = to_frame(t, v);
            CAPTURE(static_cast<int>(of));
            CAPTURE(seed);
            for (const auto& [func, same] :
                 {dstd::Pair<WindowFunc, WindowFunc>{WindowFunc::RunningSum,
                                                     WindowFunc::FrameSum},
                  dstd::Pair<WindowFunc, WindowFunc>{WindowFunc::RunningMin,
                                                     WindowFunc::FrameMin},
                  dstd::Pair<WindowFunc, WindowFunc>{WindowFunc::RunningMax,
                                                     WindowFunc::FrameMax}}) {
                CAPTURE(static_cast<int>(func));
                dstd::Vector<Answer> want;
                bool fits = true;
                for (std::size_t r = 0; r < t.p.size(); ++r) {
                    want.push_back(
                        reference(same, v, frame_rows(t, r, ALL, 0, false), 0));
                    fits = fits && want.back().fits;
                    // The first of two equal zeros stays.
                    if (want.back().d == 0.0 && func != WindowFunc::RunningSum)
                        want.back().slack = 1e-300;
                }
                const auto out = window_of(in, column_of(func), false);
                REQUIRE(out.has_value() == fits);
                if (!fits) continue;
                const Series col = out->columns.back().materialize();
                for (std::size_t r = 0; r < want.size(); ++r)
                    check_cell(col, r, want[r]);
            }
        }
}

TEST_CASE("window rules - a rolling reduction answers from its own rows") {
    const dstd::Pair<RollingOp, WindowFunc> ops[] = {
        {RollingOp::Sum, WindowFunc::FrameSum},
        {RollingOp::Mean, WindowFunc::FrameMean},
        {RollingOp::Min, WindowFunc::FrameMin},
        {RollingOp::Max, WindowFunc::FrameMax}};
    for (const Of of : EACH_TYPE)
        for (std::uint64_t seed = 0; seed < 200; ++seed) {
            std::mt19937_64 rng(seed);
            const std::size_t n = rng() % 120;
            const Values v = random_values(rng, of, n);
            const Series in = v.series();
            const std::size_t width = 1 + rng() % 12;
            const auto window = static_cast<std::int64_t>(width);
            CAPTURE(static_cast<int>(of));
            CAPTURE(seed);
            CAPTURE(width);
            // A window that is not full, or that holds a null, is a null.
            const auto answers = [&](WindowFunc func) {
                dstd::Vector<Answer> want(n);
                for (std::size_t r = 0; r < n; ++r) {
                    dstd::Vector<std::size_t> at;
                    for (std::size_t k = 0; k < width && k <= r; ++k)
                        at.push_back(r - k);
                    want[r] = reference(func, v, at, window);
                }
                return want;
            };
            const auto check = [&](const Series& got, WindowFunc func) {
                const dstd::Vector<Answer> want = answers(func);
                const bool fits =
                    std::all_of(want.begin(), want.end(),
                                [](const Answer& a) { return a.fits; });
                REQUIRE(got.valid() == fits);
                if (!fits) return;
                for (std::size_t r = 0; r < n; ++r) check_cell(got, r, want[r]);
            };
            for (const auto& [op, func] : ops) {
                CAPTURE(static_cast<int>(op));
                const Series got = in.rolling(op, window);
                check(got, func);
                if (got.valid())
                    CHECK(got.type() ==
                          (op == RollingOp::Mean ? TypeId::Float64 : v.type()));
            }
            check(in.rolling_var(window), WindowFunc::FrameVar);
            check(in.rolling_std(window), WindowFunc::FrameStd);
        }
}

TEST_CASE("window rules - a mean of the largest doubles is finite") {
    for (const double sign : {1.0, -1.0})
        for (std::size_t n = 1; n < 70; ++n) {
            CAPTURE(n);
            const auto rows = static_cast<std::int64_t>(n);
            const dstd::Vector<double> x(n, sign * LARGEST);
            const Series all = Series::flat_f64(x.data(), rows);
            const double rolling =
                all.rolling(RollingOp::Mean, rows).data<double>()[n - 1];
            const double whole = dftu_utils_test::ok(all.mean());
            CHECK(rolling == doctest::Approx(sign * LARGEST));
            CHECK(std::isfinite(rolling));
            CHECK(std::isfinite(whole));
            CHECK(std::fabs(whole / LARGEST - sign) < 1e-15);
            FieldStat stat;
            for (const double d : x) {
                FieldStat one;
                one.add(d);
                stat.merge(one);
            }
            CHECK(std::isfinite(stat.mean()));
        }
    const double three[] = {LARGEST, LARGEST, LARGEST};
    const Series s = Series::flat_f64(three, 3);
    CHECK(s.rolling(RollingOp::Mean, 3).data<double>()[2] == LARGEST);
    CHECK(dftu_utils_test::ok(s.mean()) == LARGEST);
    const double tiny[] = {1e308, 1e308, -1e308, -1e308, 1e-310};
    const Series small = Series::flat_f64(tiny, 5);
    CHECK(small.rolling(RollingOp::Mean, 5).data<double>()[4] == 1e-310 / 5);
    CHECK(dftu_utils_test::ok(small.mean()) == 1e-310 / 5);
    const double back[] = {1.7e308, 1.7e308, -1.7e308};
    CHECK(dftu_utils_test::ok(Series::flat_f64(back, 3).mean()) ==
          doctest::Approx(1.7e308 / 3));
    const double endless[] = {1.0, INF};
    CHECK(dftu_utils_test::ok(Series::flat_f64(endless, 2).mean()) == INF);
}

TEST_CASE("window rules - a sum that cancels keeps its small values") {
    // The values are integers times `unit`, and the sums of the integers fit 63
    // bits, so the reference is rounded once.
    double unit = 1.0;
    std::int64_t large = 10'000'000'000'000'000;
    SUBCASE("near 1") {}
    SUBCASE("near the largest double") {
        unit = 0x1p969;
        large = (std::int64_t{1} << 55) - 4;
        REQUIRE(static_cast<double>(large) * unit == LARGEST);
    }
    for (std::uint64_t seed = 0; seed < 300; ++seed) {
        CAPTURE(seed);
        std::mt19937_64 rng(seed);
        Rows t = random_rows(rng);
        const std::size_t n = t.p.size();
        Values v;
        for (std::size_t r = 0; r < n; ++r) {
            const std::uint64_t x = rng();
            const std::int64_t of[] = {large, -large, 1, 0, 3, -7, -large / 4};
            v.i.push_back(of[x % 7]);
            v.d.push_back(static_cast<double>(of[x % 7]) * unit);
            v.ok.push_back(1);
        }
        const std::int64_t window = 1 + static_cast<std::int64_t>(rng() % 9);
        const auto sum_from = [&](std::size_t first, std::size_t last) {
            Int sum = 0;
            for (std::size_t k = first; k <= last; ++k) sum += v.i[k];
            return static_cast<double>(static_cast<std::int64_t>(sum)) * unit;
        };
        const Series all = v.series();
        const Series sum = all.rolling(RollingOp::Sum, window);
        const Series mean = all.rolling(RollingOp::Mean, window);
        WindowColumn w = column_of(WindowFunc::FrameSum);
        w.params.frame = {0, window - 1, 0, WindowFrameMode::Rows, 0.0};
        const auto framed = window_of(to_frame(t, v), w, false);
        REQUIRE(framed.has_value());
        const Series frames = framed->columns.back().materialize();
        for (std::size_t r = 0; r < n; ++r) {
            const auto at = static_cast<std::size_t>(window - 1);
            if (r >= at) {
                const double want = sum_from(r - at, r);
                CHECK(sum.data<double>()[r] == want);
                const double of_all = mean.data<double>()[r];
                if (std::isfinite(want))
                    CHECK(of_all == want / static_cast<double>(window));
                else
                    CHECK(std::isfinite(of_all));
            }
            CHECK(frames.data<double>()[r] ==
                  sum_from(std::max(t.first[r], r < at ? 0 : r - at), r));
        }
    }
}

TEST_CASE("window rules - the pieces of a parallel rolling do not show") {
    // A piece has 65,536 rows, or 4 windows when that is more.
    constexpr std::size_t N = 300'000;
    constexpr std::int64_t PART = 60'000;
    std::mt19937_64 rng(5);
    dstd::Vector<double> x(N);
    for (double& d : x) {
        d = static_cast<double>(rng() % 100'003) * 0.013 - 600;
        const double odd[] = {1e300, -1e300, INF, NAN_VALUE};
        if (rng() % 4001 == 0) d = odd[rng() % 4];
    }
    const Series all = Series::flat_f64(x.data(), N);
    install_runtime_parallel_backend();
    for (const auto& [window, edge] :
         {dstd::Pair<std::int64_t, std::int64_t>{7, 65'536},
          {500, 2 * 65'536},
          {20'000, 80'000}}) {
        CAPTURE(window);
        // The same rows in one piece, from the start of a stretch.
        const std::int64_t from = (edge - PART / 2) / window * window;
        const Series part = Series::flat_f64(x.data() + from, PART);
        for (const bool root : {false, true}) {
            const Series got =
                root ? all.rolling_std(window) : all.rolling_var(window);
            const Series want =
                root ? part.rolling_std(window) : part.rolling_var(window);
            for (std::int64_t r = window - 1; r < PART; ++r)
                REQUIRE(std::bit_cast<std::uint64_t>(
                            got.data<double>()[from + r]) ==
                        std::bit_cast<std::uint64_t>(want.data<double>()[r]));
        }
        for (const RollingOp op : {RollingOp::Sum, RollingOp::Mean,
                                   RollingOp::Min, RollingOp::Max}) {
            CAPTURE(static_cast<int>(op));
            const Series got = all.rolling(op, window);
            const Series want = part.rolling(op, window);
            for (std::int64_t r = window - 1; r < PART; ++r)
                REQUIRE(std::bit_cast<std::uint64_t>(
                            got.data<double>()[from + r]) ==
                        std::bit_cast<std::uint64_t>(want.data<double>()[r]));
        }
    }
}

TEST_CASE("window rules - a cumulative function skips nulls and keeps them") {
    for (const Of of : EACH_TYPE)
        for (std::uint64_t seed = 0; seed < 200; ++seed) {
            std::mt19937_64 rng(seed);
            const Values v = random_values(rng, of, 1 + rng() % 40);
            const Series in = v.series();
            CAPTURE(static_cast<int>(of));
            CAPTURE(seed);
            for (const auto& [got, func] :
                 {dstd::Pair<Series, WindowFunc>{in.cumsum(),
                                                 WindowFunc::FrameSum},
                  dstd::Pair<Series, WindowFunc>{in.cummin(),
                                                 WindowFunc::FrameMin},
                  dstd::Pair<Series, WindowFunc>{in.cummax(),
                                                 WindowFunc::FrameMax}}) {
                CAPTURE(static_cast<int>(func));
                dstd::Vector<std::size_t> at;
                for (std::size_t r = 0; r < v.d.size(); ++r) {
                    at.push_back(r);
                    Answer want = reference(func, v, at, 0);
                    want.null = !v.ok[r];
                    if (!want.fits) break;  // it wraps, as documented
                    if (want.d == 0.0) want.slack = 1e-300;
                    check_cell(got, r, want);
                }
            }
        }
}

TEST_CASE("window rules - a fill keeps a NaN and fills a null") {
    for (std::uint64_t seed = 0; seed < 200; ++seed) {
        std::mt19937_64 rng(seed);
        const Rows t = random_rows(rng);
        const std::size_t n = t.p.size();
        const Values v = random_values(rng, Of::Real, n);
        CAPTURE(seed);
        // The nearest present row from `r` on by `step`, inside [first, end).
        const auto filled = [&](std::size_t r, std::size_t first,
                                std::size_t end, bool back) {
            Answer a;
            for (std::size_t k = r;; k = back ? k - 1 : k + 1) {
                if (v.ok[k]) return number(v.d[k]);
                if (k == (back ? first : end - 1)) break;
            }
            a.null = true;
            return a;
        };
        const auto out = window_of(to_frame(t, v),
                                   column_of(WindowFunc::FillForward), false);
        REQUIRE(out.has_value());
        const Series grouped = out->columns.back().materialize();
        const Series forward = v.series().ffill().materialize();
        const Series backward = v.series().bfill().materialize();
        for (std::size_t r = 0; r < n; ++r) {
            check_cell(grouped, r, filled(r, t.first[r], t.end[r], true));
            check_cell(forward, r, filled(r, 0, n, true));
            check_cell(backward, r, filled(r, 0, n, false));
        }
    }
}

TEST_CASE("window rules - a group transform reads a NaN as its rule says") {
    // The answer of row `r` of the rows `at` of one group, up to `r` alone but
    // for a rank and a backward fill.
    const auto answer = [](const Values& v, dstd::Span<const std::size_t> at,
                           std::size_t r, GroupwiseOp op, NanRule rule) {
        const bool missing = rule == NanRule::Missing;
        const auto is_present = [&](std::size_t k) {
            return v.ok[k] && !(missing && std::isnan(v.d[k]));
        };
        const auto own = [&] {
            Answer a = number(v.d[r]);
            a.null = !v.ok[r];
            return a;
        };
        dstd::Vector<std::size_t> before;
        for (const std::size_t k : at)
            if (k <= r && is_present(k)) before.push_back(k);
        if (op == GroupwiseOp::FFill)
            return before.empty() ? own() : number(v.d[before.back()]);
        if (op == GroupwiseOp::BFill) {
            for (const std::size_t k : at)
                if (k >= r && is_present(k)) return number(v.d[k]);
            return own();
        }
        if (op == GroupwiseOp::Rank) {
            Answer a = own();
            a.null = a.null || (!missing && std::isnan(v.d[r]));
            if (a.null || std::isnan(v.d[r])) return a;
            double less = 0.0, same = 0.0;
            for (const std::size_t k : at) {
                if (!v.ok[k]) continue;
                less += v.d[k] < v.d[r] ? 1.0 : 0.0;
                same += v.d[k] == v.d[r] ? 1.0 : 0.0;
            }
            return number(less + (same + 1.0) / 2.0);
        }
        if (!is_present(r)) return own();
        const WindowFunc func = op == GroupwiseOp::CumSum ? WindowFunc::FrameSum
                                : op == GroupwiseOp::CumMin
                                    ? WindowFunc::FrameMin
                                    : WindowFunc::FrameMax;
        Answer a = reference(func, v, before, 0);
        if (a.d == 0.0) a.slack = 1e-300;
        return a;
    };
    for (std::uint64_t seed = 0; seed < 60; ++seed) {
        std::mt19937_64 rng(seed);
        const std::size_t n = 1 + rng() % 60;
        const Values v = random_values(rng, Of::Real, n);
        dstd::Vector<std::int64_t> p(n);
        for (std::int64_t& key : p) key = static_cast<std::int64_t>(rng() % 4);
        const DataFrame in = test_types::frame(
            {"p", "v"},
            Series::flat_i64(p.data(), static_cast<std::int64_t>(n)),
            v.series());
        const dstd::Vector<dstd::String> keys{"p"};
        CAPTURE(seed);
        for (const NanRule rule : {NanRule::Missing, NanRule::Value})
            for (const GroupwiseOp op :
                 {GroupwiseOp::CumSum, GroupwiseOp::CumMin, GroupwiseOp::CumMax,
                  GroupwiseOp::FFill, GroupwiseOp::BFill, GroupwiseOp::Rank}) {
                CAPTURE(static_cast<int>(rule));
                CAPTURE(static_cast<int>(op));
                const auto group = in.lazy().group_by(keys);
                const bool has_native =
                    op != GroupwiseOp::BFill && op != GroupwiseOp::Rank;
                REQUIRE((dftu_utils_test::ok(
                             group.transform(op, 0, RankMethod::Average, true,
                                             rule))
                             .explain()
                             .find("group_transform") != dstd::String::npos) ==
                        has_native);
                const DataFrame got[] = {
                    test_types::run(
                        dftu_utils_test::ok(group.transform(op, 0,
                                                            RankMethod::Average,
                                                            true, rule))
                            .collect()),
                    test_types::run(dftu_utils_test::ok(
                                        composed_group_transform(
                                            in.lazy(), keys, op, 0,
                                            RankMethod::Average, true, rule))
                                        .collect())};
                for (const DataFrame& one : got) {
                    const Series col = one.column("v").materialize();
                    for (std::size_t r = 0; r < n; ++r) {
                        dstd::Vector<std::size_t> at;
                        for (std::size_t k = 0; k < n; ++k)
                            if (p[k] == p[r]) at.push_back(k);
                        check_cell(col, r, answer(v, at, r, op, rule));
                    }
                }
            }
    }
}
