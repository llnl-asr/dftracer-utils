// SPDX-License-Identifier: MIT
// Benchmark: parallel group-by via the dataframe parallel_for seam.
//
// group_agg already fans out per-chunk AggStates through parallel_for and
// merges the partials. With no backend installed it runs serial; this bench
// installs a dstd::Thread backend and reports group_by wall-clock at 1/2/4/8
// workers so the speedup is measured, not assumed.
//
// Built only with DFTRACER_UTILS_BUILD_BENCHMARKS=ON; run manually. Use an
// optimized build (the dev preset, -O2) - a Debug build's numbers are noise.
//
//   dataframe_parallel_bench [rows] [groups]
//   dataframe_parallel_bench dictionary [rows]
//
// The dictionary mode times to_lowercase, str_strip and str_extract over a
// DICTIONARY String column (100 distinct values) against the same strings
// FLAT, and checks both give the same rows.

#include <bench_columns.h>
#include <bench_ok.h>
#include <dataframe/selection_over.h>
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/field_stat.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/field_stat.h>
#include <dftracer/utils/dataframe/kernels/stats.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <type_traits>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

using dftu::bench::add_column;
using dftu::bench::column_values;

// Drives a LazyFrame::collect() coroutine to completion on the default
// runtime; the bench installs its own thread backend but the runtime itself
// is single-threaded here, so this just blocks for the result.
DataFrame run(
    dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<DataFrame>>
        t) {
    auto result = dftracer::utils::default_runtime().submit(std::move(t)).get();
    if (!result.has_value()) {
        std::fprintf(stderr, "run: %s\n", result.error().c_str());
        std::exit(1);
    }
    return std::move(*result);
}

int g_threads = 1;

// Backend contract: call `body` once per grain-sized chunk (group_agg indexes
// its partials by begin/grain), distributing chunks across g_threads workers
// via an atomic counter (dynamic schedule).
void thread_backend(void*, std::int64_t n, std::int64_t grain,
                    void (*body)(void*, std::int64_t, std::int64_t),
                    void* bctx) {
    const std::int64_t nchunks = (n + grain - 1) / grain;
    std::atomic<std::int64_t> next{0};
    auto worker = [&]() {
        for (;;) {
            const std::int64_t k = next.fetch_add(1);
            if (k >= nchunks) break;
            const std::int64_t b = k * grain;
            const std::int64_t e = std::min(n, b + grain);
            body(bctx, b, e);
        }
    };
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Thread> pool;
    for (int t = 1; t < g_threads; ++t) pool.emplace_back(worker);
    worker();
    for (auto& th : pool) th.join();
}

template <class T>
void do_not_optimize(T&& v) {
    asm volatile("" : : "r,m"(v) : "memory");
}

// Wall time of one call of `fn` in milliseconds. Its result is dropped after
// the clock stops.
template <class F>
double once_ms(F&& fn) {
    const auto t0 = dftracer::utils::dstd::steady_now();
    auto out = fn();
    const auto t1 = dftracer::utils::dstd::steady_now();
    do_not_optimize(out);
    return std::chrono::duration<double, std::milli>(t1 - t0).count();
}

// Best of `reps` runs of `fn`, in milliseconds.
template <class F>
double best_ms(F&& fn, int reps) {
    double best = 1e300;
    for (int r = 0; r < reps; ++r) best = std::min(best, once_ms(fn));
    return best;
}

// The result of the last of `reps` calls of `fn`.
template <class F>
auto last_of(F&& fn, int reps) {
    std::decay_t<decltype(fn())> out{};
    for (int r = 0; r < reps; ++r) out = fn();
    return out;
}

template <class Out>
struct Timed {
    double ms;
    Out out;
};

// Best of `reps` runs of `fn` and one of its results. With warmups, the result
// is that of the last warmup and stays alive over the timed runs; without, it
// is that of one more call after them.
template <class F>
auto measure(F&& fn, int warmups, int reps) {
    Timed<std::decay_t<decltype(fn())>> timed{};
    timed.out = last_of(fn, warmups);
    timed.ms = best_ms(fn, reps);
    if (warmups == 0) timed.out = fn();
    return timed;
}

template <class Out>
struct Backends {
    Timed<Out> serial;
    Timed<Out> runtime;
};

// `fn` measured with no parallel backend and then with the runtime backend.
template <class F>
auto serial_vs_runtime(F&& fn, int warmups, int reps) {
    set_parallel_backend(nullptr, nullptr);
    auto serial = measure(fn, warmups, reps);
    install_runtime_parallel_backend();
    auto runtime = measure(fn, warmups, reps);
    return Backends<decltype(serial.out)>{std::move(serial),
                                          std::move(runtime)};
}

// Prints the times of both backends and returns `ok`.
bool report(dftracer::utils::dstd::StringView name, double serial_ms,
            double runtime_ms, bool ok) {
    std::printf(
        "%.*s: serial %8.2f ms | runtime %8.2f ms (%.2fx) correctness: %s\n",
        static_cast<int>(name.size()), name.data(), serial_ms, runtime_ms,
        serial_ms / runtime_ms, ok ? "OK" : "MISMATCH");
    return ok;
}

int bit_at(const Series& col, std::int64_t idx) {
    return (col.data<std::uint8_t>()[idx >> 3] >> (idx & 7)) & 1;
}

bool same_bits(const Series& a, const Series& b) {
    bool same = a.length() == b.length();
    for (std::int64_t i = 0; same && i < a.length(); ++i)
        same = bit_at(a, i) == bit_at(b, i);
    return same;
}

// The values of two columns, whatever their validity.
template <class T>
bool same_values(const Series& a, const Series& b) {
    return a.length() == b.length() &&
           std::equal(a.data<T>(), a.data<T>() + a.length(), b.data<T>());
}

// Two Float64 columns with nulls in the same rows and `near` values elsewhere.
template <class Near>
bool same_nullable(const Series& a, const Series& b, Near near) {
    bool same = a.length() == b.length();
    const double* x = a.data<double>();
    const double* y = b.data<double>();
    for (std::int64_t i = 0; same && i < a.length(); ++i) {
        const bool na = a.is_null(i);
        same = na == b.is_null(i) && (na || near(x[i], y[i]));
    }
    return same;
}

double relative_error(double want, double got) {
    return std::fabs(want - got) / std::max(1e-12, std::fabs(want));
}

std::int64_t total_rows(dftracer::utils::dstd::Span<const DataFrame> frames) {
    std::int64_t total = 0;
    for (const DataFrame& frame : frames) total += frame.num_rows();
    return total;
}

// variance and is_unique on a CHUNKED and a SELECTION input, against the same
// rows as one FLAT column, with the runtime backend installed.
bool bench_view_inputs(std::int64_t rows) {
    dftracer::utils::dstd::Vector<double> values(
        static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        values[static_cast<std::size_t>(i)] = static_cast<double>(
            (static_cast<std::uint64_t>(i) * 2654435761ULL) % 1000003ULL);
    const Series flat = Series::flat_f64(values.data(), rows);

    constexpr std::int64_t CHUNKS = 16;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::SharedPtr<dftu_series>>
        chunks;
    for (std::int64_t k = 0; k < CHUNKS; ++k) {
        const std::int64_t from = rows * k / CHUNKS;
        const std::int64_t to = rows * (k + 1) / CHUNKS;
        chunks.push_back(adopt_series(
            Series::flat_f64(values.data() + from, to - from).release()));
    }
    const Series chunked{make_chunked(std::move(chunks))};

    const Series keep = flat > 500000.0;
    const Series selected = flat.filter(keep);

    struct Input {
        const char* name;
        const Series& col;
    };
    const Input inputs[] = {{"chunked", chunked}, {"selection", selected}};
    bool ok = true;
    for (const Input& in : inputs) {
        const Series same = in.col.materialize();
        const double var_flat = best_ms([&] { return same.variance(); }, 5);
        const double var_view = best_ms([&] { return in.col.variance(); }, 5);
        const double uq_flat =
            best_ms([&] { return same.is_unique().length(); }, 3);
        const double uq_view =
            best_ms([&] { return in.col.is_unique().length(); }, 3);
        const double got = in.col.variance();
        const double want = same.variance();
        const bool good = std::abs(got - want) <= 1e-9 * std::abs(want) &&
                          in.col.is_unique().length() == same.length();
        std::printf(
            "%s input (%lld rows, encoding %d): variance %8.2f ms (flat copy "
            "of it %8.2f ms) | is_unique %8.2f ms (flat copy of it %8.2f ms) "
            "correctness: %s\n",
            in.name, static_cast<long long>(in.col.length()),
            static_cast<int>(in.col.encoding()), var_view, var_flat, uq_view,
            uq_flat, good ? "OK" : "MISMATCH");
        ok = ok && good;
    }
    return ok;
}

// group_by sum, sum, min and a mask filter on a CHUNKED and a SELECTION input,
// each against the copy-then-read path these kernels used before they read a
// layer in place (materialize the layer, then run the same op on FLAT).
bool bench_layout_inputs(std::int64_t rows) {
    std::printf("layout inputs (build: %s)\n",
#ifdef NDEBUG
                "Release"
#else
                "Debug"
#endif
    );
    const std::int64_t groups = 1000;
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(rows));
    dstd::Vector<std::int64_t> v(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i) {
        k[static_cast<std::size_t>(i)] = i % groups;
        v[static_cast<std::size_t>(i)] = i;
    }
    const Series flat_k = Series::flat_i64(k.data(), rows);
    const Series flat_v = Series::flat_i64(v.data(), rows);

    constexpr std::int64_t CHUNKS = 16;
    auto chunked_of = [&](const std::int64_t* raw) {
        dstd::Vector<dstd::SharedPtr<dftu_series>> chunks;
        for (std::int64_t c = 0; c < CHUNKS; ++c) {
            const std::int64_t from = rows * c / CHUNKS;
            const std::int64_t to = rows * (c + 1) / CHUNKS;
            chunks.push_back(adopt_series(
                Series::flat_i64(raw + from, to - from).release()));
        }
        return Series{make_chunked(std::move(chunks))};
    };
    const Series chunked_k = chunked_of(k.data());
    const Series chunked_v = chunked_of(v.data());

    dstd::Vector<std::int64_t> idx(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        idx[static_cast<std::size_t>(i)] = (i * 7919) % rows;
    const Series selected_k = selection_over(flat_k, idx);
    const Series selected_v = selection_over(flat_v, idx);

    auto frame = [](const Series& key, const Series& val) {
        DataFrame df;
        df.names = {dstd::SharedString("k"), dstd::SharedString("v")};
        df.columns.push_back(key.share());
        df.columns.push_back(val.share());
        return df;
    };
    const DataFrame flat_df = frame(flat_k, flat_v);
    const GroupAgg sum_agg[] = {{Agg::Sum, "v", "s", 0.0}};

    dstd::Vector<std::uint8_t> bits(static_cast<std::size_t>((rows + 7) / 8),
                                    0);
    for (std::int64_t i = 0; i < rows; i += 2)
        bits[static_cast<std::size_t>(i >> 3)] |=
            static_cast<std::uint8_t>(1u << (i & 7));
    const Series flat_mask = Series::flat(TypeId::Bool, bits.data(), rows);
    dstd::Vector<std::int64_t> mask_idx(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        mask_idx[static_cast<std::size_t>(i)] = i;

    struct Case {
        const char* name;
        const Series* key;
        const Series* val;
        Series mask;
    };
    dstd::Vector<dstd::SharedPtr<dftu_series>> mask_chunks;
    for (std::int64_t p = 0; p < 4; ++p) {
        const std::int64_t from = rows * p / 4;
        const std::int64_t to = rows * (p + 1) / 4;
        dstd::Vector<std::uint8_t> part(
            static_cast<std::size_t>((to - from + 7) / 8), 0);
        for (std::int64_t i = from; i < to; i += 2)
            part[static_cast<std::size_t>((i - from) >> 3)] |=
                static_cast<std::uint8_t>(1u << (i & 7));
        mask_chunks.push_back(adopt_series(
            Series::flat(TypeId::Bool, part.data(), to - from).release()));
    }
    Case cases[] = {{"chunked", &chunked_k, &chunked_v,
                     Series{make_chunked(std::move(mask_chunks))}},
                    {"selection", &selected_k, &selected_v,
                     selection_over(flat_mask, mask_idx)}};

    bool ok = true;
    for (Case& c : cases) {
        auto group = [&](const Series& key, const Series& val) {
            const DataFrame df = frame(key, val);
            return df.group_by("k", sum_agg);
        };
        const double group_in_place =
            best_ms([&] { return group(*c.key, *c.val); }, 5);
        const double group_old = best_ms(
            [&] { return group(c.key->materialize(), c.val->materialize()); },
            5);
        auto reduce_sum = [](const dftu_series* h) {
            return dftu_series_reduce(h, DFTU_REDUCE_SUM);
        };
        auto reduce_min = [](const dftu_series* h) {
            return dftu_series_reduce(h, DFTU_REDUCE_MIN);
        };
        const double sum_in_place =
            best_ms([&] { return reduce_sum(c.val->handle()); }, 5);
        const double sum_old = best_ms(
            [&] {
                const Series copy = c.val->materialize();
                return reduce_sum(copy.handle());
            },
            5);
        const double min_in_place =
            best_ms([&] { return reduce_min(c.val->handle()); }, 5);
        const double min_old = best_ms(
            [&] {
                const Series copy = c.val->materialize();
                return reduce_min(copy.handle());
            },
            5);
        const double filter_in_place =
            best_ms([&] { return flat_df.filter(c.mask); }, 5);
        const double filter_old =
            best_ms([&] { return flat_df.filter(c.mask.materialize()); }, 5);
        const std::int64_t rows_in_place = flat_df.filter(c.mask).num_rows();
        const std::int64_t rows_old =
            flat_df.filter(c.mask.materialize()).num_rows();
        // The group order follows first appearance, which a permuted input
        // changes, so compare the group count and the total instead.
        const DataFrame g_now = dftu::bench::ok(group(*c.key, *c.val));
        const DataFrame g_want = dftu::bench::ok(group(flat_k, flat_v));
        bool same = g_now.num_rows() == g_want.num_rows();
        std::int64_t total_now = 0, total_want = 0;
        for (std::int64_t i = 0; i < g_now.num_rows(); ++i)
            total_now += g_now.column("s").data<std::int64_t>()[i];
        for (std::int64_t i = 0; i < g_want.num_rows(); ++i)
            total_want += g_want.column("s").data<std::int64_t>()[i];
        same = same && total_now == total_want;
        if (!same) std::printf("    group_by mismatch\n");
        if (rows_in_place != rows_old)
            std::printf("    filter rows %lld vs %lld\n",
                        static_cast<long long>(rows_in_place),
                        static_cast<long long>(rows_old));
        same = same && rows_in_place == rows_old;
        const dftu_scalar s_now = reduce_sum(c.val->handle());
        const dftu_scalar s_want = reduce_sum(flat_v.handle());
        if (!(s_now.kind == s_want.kind && s_now.value.i == s_want.value.i))
            std::printf("    sum %d/%lld vs %d/%lld\n", s_now.kind,
                        static_cast<long long>(s_now.value.i), s_want.kind,
                        static_cast<long long>(s_want.value.i));
        same = same && s_now.kind == s_want.kind &&
               s_now.value.i == s_want.value.i;
        std::printf(
            "  %-9s group_by sum %7.2f ms (copy %7.2f ms) | sum %7.2f ms "
            "(copy %7.2f ms) | min %7.2f ms (copy %7.2f ms) | mask filter "
            "%7.2f ms (copy %7.2f ms) correctness: %s\n",
            c.name, group_in_place, group_old, sum_in_place, sum_old,
            min_in_place, min_old, filter_in_place, filter_old,
            same ? "OK" : "MISMATCH");
        ok = ok && same;
    }
    return ok;
}

int dictionary_bench(std::int64_t rows) {
    constexpr std::int64_t DISTINCT = 100;
    dstd::Vector<dstd::String> values;
    for (std::int64_t k = 0; k < DISTINCT; ++k)
        values.push_back(dstd::fmt<"  Name_{} Value-{}  ">(k, k * 7));
    dstd::Vector<dstd::StringView> views;
    views.reserve(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i)
        views.push_back(
            values[static_cast<std::size_t>((i * 2654435761LL) % DISTINCT)]);
    const Series flat = Series::strings(views);
    const Series dict = flat.dictionary_encode();
    if (dict.encoding() != Encoding::Dictionary) {
        std::fprintf(stderr, "dictionary_encode did not give a dictionary\n");
        return 1;
    }
    std::printf("dictionary elementwise: %lld rows, %lld distinct\n",
                static_cast<long long>(rows), static_cast<long long>(DISTINCT));

    struct Op {
        const char* name;
        Series (*run)(const Series&);
    };
    const Op ops[] = {
        {"to_lowercase", [](const Series& v) { return v.to_lowercase(); }},
        {"str_strip", [](const Series& v) { return v.str_strip(); }},
        {"str_extract",
         [](const Series& v) { return v.str_extract("Name_([0-9]+)", 1); }},
    };
    auto time_op = [](const Series& in, Series (*run)(const Series&),
                      bool materialize) {
        return best_ms(
            [&] {
                Series out = run(in);
                if (materialize && out.encoding() != Encoding::Flat)
                    out = out.materialize();
                return out;
            },
            5);
    };
    bool ok = true;
    for (const Op& op : ops) {
        const double flat_ms = time_op(flat, op.run, false);
        const double dict_ms = time_op(dict, op.run, false);
        const double mat_ms = time_op(dict, op.run, true);
        const Series want = op.run(flat);
        const Series got = op.run(dict).materialize();
        bool same = want.length() == got.length();
        for (std::int64_t i = 0; same && i < want.length(); ++i)
            same = want.is_null(i) == got.is_null(i) &&
                   (want.is_null(i) || want.string_at(i) == got.string_at(i));
        std::printf(
            "%-14s flat %8.2f ms | dictionary %8.2f ms (%.1fx) | dictionary "
            "+ materialize %8.2f ms | correctness: %s\n",
            op.name, flat_ms, dict_ms, flat_ms / dict_ms, mat_ms,
            same ? "OK" : "MISMATCH");
        ok = ok && same;
    }
    return ok ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::strcmp(argv[1], "dictionary") == 0)
        return dictionary_bench(argc > 2 ? std::atoll(argv[2]) : 1'000'000);
    const std::int64_t rows = argc > 1 ? std::atoll(argv[1]) : 20'000'000;
    const std::int64_t groups = argc > 2 ? std::atoll(argv[2]) : 1000;

    const auto k = column_values<std::int64_t>(
        rows, [&](std::int64_t i) { return i % groups; });
    const auto v =
        column_values<std::int64_t>(rows, [](std::int64_t i) { return i; });
    const auto s = column_values<std::int64_t>(rows, [](std::int64_t i) {
        return static_cast<std::int64_t>(
            (static_cast<std::uint64_t>(i) * 2654435761ULL) % 1000003ULL);
    });
    DataFrame df;
    add_column(df, "k", Series::flat_i64(k.data(), rows));
    add_column(df, "v", Series::flat_i64(v.data(), rows));
    add_column(df, "s", Series::flat_i64(s.data(), rows));
    dftracer::utils::dstd::Vector<GroupAgg> aggs{{Agg::Sum, "v", "sum", 0.0},
                                                 {Agg::Mean, "v", "mean", 0.0},
                                                 {Agg::Count, "", "cnt", 0.0}};

    std::printf("group_by: %lld rows, %lld groups, sum+mean+count\n",
                static_cast<long long>(rows), static_cast<long long>(groups));

    // Baselines for ops that are already SIMD (sort = Highway VQSort) or
    // bandwidth-bound, to judge whether parallelizing them is worth it.
    {
        set_parallel_backend(nullptr, nullptr);
        double s_sort = 1e300, s_desc = 1e300;
        for (int r = 0; r < 3; ++r) {
            s_sort = std::min(s_sort, once_ms([&] {
                                  return dftu::bench::ok(df.sort_by("v"));
                              }));
            s_desc = std::min(s_desc, once_ms([&] { return df.describe(); }));
        }
        std::printf("baselines (serial): sort_by %.2f ms | describe %.2f ms\n",
                    s_sort, s_desc);
    }

    const auto eager_group = [&] {
        return dftu::bench::ok(df.group_by("k", aggs));
    };
    set_parallel_backend(nullptr, nullptr);  // serial baseline
    const double serial = best_ms(eager_group, 5);
    std::printf("  serial          : %8.2f ms  (1.00x)\n", serial);

    set_parallel_backend(thread_backend, nullptr);
    for (int t : {1, 2, 4, 8}) {
        g_threads = t;
        const double ms = best_ms(eager_group, 5);
        std::printf("  parallel %2d thr : %8.2f ms  (%.2fx)\n", t, ms,
                    serial / ms);
    }

    // The real installer: fan out through the core coroutine runtime.
    install_runtime_parallel_backend();
    const double rt = best_ms(eager_group, 5);
    std::printf("  runtime backend : %8.2f ms  (%.2fx)\n", rt, serial / rt);

    // Lazy group_by (GroupByCursor bounded parallel sink) over the same data.
    const auto lazy_group = [&] {
        return run(df.lazy().group_by("k", aggs).collect());
    };
    set_parallel_backend(nullptr, nullptr);
    const double lz_ser = best_ms(lazy_group, 5);
    install_runtime_parallel_backend();
    const double lz_par = best_ms(lazy_group, 5);
    std::printf("lazy group_by: serial %8.2f ms | runtime %8.2f ms (%.2fx)\n",
                lz_ser, lz_par, lz_ser / lz_par);

    // Consolidation overhead probe: route through lazy with ONE giant morsel
    // (no chunking/concat). Shows the pure cursor-wrapping cost vs eager.
    const double lz_one = best_ms(
        [&] { return run(df.lazy().group_by("k", aggs).collect(rows)); }, 5);
    std::printf("lazy group_by (1 morsel, runtime): %8.2f ms\n", lz_one);

    // sort_by with the parallel gather (take) enabled.
    const auto sorted = serial_vs_runtime(
        [&] { return dftu::bench::ok(df.sort_by("s")); },  // scattered key
        0, 3);
    std::printf("sort_by: serial %8.2f ms | runtime %8.2f ms (%.2fx)\n",
                sorted.serial.ms, sorted.runtime.ms,
                sorted.serial.ms / sorted.runtime.ms);

    // Correctness: parallel sort must equal serial sort element-wise.
    const DataFrame& sorted_serial = sorted.serial.out;
    const DataFrame& sorted_par = sorted.runtime.out;
    bool ok = sorted_serial.num_rows() == sorted_par.num_rows() &&
              same_values<std::int64_t>(sorted_serial.column("s"),
                                        sorted_par.column("s")) &&
              same_values<std::int64_t>(sorted_serial.column("v"),
                                        sorted_par.column("v"));
    std::printf("sort_by correctness (parallel == serial): %s\n",
                ok ? "OK" : "MISMATCH");

    // Parallel reduction atom: field_stat_reduce over a 20M column.
    const auto stat = [&] {
        return field_stat_reduce(df.column("v"), 0, rows);
    };
    set_parallel_backend(nullptr, nullptr);
    const double st_ser = best_ms(stat, 5);
    install_runtime_parallel_backend();
    const double st_par = best_ms(stat, 5);
    std::printf(
        "field_stat_reduce: serial %6.2f ms | runtime %6.2f ms (%.2fx)\n",
        st_ser, st_par, st_ser / st_par);

    // One column of the serial and the runtime result of a frame op.
    const auto same_column = [](const auto& sides, dstd::StringView column,
                                auto same) {
        const DataFrame& a = sides.serial.out;
        const DataFrame& b = sides.runtime.out;
        return a.num_rows() == b.num_rows() &&
               same(a.column(column).materialize(),
                    b.column(column).materialize());
    };

    // unique: parallel row-key gen + radix-partitioned lock-free dedup.
    const auto uq = serial_vs_runtime(
        [&] { return run(df.lazy().unique().collect()); }, 0, 3);
    ok = report("unique (all-distinct)", uq.serial.ms, uq.runtime.ms,
                same_column(uq, "v", same_values<std::int64_t>)) &&
         ok;

    // Duplicate-heavy scenario (single low-cardinality column): the case
    // is_duplicated / is_unique / unique are actually used for, and where the
    // radix-partitioned dedup / group_agg-count reuse pays off.
    DataFrame dup_df;
    add_column(dup_df, "k", Series::flat_i64(k.data(), rows));

    const auto uqd = serial_vs_runtime(
        [&] { return run(dup_df.lazy().unique().collect()); }, 0, 3);
    ok = report(dstd::fmt<"unique (dup-heavy, {} groups)">(groups),
                uqd.serial.ms, uqd.runtime.ms,
                same_column(uqd, "k", same_values<std::int64_t>)) &&
         ok;

    const auto dup = serial_vs_runtime(
        [&] { return run(dup_df.lazy().is_duplicated().collect()); }, 0, 3);
    ok = report("is_duplicated", dup.serial.ms, dup.runtime.ms,
                same_column(dup, "is_duplicated", same_bits)) &&
         ok;

    const auto uni = serial_vs_runtime(
        [&] { return run(dup_df.lazy().is_unique().collect()); }, 0, 3);
    ok = report("is_unique", uni.serial.ms, uni.runtime.ms,
                same_column(uni, "is_unique", same_bits)) &&
         ok;

    // String predicate row loop (regex / LIKE): the compute-bound per-row
    // scan parallelized on 8-row (byte) chunk boundaries in string_ops.cpp.
    const std::int64_t srows = 5'000'000;
    const auto str_vals =
        column_values<dftracer::utils::dstd::String>(srows, [](std::int64_t i) {
            return dftracer::utils::dstd::fmt<"event_{}_tag{}">(i % 97, i % 13);
        });
    Series str_col = Series::strings(str_vals);

    const auto regex = serial_vs_runtime(
        [&] { return str_col.str_matches("event_[0-9]+_tag1.*"); }, 0, 3);
    ok = report("str_matches (regex)", regex.serial.ms, regex.runtime.ms,
                same_bits(regex.serial.out, regex.runtime.out)) &&
         ok;

    const auto like = serial_vs_runtime(
        [&] { return str_col.str_like("event_%_tag1?"); }, 0, 3);
    ok = report("str_like (glob)", like.serial.ms, like.runtime.ms,
                same_bits(like.serial.out, like.runtime.out)) &&
         ok;

    // quantile/median: the full VQSort over a wide numeric column.
    Series qcol = df.column("s");  // scattered i64 -> cast to f64 internally
    const auto quant =
        serial_vs_runtime([&] { return quantile(qcol, 0.5); }, 0, 5);
    ok = report("quantile(0.5)", quant.serial.ms, quant.runtime.ms,
                quant.serial.out == quant.runtime.out) &&
         ok;

    // rolling_var: O(n*window) with each row's window independent.
    const std::int64_t rwin = 64;
    const auto rolling = [&] { return qcol.rolling_var(rwin); };
    set_parallel_backend(nullptr, nullptr);
    const double rv_ser = once_ms(rolling);
    Series rv_serial_out = last_of(rolling, 3);
    install_runtime_parallel_backend();
    Series rv_par_out = last_of(rolling, 3);
    const double rv_par = once_ms([&] {
                              for (int i = 0; i < 3; ++i) {
                                  Series r = rolling();
                                  do_not_optimize(r.length());
                              }
                              return 0;
                          }) /
                          3.0;
    ok = report(dstd::fmt<"rolling_var(w={})">(rwin), rv_ser, rv_par,
                same_nullable(rv_serial_out, rv_par_out,
                              [](double a, double b) {
                                  return std::abs(a - b) <
                                         1e-6 * (1.0 + std::abs(a));
                              })) &&
         ok;

    // topk_indices (via top_k): SIMD partial sort of a wide numeric column.
    const std::int64_t topk_k = 1000;
    const auto tk = serial_vs_runtime([&] { return qcol.top_k(topk_k); }, 3, 3);
    const auto sorted_values = [](const Series& col) {
        dftracer::utils::dstd::Vector<std::int64_t> values(
            col.data<std::int64_t>(), col.data<std::int64_t>() + col.length());
        std::sort(values.begin(), values.end());
        return values;
    };
    ok =
        report(dstd::fmt<"top_k(k={})">(topk_k), tk.serial.ms, tk.runtime.ms,
               sorted_values(tk.serial.out) == sorted_values(tk.runtime.out)) &&
        ok;

    // to_dummies: O(n*d) nested string-eq loop fixed to an O(n) bucket pass.
    // d dummy columns of n rows each, so keep both bounded (d * n int8 cells).
    const std::int64_t drows = std::min<std::int64_t>(rows, 4'000'000);
    const std::int64_t dgroups = std::min<std::int64_t>(groups, 64);
    DataFrame dummy_df;
    add_column(dummy_df, "cat",
               Series::strings(column_values<dftracer::utils::dstd::String>(
                   drows, [&](std::int64_t i) {
                       return dftracer::utils::dstd::fmt<"c{}">(i % dgroups);
                   })));
    const auto dummies = [&] {
        return dftu::bench::ok(dummy_df.to_dummies("cat"));
    };
    set_parallel_backend(nullptr, nullptr);
    DataFrame td_serial_out = dummies();
    const double td_ser = once_ms(dummies);
    install_runtime_parallel_backend();
    const auto td_par = measure(dummies, 3, 3);
    bool td_ok = td_serial_out.num_rows() == td_par.out.num_rows() &&
                 td_serial_out.num_columns() == td_par.out.num_columns();
    for (std::size_t c = 1; td_ok && c < td_serial_out.num_columns(); ++c) {
        td_ok = same_values<std::int8_t>(td_serial_out.columns[c],
                                         td_par.out.columns[c]);
    }
    ok = report(dstd::fmt<"to_dummies ({} groups)">(groups), td_ser, td_par.ms,
                td_ok) &&
         ok;

    // hash_partition: per-row multi-col hash into shared buckets.
    const dstd::String hp_keys[] = {"cat"};
    const auto hp = serial_vs_runtime(
        [&] { return dftu::bench::ok(hash_partition(dummy_df, hp_keys, 64)); },
        3, 3);
    ok = report("hash_partition (64 parts)", hp.serial.ms, hp.runtime.ms,
                total_rows(hp.serial.out) == drows &&
                    total_rows(hp.runtime.out) == drows &&
                    hp.serial.out.size() == hp.runtime.out.size()) &&
         ok;

    // is_in: general (string) path, no SIMD fast path.
    const dstd::String needle_values[] = {"c1", "c5", "c9", "c13"};
    Series needles = Series::strings(needle_values);
    const auto iin = serial_vs_runtime(
        [&] { return dummy_df.column("cat").is_in(needles); }, 3, 3);
    ok = report("is_in (string)", iin.serial.ms, iin.runtime.ms,
                same_bits(iin.serial.out, iin.runtime.out)) &&
         ok;

    // sort_by_multi: stable sort of indices with a multi-col comparator.
    DataFrame multi_df;
    add_column(multi_df, "k", Series::flat_i64(k.data(), rows));
    add_column(multi_df, "v", Series::flat_i64(v.data(), rows));
    const dstd::String sbm_keys[] = {"k", "v"};
    const auto sbm = serial_vs_runtime(
        [&] {
            return dftu::bench::ok(sort_by_multi(multi_df, sbm_keys, false));
        },
        3, 3);
    ok = report("sort_by_multi", sbm.serial.ms, sbm.runtime.ms,
                same_column(sbm, "k", same_values<std::int64_t>) &&
                    same_column(sbm, "v", same_values<std::int64_t>)) &&
         ok;

    // Times `fn` on both backends, which must give the same values of `same`.
    const auto compare = [](dstd::StringView name, int reps, auto fn,
                            auto same) {
        const auto sides = serial_vs_runtime(fn, reps, reps);
        return report(name, sides.serial.ms, sides.runtime.ms,
                      same(sides.serial.out, sides.runtime.out));
    };

    // cumsum: two-pass parallel prefix scan (dense, no nulls) over the wide
    // scattered i64 column.
    ok = compare(
             "cumsum", 3, [&] { return qcol.cumsum(); },
             same_values<std::int64_t>) &&
         ok;

    // cummax: same scan, max-combine.
    ok = compare(
             "cummax", 3, [&] { return qcol.cummax(); },
             same_values<std::int64_t>) &&
         ok;

    // Elementwise add: two 20M Float64 columns. Bandwidth-bound - measure
    // whether parallel_for over row ranges actually wins on this machine.
    const auto f1 = column_values<double>(
        rows, [](std::int64_t i) { return static_cast<double>(i); });
    const auto f2 = column_values<double>(
        rows, [&](std::int64_t i) { return static_cast<double>(rows - i); });
    Series fa = Series::flat_f64(f1.data(), rows);
    Series fb = Series::flat_f64(f2.data(), rows);
    ok = compare(
             "add (2x20M f64)", 5, [&] { return fa + fb; },
             same_values<double>) &&
         ok;

    // Cast i64 -> f64 over 20M rows: bandwidth-bound single-pass convert.
    ok = compare(
             "cast i64->f64 (20M)", 5,
             [&] { return df.column("v").cast(TypeId::Float64); },
             same_values<double>) &&
         ok;

    // concat_columns: many large parts, each a disjoint memcpy destination.
    const std::int64_t nparts = 256;
    const std::int64_t part_size = rows / nparts;
    dftracer::utils::dstd::Vector<Series> parts;
    parts.reserve(static_cast<std::size_t>(nparts));
    for (std::int64_t p = 0; p < nparts; ++p)
        parts.push_back(Series::flat_i64(v.data() + p * part_size, part_size));
    dftracer::utils::dstd::Vector<const Series*> part_ptrs;
    for (const Series& part : parts) part_ptrs.push_back(&part);
    ok = compare(
             dstd::fmt<"concat_columns ({} parts)">(nparts), 5,
             [&] { return dftu::bench::ok(concat_columns(part_ptrs)); },
             same_values<std::int64_t>) &&
         ok;

    // interpolate: nulls every 32 rows create many independent short runs.
    const auto interp_v = column_values<double>(
        rows, [](std::int64_t i) { return static_cast<double>(i % 1000); });
    dftracer::utils::dstd::Vector<std::uint8_t> interp_valid(
        static_cast<std::size_t>((rows + 7) / 8), 0xFF);
    for (std::int64_t i = 0; i < rows; ++i) {
        if (i % 32 != 0)
            interp_valid[static_cast<std::size_t>(i >> 3)] &=
                static_cast<std::uint8_t>(~(1u << (i & 7)));
    }
    Series interp_col = Series::flat(TypeId::Float64, interp_v.data(), rows,
                                     interp_valid.data());
    ok = compare(
             "interpolate (null every 32)", 5,
             [&] { return interp_col.interpolate(); },
             [](const Series& a, const Series& b) {
                 return same_nullable(
                     a, b, [](double x, double y) { return x == y; });
             }) &&
         ok;

    // dictionary_encode: 5M low-cardinality strings (1261 distinct values).
    // Dictionary encoding must match exactly: same first-seen dict order and
    // same per-row codes, so decode both back to plain strings and compare
    // row-by-row (materialize() turns Dictionary back into a FLAT column).
    ok = compare(
             "dictionary_encode (5M, 1261 distinct)", 3,
             [&] { return str_col.dictionary_encode(); },
             [](const Series& a, const Series& b) {
                 const Series am = a.materialize();
                 const Series bm = b.materialize();
                 bool same = am.length() == bm.length();
                 for (std::int64_t i = 0; same && i < am.length(); ++i)
                     same = am.string_at(i) == bm.string_at(i);
                 return same;
             }) &&
         ok;

    // ewm_mean: affine-transform prefix scan. Random walk data (not a flat
    // series) so the recurrence's decaying tail actually mixes many inputs.
    double acc = 0.0;
    const auto ewm_v = column_values<double>(rows, [&](std::int64_t i) {
        acc +=
            static_cast<double>(
                (static_cast<std::uint64_t>(i) * 2654435761ULL) % 1000003ULL) /
                1000003.0 -
            0.5;
        return acc;
    });
    Series ewm_col = Series::flat(TypeId::Float64, ewm_v.data(), rows);
    const double ewm_alpha = 0.05;
    const auto ewm =
        serial_vs_runtime([&] { return ewm_col.ewm_mean(ewm_alpha); }, 5, 5);
    // Affine composition reassociates the recurrence's rounding, so require a
    // tight relative tolerance rather than bit-identical equality.
    bool ewm_ok = ewm.serial.out.length() == ewm.runtime.out.length();
    double ewm_max_rel = 0.0;
    {
        const double* a2 = ewm.serial.out.data<double>();
        const double* b2 = ewm.runtime.out.data<double>();
        for (std::int64_t i = 0; ewm_ok && i < ewm.serial.out.length(); ++i) {
            const double rel = relative_error(a2[i], b2[i]);
            ewm_max_rel = std::max(ewm_max_rel, rel);
            if (rel > 1e-9) ewm_ok = false;
        }
    }
    std::printf(
        "ewm_mean (alpha=%.2f): serial %8.2f ms | runtime %8.2f ms "
        "(%.2fx) correctness: %s (max rel err %.3e)\n",
        ewm_alpha, ewm.serial.ms, ewm.runtime.ms,
        ewm.serial.ms / ewm.runtime.ms, ewm_ok ? "OK" : "MISMATCH",
        ewm_max_rel);
    ok = ok && ewm_ok;

    // ewm_std: same data/alpha as ewm_mean above.
    const auto es =
        serial_vs_runtime([&] { return ewm_col.ewm_std(ewm_alpha); }, 5, 5);
    bool es_ok = es.serial.out.length() == es.runtime.out.length();
    double es_max_rel = 0.0;
    std::int64_t es_valid_mismatch = 0;
    {
        const double* a2 = es.serial.out.data<double>();
        const double* b2 = es.runtime.out.data<double>();
        for (std::int64_t i = 0; es_ok && i < es.serial.out.length(); ++i) {
            const bool na = es.serial.out.is_null(i);
            const bool nb = es.runtime.out.is_null(i);
            if (na != nb) {
                ++es_valid_mismatch;
                continue;
            }
            if (na) continue;
            const double rel = relative_error(a2[i], b2[i]);
            es_max_rel = std::max(es_max_rel, rel);
            if (rel > 1e-6) es_ok = false;
        }
        if (es_valid_mismatch > 0) es_ok = false;
    }
    std::printf(
        "ewm_std  (alpha=%.2f): serial %8.2f ms | runtime %8.2f ms "
        "(%.2fx) correctness: %s (max rel err %.3e, valid mismatches "
        "%lld)\n",
        ewm_alpha, es.serial.ms, es.runtime.ms, es.serial.ms / es.runtime.ms,
        es_ok ? "OK" : "MISMATCH", es_max_rel,
        static_cast<long long>(es_valid_mismatch));
    ok = ok && es_ok;

    // Lazy optimizer win: sort_by then a selective filter. Eager sorts all
    // rows then filters; lazy reorders the filter ahead of the sort, so the
    // sort runs only on the survivors. Same result (survivors in sorted order),
    // very different cost. Both run with the backend installed.
    install_runtime_parallel_backend();
    const std::int64_t keep_from =
        rows - rows / 20;  // keep ~5% (v = row index)
    dftu_scalar thr{};
    thr.kind = DFTU_SCALAR_TAG_I64;
    thr.value.i = keep_from;
    Expr keep = expr_cmp(CmpOp::Gt, expr_col(1), thr);  // column 1 = v
    auto eager_sort_filter = [&]() {
        DataFrame se = dftu::bench::ok(df.sort_by("s"));
        Series m = se.column("v") > keep_from;
        return se.filter(m);
    };
    auto lazy_sort_filter = [&]() {
        return run(df.lazy().sort_by("s").filter(keep).collect());
    };
    // Times the eager and the lazy form of one plan and checks that they give
    // `columns` columns with the same `column`.
    const auto eager_vs_lazy = [](dstd::CStringView label, auto eager,
                                  auto lazy, dstd::StringView column,
                                  auto columns_ok) {
        const double eager_ms = best_ms(eager, 5);
        const double lazy_ms = best_ms(lazy, 5);
        DataFrame e = eager();
        DataFrame l = lazy();
        const bool same =
            e.num_rows() == l.num_rows() && columns_ok(l) &&
            same_values<std::int64_t>(e.column(column).materialize(),
                                      l.column(column).materialize());
        std::printf(
            "%s: eager %8.2f ms | lazy %8.2f ms (%.2fx) correctness: %s\n",
            label.c_str(), eager_ms, lazy_ms, eager_ms / lazy_ms,
            same ? "OK" : "MISMATCH");
        return same;
    };
    ok = eager_vs_lazy("sort+filter (optimizer reorder)", eager_sort_filter,
                       lazy_sort_filter, "s",
                       [](const DataFrame&) { return true; }) &&
         ok;

    // Parity check: a cheap map pipeline where the optimizer has nothing to
    // reorder. Lazy must at least match eager here - if it is far slower, the
    // execution path is copying data it should not. filter (~50%) then a
    // derived column then a projection, over the 3-column df.
    dftu_scalar half{};
    half.kind = DFTU_SCALAR_TAG_I64;
    half.value.i = rows / 2;
    Expr vpos = expr_cmp(CmpOp::Gt, expr_col(1), half);  // v > rows/2
    Expr kv = expr_binary(BinaryOp::Add, expr_col(0), expr_col(1));  // k + v
    const dstd::String map_columns[] = {"k", "kv"};
    auto eager_map = [&]() {
        Series m = df.column("v") > (rows / 2);
        DataFrame f = df.filter(m);
        DataFrame w =
            dftu::bench::ok(f.with_column("kv", f.column("k") + f.column("v")));
        return dftu::bench::ok(w.select(map_columns));
    };
    auto lazy_map = [&]() {
        return run(df.lazy()
                       .filter(vpos)
                       .with_column("kv", kv)
                       .select({"k", "kv"})
                       .collect());
    };
    ok = eager_vs_lazy(
             "filter+with_column+select (parity)", eager_map, lazy_map, "kv",
             [](const DataFrame& l) { return l.num_columns() == 2; }) &&
         ok;

    // DFTRACER_UTILS_BENCH_SERIAL=1 times both sides with no backend, so the
    // serial table compares the in-place read against the copy path on equal
    // terms.
    if (dftracer::utils::common::Env::get("DFTRACER_UTILS_BENCH_SERIAL")
            .has_value())
        set_parallel_backend(nullptr, nullptr);
    else
        install_runtime_parallel_backend();
    ok = bench_view_inputs(rows) && ok;
    ok = bench_layout_inputs(rows) && ok;

    return ok ? 0 : 1;
}
