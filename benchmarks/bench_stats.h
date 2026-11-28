// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_STATS_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_STATS_H

#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <chrono>

namespace dftu::bench {

using Clock = std::chrono::steady_clock;

inline double elapsed_ns(Clock::time_point start, Clock::time_point end) {
    return std::chrono::duration<double, std::nano>(end - start).count();
}

/// Seconds that one call of `f` takes.
inline double seconds(dftracer::utils::dstd::FunctionRef<void()> f) {
    const auto t0 = dftracer::utils::dstd::steady_now();
    f();
    return std::chrono::duration<double>(dftracer::utils::dstd::steady_now() -
                                         t0)
        .count();
}

/// The middle value, the upper one of the two when the count is even.
inline double median(dftracer::utils::dstd::Vector<double> values) {
    std::sort(values.begin(), values.end());
    return values[values.size() / 2];
}

struct Stats {
    double median;
    double min;
    double max;
    double spread_pct;
};

inline Stats summarize(dftracer::utils::dstd::Vector<double> values) {
    std::sort(values.begin(), values.end());
    Stats s{};
    s.median = values[values.size() / 2];
    s.min = values.front();
    s.max = values.back();
    s.spread_pct = s.median > 0 ? (s.max - s.min) / s.median * 100.0 : 0.0;
    return s;
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_STATS_H
