// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_THREADS_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_THREADS_H

#include <bench_stats.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

// The command line and the driver of a bench that times each case on a new
// runtime of a given thread count:
//   --threads N [--reps R] [--scale F] [--case NAME] | --smoke
namespace dftu::bench {

struct ThreadsConfig {
    std::size_t threads = 4;
    std::size_t scale_percent = 100;
    int reps = 5;
    bool smoke = false;
    const char* only = nullptr;
};

/// False, after printing the argument, on an argument it does not know.
/// `smoke_scale_percent` is the scale that --smoke sets.
inline bool parse_threads_args(int argc, char** argv,
                               std::size_t smoke_scale_percent,
                               ThreadsConfig& config) {
    for (int i = 1; i < argc; ++i) {
        const dftracer::utils::dstd::StringView arg = argv[i];
        if (arg == "--smoke") {
            config.smoke = true;
            config.reps = 1;
            config.scale_percent = smoke_scale_percent;
        } else if (arg == "--threads" && i + 1 < argc) {
            config.threads = static_cast<std::size_t>(std::atoi(argv[++i]));
        } else if (arg == "--reps" && i + 1 < argc) {
            config.reps = std::atoi(argv[++i]);
        } else if (arg == "--scale" && i + 1 < argc) {
            config.scale_percent =
                static_cast<std::size_t>(std::atoi(argv[++i]));
        } else if (arg == "--case" && i + 1 < argc) {
            config.only = argv[++i];
        } else {
            std::fprintf(stderr, "unknown argument: %s\n", argv[i]);
            return false;
        }
    }
    return true;
}

/// `n` at the scale of the config, at least 1.
inline std::size_t scaled(const ThreadsConfig& config, std::size_t n) {
    return std::max<std::size_t>(n * config.scale_percent / 100, 1);
}

/// Prints the median ns per op of every picked case. `run(item, runtime)` is
/// the timed work and `ops_of(item, result)` turns its result into the ops.
template <class Cases, class Run, class OpsOf>
void time_cases(const ThreadsConfig& config, const Cases& cases, Run run,
                OpsOf ops_of) {
    for (const auto& item : cases) {
        if (config.only != nullptr &&
            std::strcmp(config.only, item.name) != 0) {
            continue;
        }
        dftracer::utils::dstd::Vector<double> times;
        for (int rep = 0; rep < config.reps; ++rep) {
            dftracer::utils::Runtime rt(
                dftracer::utils::ExecutorConfig{.thread_count = config.threads},
                false);
            const auto start = dftracer::utils::dstd::steady_now();
            const auto result = run(item, rt);
            const std::chrono::duration<double, std::nano> took =
                dftracer::utils::dstd::steady_now() - start;
            times.push_back(took.count() /
                            static_cast<double>(ops_of(item, result)));
        }
        std::printf("%-12s threads=%zu ns_per_op=%.1f\n", item.name,
                    config.threads, median(times));
        std::fflush(stdout);
    }
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_THREADS_H
