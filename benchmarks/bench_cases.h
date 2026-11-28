// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_CASES_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_CASES_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#ifdef __APPLE__
#include <pthread/qos.h>
#endif

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <utility>

// The command line and the driver of a bench that repeats named cases:
//   [--smoke] [--reps R] [--case NAME] [--format csv|table] [--record FILE]
//   [--check FILE]
namespace dftu::bench {

constexpr int DEFAULT_REPS = 5;
constexpr double SMOKE_FRACTION = 0.02;

template <class Result>
struct OpsCase {
    const char* name;
    std::size_t full_ops;
    Result (*run)(std::size_t);
    /// Ops a run does for a requested count; contended cases round down.
    std::size_t (*ops)(std::size_t);
};

/// The ops of a case that does what it is asked for.
inline std::size_t exact_ops(std::size_t n) { return n; }

struct CaseArgs {
    int reps = DEFAULT_REPS;
    bool smoke = false;
    bool csv = false;
    dftracer::utils::dstd::String only;
    dftracer::utils::dstd::CStringView record;
    dftracer::utils::dstd::CStringView check;
};

/// False on a command line that the usage text does not allow.
inline bool parse_case_args(int argc, char** argv, CaseArgs& args) {
    for (int i = 1; i < argc; ++i) {
        const dftracer::utils::dstd::StringView arg = argv[i];
        const bool has_value = i + 1 < argc;
        if (arg == "--smoke") {
            args.smoke = true;
        } else if (arg == "--reps" && has_value) {
            args.reps = std::atoi(argv[++i]);
        } else if (arg == "--case" && has_value) {
            args.only = argv[++i];
        } else if (arg == "--record" && has_value) {
            args.record = argv[++i];
        } else if (arg == "--check" && has_value) {
            args.check = argv[++i];
        } else if (arg == "--format" && has_value) {
            const dftracer::utils::dstd::StringView format = argv[++i];
            if (format != "csv" && format != "table") return false;
            args.csv = format == "csv";
        } else {
            return false;
        }
    }
    if (args.smoke) args.reps = 1;
    return args.reps > 0;
}

/// Runs `run(cases, args)` with the cases the command line picks. The exit
/// status is 2 for a bad command line or an unknown case.
template <class Case, class Run>
int case_main(int argc, char** argv, dftracer::utils::dstd::CStringView bench,
              dftracer::utils::dstd::Vector<Case> cases, Run run) {
#ifdef __APPLE__
    // Executor threads inherit this class, so they stay on performance
    // cores and the timings do not depend on where the scheduler put a thread.
    pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
    CaseArgs args;
    if (!parse_case_args(argc, argv, args)) {
        std::fprintf(stderr,
                     "usage: %s [--smoke] [--reps R] [--case NAME] "
                     "[--format csv|table] [--record FILE] [--check FILE]\n",
                     bench.c_str());
        return 2;
    }
    if (!args.only.empty()) {
        dftracer::utils::dstd::Vector<Case> picked;
        for (Case& c : cases) {
            if (args.only == c.name) picked.push_back(std::move(c));
        }
        if (picked.empty()) {
            std::fprintf(stderr, "unknown case: %s\n", args.only.c_str());
            return 2;
        }
        cases = std::move(picked);
    }
    return run(cases, args);
}

/// Runs every case `args.reps` times. An `Acc` collects the reps of one case
/// through `add(result, ops)`, and `report(case, acc)` prints it. Returns the
/// count of cases with a wrong result.
template <class Acc, class Result, class Report>
int run_cases(dftracer::utils::dstd::Span<const OpsCase<Result>> cases,
              const CaseArgs& args, Report report) {
    int failures = 0;
    for (const OpsCase<Result>& c : cases) {
        const std::size_t requested =
            args.smoke
                ? std::max<std::size_t>(
                      static_cast<std::size_t>(static_cast<double>(c.full_ops) *
                                               SMOKE_FRACTION),
                      64)
                : c.full_ops;
        const std::size_t ops = c.ops(requested);
        Acc acc;
        bool ok = true;
        for (int rep = 0; rep < args.reps; ++rep) {
            const Result r = c.run(requested);
            ok = ok && r.correct && r.total_ns > 0.0;
            acc.add(r, static_cast<double>(ops));
        }
        if (!ok) {
            ++failures;
            std::fprintf(stderr, "case failed: %s\n", c.name);
        }
        report(c, acc);
        std::fflush(stdout);
    }
    return failures;
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_CASES_H
