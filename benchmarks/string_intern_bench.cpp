// SPDX-License-Identifier: MIT
// Benchmark: StringIntern lookups and inserts on realistic short strings.
//
// Strings are file paths and function names, a few thousand distinct. The
// clock covers only the table calls. The result of a rep is wall time divided
// by operations.
//
// Cases (one op is named per case):
//   get_or_insert_known  get_or_insert of a string already in the table.
//   get_or_insert_new    get_or_insert of a string the table has not seen, on
//                        a table that starts empty each rep.
//   resolve              resolve of an id the table holds.
//   get_or_insert_mt8    get_or_insert from 8 threads on one table that starts
//                        empty each rep, so the first pass inserts and the
//                        rest look up. One op is one call, over all threads.
//
//   string_intern_bench                       (all cases, 5 reps, table)
//   string_intern_bench --reps R              (R reps per case)
//   string_intern_bench --case NAME           (one case)
//   string_intern_bench --format csv|table    (output shape)
//   string_intern_bench --record FILE         (write the per-case median and
//                                              spread over the reps as JSON)
//   string_intern_bench --check FILE          (fail when a case is slower than
//                                              the recorded median by more
//                                              than max(3%, its recorded
//                                              spread))
//   string_intern_bench --smoke               (about 2% of the sizes, 1 rep,
//                                              and every result must be
//                                              positive and correct)

#include <bench_cases.h>
#include <bench_record.h>
#include <bench_stats.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <iterator>

namespace {

using dftracer::utils::dstd::StringIntern;

using dftu::bench::elapsed_ns;
using dftu::bench::Stats;
using dftu::bench::summarize;

constexpr std::size_t THREADS = 8;
constexpr std::size_t KNOWN_STRINGS = 4096;
constexpr std::size_t NEW_STRINGS = 200000;

struct Result {
    double total_ns = 0;
    bool correct = true;
};

dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> make_strings(
    std::size_t count) {
    static const char* const DIRS[] = {
        "/p/lustre1/user/run", "/usr/lib/x86_64-linux-gnu", "/scratch/data/ds",
        "/home/worker/.cache", "/mnt/pfs/checkpoints"};
    static const char* const FUNCS[] = {"read",     "write",     "pread64",
                                        "openat",   "fsync",     "H5Dread",
                                        "MPI_Send", "torch.save"};
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
    out.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        dftracer::utils::dstd::String s;
        if (i % 4 == 3) {
            s = dftracer::utils::dstd::fmt<"{}::{}">(FUNCS[i % 8], i);
        } else {
            s = dftracer::utils::dstd::String(
                (dftracer::utils::dstd::PathView(DIRS[i % 5]) /
                 dftracer::utils::dstd::fmt<"part{}">(i / 5) /
                 dftracer::utils::dstd::fmt<"shard_{}.dat">(i))
                    .str());
        }
        out.push_back(std::move(s));
    }
    return out;
}

std::atomic<std::uint64_t> sink{0};

Result get_or_insert_known(std::size_t n) {
    auto strings = make_strings(KNOWN_STRINGS);
    StringIntern table;
    for (const auto& s : strings) table.get_or_insert(s);
    std::uint64_t acc = 0;
    auto start = dftracer::utils::dstd::steady_now();
    for (std::size_t i = 0; i < n; ++i) {
        acc += table.get_or_insert(strings[i & (KNOWN_STRINGS - 1)]);
    }
    Result r;
    r.total_ns = elapsed_ns(start, dftracer::utils::dstd::steady_now());
    r.correct = table.size() == KNOWN_STRINGS;
    sink.fetch_add(acc, std::memory_order_relaxed);
    return r;
}

Result get_or_insert_new(std::size_t n) {
    auto strings = make_strings(n);
    StringIntern table;
    std::uint64_t acc = 0;
    auto start = dftracer::utils::dstd::steady_now();
    for (std::size_t i = 0; i < n; ++i) acc += table.get_or_insert(strings[i]);
    Result r;
    r.total_ns = elapsed_ns(start, dftracer::utils::dstd::steady_now());
    r.correct = table.size() == n;
    sink.fetch_add(acc, std::memory_order_relaxed);
    return r;
}

Result resolve(std::size_t n) {
    auto strings = make_strings(KNOWN_STRINGS);
    StringIntern table;
    dftracer::utils::dstd::Vector<std::uint32_t> ids;
    for (const auto& s : strings) ids.push_back(table.get_or_insert(s));
    std::size_t bytes = 0;
    auto start = dftracer::utils::dstd::steady_now();
    for (std::size_t i = 0; i < n; ++i) {
        bytes += table.resolve(ids[i & (KNOWN_STRINGS - 1)]).size();
    }
    Result r;
    r.total_ns = elapsed_ns(start, dftracer::utils::dstd::steady_now());
    std::size_t expected = 0;
    for (std::size_t i = 0; i < n; ++i) {
        expected += strings[i & (KNOWN_STRINGS - 1)].size();
    }
    r.correct = bytes == expected;
    return r;
}

Result get_or_insert_mt8(std::size_t n) {
    auto strings = make_strings(KNOWN_STRINGS);
    StringIntern table;
    const std::size_t per_thread = n / THREADS;
    std::atomic<std::size_t> ready{0};
    std::atomic<bool> go{false};
    std::atomic<std::uint64_t> total{0};
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Thread> threads;
    for (std::size_t t = 0; t < THREADS; ++t) {
        threads.emplace_back([&, t] {
            ready.fetch_add(1);
            while (!go.load(std::memory_order_acquire)) {
            }
            std::uint64_t acc = 0;
            for (std::size_t i = 0; i < per_thread; ++i) {
                acc += table.get_or_insert(
                    strings[(i + t * 509) & (KNOWN_STRINGS - 1)]);
            }
            total.fetch_add(acc, std::memory_order_relaxed);
        });
    }
    while (ready.load() < THREADS) {
    }
    auto start = dftracer::utils::dstd::steady_now();
    go.store(true, std::memory_order_release);
    for (auto& th : threads) th.join();
    Result r;
    r.total_ns = elapsed_ns(start, dftracer::utils::dstd::steady_now());
    r.correct = table.size() == KNOWN_STRINGS;
    sink.fetch_add(total.load(), std::memory_order_relaxed);
    return r;
}

using Case = dftu::bench::OpsCase<Result>;

std::size_t per_thread(std::size_t n) { return (n / THREADS) * THREADS; }

dftracer::utils::dstd::Vector<Case> make_cases() {
    using dftu::bench::exact_ops;
    static constexpr Case CASES[] = {
        {"get_or_insert_known", 20000000, get_or_insert_known, exact_ops},
        {"get_or_insert_new", NEW_STRINGS, get_or_insert_new, exact_ops},
        {"resolve", 50000000, resolve, exact_ops},
        {"get_or_insert_mt8", 16000000, get_or_insert_mt8, per_thread},
    };
    return dftracer::utils::dstd::Vector<Case>(std::begin(CASES),
                                               std::end(CASES));
}

constexpr double CHECK_MIN_PCT = 3.0;

struct Recorded {
    dftracer::utils::dstd::String name;
    double median = 0.0;
    double spread_pct = 0.0;

    static void print(std::FILE* f, const Recorded& r) {
        std::fprintf(f, "\"median\": %.3f, \"spread_pct\": %.3f", r.median,
                     r.spread_pct);
    }

    static bool parse(dftracer::utils::dstd::CStringView line,
                      char (&name)[128], Recorded& r) {
        return std::sscanf(line.c_str(),
                           " \"%127[^\"]\": {\"median\": %lf, \"spread_pct\": "
                           "%lf",
                           name, &r.median, &r.spread_pct) == 3;
    }

    static bool is_worse(const Recorded& n, const Recorded& b) {
        double allowed = std::max(CHECK_MIN_PCT, b.spread_pct);
        double change = (n.median / b.median - 1.0) * 100.0;
        bool bad = change > allowed;
        std::fprintf(stderr,
                     "check %-24s %8.1f vs %8.1f ns (%+.1f%%, allowed "
                     "%.1f%%) %s\n",
                     n.name.c_str(), n.median, b.median, change, allowed,
                     bad ? "SLOWER" : "ok");
        return bad;
    }
};

// The reps of one case.
struct Reps {
    dftracer::utils::dstd::Vector<double> per_op;

    void add(const Result& r, double ops) {
        per_op.push_back(r.total_ns / ops);
    }
};

int run(dftracer::utils::dstd::Span<const Case> cases,
        const dftu::bench::CaseArgs& args) {
    dftracer::utils::dstd::Vector<Recorded> rows;
    if (args.csv) {
        std::printf("name,median_ns_per_op,min,max,spread_pct\n");
    } else {
        std::printf("string_intern_bench threads=%zu reps=%d%s\n", THREADS,
                    args.reps, args.smoke ? " smoke" : "");
        std::printf(
            "| case | median ns/op | min | max | spread %% |\n"
            "|---|---|---|---|---|\n");
    }
    const int failures = dftu::bench::run_cases<Reps>(
        cases, args, [&](const Case& c, const Reps& reps) {
            Stats s = summarize(reps.per_op);
            rows.push_back({c.name, s.median, s.spread_pct});
            if (args.csv) {
                std::printf("%s,%.3f,%.3f,%.3f,%.1f\n", c.name, s.median, s.min,
                            s.max, s.spread_pct);
            } else {
                std::printf("| %s | %.1f | %.1f | %.1f | %.1f |\n", c.name,
                            s.median, s.min, s.max, s.spread_pct);
            }
        });
    return dftu::bench::finish_record<Recorded>(failures == 0 ? 0 : 1,
                                                args.record, args.check, rows);
}

}  // namespace

int main(int argc, char** argv) {
    return dftu::bench::case_main(argc, argv, "string_intern_bench",
                                  make_cases(), run);
}
