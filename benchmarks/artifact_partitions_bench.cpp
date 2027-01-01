// SPDX-License-Identifier: MIT
// Benchmark: many processes that each save one partition of a table into one
// `.dfa` artifact.
//
// Cases:
//   small100   100 processes that start together, each with 100 rows
//   small1000  the same with 1,000 processes
//   large8     8 processes, each with an eighth of a large table
//   whole      one process that saves the same large table at once
//
// The table has the wall time from the start of the processes to the last
// commit, the longest commit of one process, which is mostly its wait for the
// lock, the size of the artifact with its part files, that size after
// `compact`, and the time of the compact. A process of large8 gets an eighth of
// the threads. The files stay in the page cache of one host, so the syncs and
// the locks of a shared file system are not in these times.
//
//   artifact_partitions_bench [--smoke] [--reps R] [--case NAME]
//   (--smoke: few processes and rows, one repetition, the rows are counted)

#include <bench_cases.h>
#include <bench_ok.h>
#include <bench_stats.h>
#include <dftracer/utils/artifact/artifact.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/runtime/runtime.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <random>

using namespace dftracer::utils;

namespace {

using dataframe::DataFrame;
using dataframe::Series;
using dftu::bench::ok;

struct Case {
    const char* name;
    std::uint64_t processes;
    std::int64_t rows;
    std::uint64_t smoke_processes;
    std::int64_t smoke_rows;
};

constexpr std::int64_t LARGE_ROWS = 8'000'000;
constexpr std::int64_t SMOKE_ROWS = 800'000;

DataFrame numbers(std::int64_t rows) {
    std::mt19937_64 random(42);
    dstd::Vector<std::int64_t> ids;
    dstd::Vector<std::int64_t> sizes;
    for (std::int64_t i = 0; i < rows; ++i) {
        ids.push_back(static_cast<std::int64_t>(random()));
        sizes.push_back(static_cast<std::int64_t>(random() % 5000));
    }
    DataFrame out;
    out.names = {dstd::SharedString("id"), dstd::SharedString("size")};
    out.columns.push_back(Series::flat_i64(ids.data(), rows));
    out.columns.push_back(Series::flat_i64(sizes.data(), rows));
    return out;
}

/// What a process tells its parent.
struct Report {
    double commit_ms = 0;
    double value = 0;
};

/// Runs `body` in `count` child processes that start together, and gives what
/// they return. The parent never makes a runtime, which a child cannot use.
dstd::Vector<Report> run_children(std::uint64_t count,
                                  dstd::FunctionRef<Report(std::uint64_t)> body,
                                  double& wall_ms) {
    int start[2];
    int reports[2];
    if (::pipe(start) != 0 || ::pipe(reports) != 0) std::exit(1);
    dstd::Vector<pid_t> children;
    std::fflush(stdout);
    for (std::uint64_t i = 0; i < count; ++i) {
        const pid_t child = ::fork();
        if (child < 0) std::exit(1);
        if (child == 0) {
            ::close(start[1]);
            ::close(reports[0]);
            char none = 0;
            const bool is_started = ::read(start[0], &none, 1) == 0;
            const Report report = body(i);
            const bool is_told = ::write(reports[1], &report, sizeof report) ==
                                 static_cast<ssize_t>(sizeof report);
            ::_exit(is_started && is_told ? 0 : 1);
        }
        children.push_back(child);
    }
    ::close(start[0]);
    ::close(reports[1]);
    dstd::Vector<Report> out;
    wall_ms = 1e3 * dftu::bench::seconds([&] {
                  ::close(start[1]);
                  Report report;
                  while (::read(reports[0], &report, sizeof report) ==
                         static_cast<ssize_t>(sizeof report))
                      out.push_back(report);
              });
    ::close(reports[0]);
    for (const pid_t child : children) {
        int status = 0;
        ::waitpid(child, &status, 0);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            std::fprintf(stderr, "a process failed\n");
            std::exit(1);
        }
    }
    return out;
}

std::uint64_t bytes_below(const dstd::Path& folder) {
    std::uint64_t sum = 0;
    ok(dstd::fs::walk(folder,
                      [&](dstd::PathView path, dstd::fs::FileKind kind) {
                          if (kind == dstd::fs::FileKind::File)
                              sum += ok(dstd::fs::file_size(path));
                          return dstd::fs::WalkAction::Continue;
                      }));
    return sum;
}

struct Run {
    double wall_ms = 0;
    double longest_commit_ms = 0;
    double compact_ms = 0;
    std::uint64_t bytes = 0;
    std::uint64_t compact_bytes = 0;
    bool is_right = true;
};

Run run_case(const Case& c, bool is_smoke, const dstd::Path& dir) {
    const std::uint64_t processes = is_smoke ? c.smoke_processes : c.processes;
    const std::int64_t rows = is_smoke ? c.smoke_rows : c.rows;
    const DataFrame frame =
        numbers(rows / static_cast<std::int64_t>(processes));
    const dstd::Path path = dir / "events.dfa";
    const std::size_t threads = std::max<std::size_t>(
        1, dstd::Thread::hardware_concurrency() / processes);
    Run out;
    const auto reports = run_children(
        processes,
        [&](std::uint64_t i) {
            configure_default_runtime({.threads = threads});
            auto writer = ok(artifact::Writer::open(path));
            artifact::TableOptions options;
            if (processes > 1) {
                options.partition = i;
                options.num_partitions = processes;
            }
            ok(writer.add_table("events", frame, options));
            Report report;
            report.commit_ms =
                1e3 * dftu::bench::seconds([&] { ok(writer.commit()); });
            return report;
        },
        out.wall_ms);
    for (const Report& r : reports)
        out.longest_commit_ms = std::max(out.longest_commit_ms, r.commit_ms);
    out.bytes = bytes_below(dir);
    double unused = 0;
    const auto compacted = run_children(
        1,
        [&](std::uint64_t) {
            Report report;
            report.commit_ms = 1e3 * dftu::bench::seconds(
                                         [&] { ok(artifact::compact(path)); });
            const auto plan =
                ok(ok(artifact::File::open(path)).table("events"));
            report.value = static_cast<double>(
                ok(default_runtime().block_on(plan.collect())).num_rows());
            return report;
        },
        unused);
    out.compact_ms = compacted[0].commit_ms;
    out.is_right = reports.size() == processes &&
                   compacted[0].value == static_cast<double>(rows);
    out.compact_bytes = ok(dstd::fs::file_size(path));
    ok(dstd::fs::remove_all(dir));
    ok(dstd::fs::create_directories(dir));
    return out;
}

int run_all(dstd::Span<const Case> cases, const dftu::bench::CaseArgs& args) {
    const dstd::Path dir =
        dstd::fs::temp_directory() /
        dstd::fmt<"artifact_partitions_bench.{}">(::getpid());
    ok(dstd::fs::create_directories(dir));
    bool is_right = true;
    std::printf("%-10s %10s %8s %12s %12s %12s %12s\n", "case", "ms", "spread",
                "commit ms", "bytes", "compacted", "compact ms");
    for (const Case& c : cases) {
        dstd::Vector<double> walls;
        dstd::Vector<double> commits;
        dstd::Vector<double> compacts;
        Run last;
        for (int r = 0; r < args.reps; ++r) {
            last = run_case(c, args.smoke, dir);
            is_right = is_right && last.is_right;
            walls.push_back(last.wall_ms);
            commits.push_back(last.longest_commit_ms);
            compacts.push_back(last.compact_ms);
        }
        const auto wall = dftu::bench::summarize(std::move(walls));
        std::printf("%-10s %10.1f %7.1f%% %12.1f %12llu %12llu %12.1f\n",
                    c.name, wall.median, wall.spread_pct,
                    dftu::bench::median(std::move(commits)),
                    static_cast<unsigned long long>(last.bytes),
                    static_cast<unsigned long long>(last.compact_bytes),
                    dftu::bench::median(std::move(compacts)));
        std::fflush(stdout);
    }
    ok(dstd::fs::remove_all(dir));
    if (!is_right) std::fprintf(stderr, "wrong result\n");
    return is_right ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    return dftu::bench::case_main(
        argc, argv, "artifact_partitions_bench",
        dstd::Vector<Case>{{"small100", 100, 10'000, 8, 800},
                           {"small1000", 1000, 100'000, 16, 1600},
                           {"large8", 8, LARGE_ROWS, 4, SMOKE_ROWS},
                           {"whole", 1, LARGE_ROWS, 1, SMOKE_ROWS}},
        run_all);
}
