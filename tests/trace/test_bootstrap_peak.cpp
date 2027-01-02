// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/open_extent.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <testing_utilities.h>
#include <trace/bootstrap_test_common.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <sstream>

using namespace dftracer::utils;

namespace {

constexpr std::size_t PEAK_WORKERS = 8;
constexpr std::size_t FEW_WORKERS = 2;
// Small, so each worker fills its staged index buffer within a few files and
// 64 files hold as many buffered bytes as 256.
constexpr std::size_t SINK_LIMIT = std::size_t{256} << 10;
constexpr std::size_t DICT_SAMPLE_LIMIT = std::size_t{256} << 10;
// What a worker may hold to parse a file, whatever the file.
constexpr std::size_t PER_WORKER_BUDGET = std::size_t{24} << 20;
// What the whole bootstrap holds at PEAK_WORKERS, whatever the files.
constexpr std::size_t PEAK_BUDGET = std::size_t{128} << 20;
constexpr int PEAK_FILES = 16;
constexpr int MANY_FILES = 256;
constexpr int FEW_FILES = 64;
// A file of about 1.3 MiB inflated is more than one parse piece.
constexpr int BIG_EVENTS = 2000;
constexpr std::size_t NOTE_BYTES = 600;

dstd::String big_trace_text() {
    dftu_utils_test::TextOut out;
    const dstd::String note(NOTE_BYTES, 'x');
    out << "[\n";
    for (int i = 0; i < BIG_EVENTS; ++i) {
        out << R"({"id":)" << i << R"(,"name":"op)" << i % 40
            << R"(","cat":"POSIX","pid":)" << 1 + i % 7 << R"(,"tid":)"
            << 10 + i % 5 << R"(,"ph":1,"ts":)" << 1000 + i * 10 << R"(,"dur":)"
            << 3 + i % 50 << R"(,"args":{"fname":"/data/d)" << i % 9 << "/f"
            << (i * 31) % 700 << R"(","size":)" << (i * 17) % 4096;
        out << R"(,"note":")" << note << R"("}})" << "\n";
    }
    out << "]\n";
    return out.str();
}

// Every file has the same text, so a run spends its time in the bootstrap and
// not in making the input.
dstd::Path write_big_trace(dstd::PathView dir, int n) {
    static const dstd::String text = big_trace_text();
    return dftu_utils_test::write_gz_trace(
        dstd::PathView(dir) / dstd::fmt<"b{:04}.pfw.gz">(n), text);
}

// The most live bytes above the start that the memory manager reports each
// time a worker finishes parsing a piece, while `run` goes.
template <class Fn>
std::size_t peak_live(Fn&& run) {
    trace::index::build::g_parse_peak_live.store(0);
    trace::index::build::g_probe_parse.store(true);
    const auto base = memory::detail::Manager::get().stats().live;
    run();
    trace::index::build::g_probe_parse.store(false);
    const auto top = trace::index::build::g_parse_peak_live.load();
    return top > base ? top - base : 0;
}

std::int64_t total_of(const dataframe::DataFrame& df) {
    std::int64_t total = 0;
    for (const auto& [name, n] : bootstrap_test::counts(df)) total += n;
    return total;
}

constexpr const char* FILES_ENV = "DFTRACER_UTILS_TEST_BOOTSTRAP_FILES";

struct BootstrapRun {
    std::size_t peak = 0;
    std::int64_t events = 0;
};

// One bootstrap of `files` big files in a new process of this binary.
BootstrapRun run_bootstrap(int files) {
    ::setenv(FILES_ENV, dstd::to_string(files).c_str(), 1);
    const auto child = fresh_process::run("one bootstrap of big files");
    ::unsetenv(FILES_ENV);
    REQUIRE(child.ok());
    BootstrapRun out;
    const auto at = child.output.find("PEAK ");
    REQUIRE(at != dstd::String::npos);
    unsigned long long peak = 0;
    long long events = 0;
    REQUIRE(std::sscanf(child.output.c_str() + at, "PEAK %llu EVENTS %lld",
                        &peak, &events) == 2);
    out.peak = static_cast<std::size_t>(peak);
    out.events = events;
    return out;
}

}  // namespace

TEST_SUITE("BootstrapPeak") {
    TEST_CASE("the peak grows by a fixed budget for each extra worker") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < PEAK_FILES; ++i)
            files.push_back(write_big_trace(env.dir(), i));

        const auto limit =
            trace::index::build::g_max_sink_bytes.exchange(SINK_LIMIT);
        dataframe::DataFrame few_df, many_df;
        configure_default_runtime({.threads = FEW_WORKERS, .eager = true});
        const auto few_peak = peak_live([&] {
            few_df =
                bootstrap_test::count_by_name(files, env.dir() / "idx_few");
        });
        configure_default_runtime({.threads = PEAK_WORKERS, .eager = true});
        const auto many_peak = peak_live([&] {
            many_df =
                bootstrap_test::count_by_name(files, env.dir() / "idx_many");
        });
        trace::index::build::g_max_sink_bytes.store(limit);
        MESSAGE("peak live bytes: " << FEW_WORKERS << " workers " << few_peak
                                    << ", " << PEAK_WORKERS << " workers "
                                    << many_peak);

        CHECK(few_peak > 0);
        CHECK(many_peak <=
              few_peak + (PEAK_WORKERS - FEW_WORKERS) * PER_WORKER_BUDGET);
        CHECK(bootstrap_test::counts(few_df) ==
              bootstrap_test::counts(many_df));
        CHECK(total_of(many_df) == PEAK_FILES * BIG_EVENTS);
        CHECK_FALSE(memory::detail::Manager::get().leaked());
    }

    // Run by the case below in a new process, as what an earlier run leaves
    // behind moves the next run's peak.
    TEST_CASE("one bootstrap of big files" * doctest::skip()) {
        fresh_process::announce();
        const auto n = common::Env::get<int>(FILES_ENV);
        REQUIRE(n.has_value());
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < *n; ++i)
            files.push_back(write_big_trace(env.dir(), i));
        trace::index::build::g_max_sink_bytes.store(SINK_LIMIT);
        dftracer::utils::store::engine::g_dict_sample_bytes.store(
            DICT_SAMPLE_LIMIT);
        configure_default_runtime({.threads = PEAK_WORKERS, .eager = true});
        dataframe::DataFrame df;
        const auto peak = peak_live([&] {
            df = bootstrap_test::count_by_name(files, env.dir() / "idx");
        });
        std::fprintf(stderr, "PEAK %zu EVENTS %lld\n", peak,
                     static_cast<long long>(total_of(df)));
    }

    TEST_CASE("big files peak the same for 64 files and for 256") {
        const auto large = run_bootstrap(MANY_FILES);
        auto small = run_bootstrap(FEW_FILES);
        // On a busy host the short run may end before all workers are busy.
        for (int again = 0;
             again < 2 && small.peak + PER_WORKER_BUDGET <= large.peak;
             ++again) {
            const auto next = run_bootstrap(FEW_FILES);
            CHECK(next.events == FEW_FILES * BIG_EVENTS);
            small.peak = std::max(small.peak, next.peak);
        }
        MESSAGE("peak live bytes: 64 files " << small.peak << ", 256 files "
                                             << large.peak);

        const auto gap = large.peak > small.peak ? large.peak - small.peak
                                                 : small.peak - large.peak;
        CHECK(small.peak > 0);
        CHECK(gap < PER_WORKER_BUDGET);
        CHECK(large.peak < PEAK_BUDGET);
        CHECK(small.events == FEW_FILES * BIG_EVENTS);
        CHECK(large.events == MANY_FILES * BIG_EVENTS);
    }
}
