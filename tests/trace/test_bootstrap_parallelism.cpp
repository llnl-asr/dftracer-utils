// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/open_count.h>
#include <dftracer/utils/store/writer.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>
#include <dftracer/utils/trace/views/view_executor.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/bootstrap_test_common.h>
#include <trace/views/test_view_common.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <sstream>
#include <string>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

namespace {

constexpr int FILES = 96;
constexpr std::size_t WORKERS = 24;
#ifdef DFTRACER_UTILS_VALGRIND_MODE
// A Valgrind build caps every executor at 2 threads (thread_pool_executor.cpp).
constexpr std::size_t RUNNING_WORKERS = 2;
#else
constexpr std::size_t RUNNING_WORKERS = WORKERS;
#endif
constexpr int EVENTS = 1000;

dstd::Path write_trace(dstd::PathView dir, int n, int events = EVENTS) {
    dftu_utils_test::TextOut out;
    out << "[\n";
    for (int i = 0; i < events; ++i) {
        out << R"({"id":)" << i << R"(,"name":"op)" << (i + n) % 7
            << R"(","cat":"POSIX","pid":1,"tid":1,"ph":1,"ts":)"
            << 1000 + i * 10 << R"(,"dur":3,"args":{}})" << "\n";
    }
    out << "]\n";
    return dftu_utils_test::write_gz_trace(
        dstd::PathView(dir) / dstd::fmt<"t{:04}.pfw.gz">(n), out.str());
}

dstd::Vector<dstd::Path> write_traces(dstd::PathView dir) {
    dstd::Vector<dstd::Path> files;
    for (int i = 0; i < FILES; ++i) files.push_back(write_trace(dir, i));
    return files;
}

class LineSink : public ExportSink {
   public:
    void write(dstd::StringView data) override { text.append(data); }
    dstd::String text;

    // A first touch dumps the raw file, array brackets included.
    dstd::Vector<dstd::String> lines() const {
        dstd::Vector<dstd::String> out;
        dftu_utils_test::LineStream in(text);
        for (dstd::String line; in.next(line);)
            if (!line.empty() && line.front() == '{') out.push_back(line);
        std::sort(out.begin(), out.end());
        return out;
    }
};

dstd::Vector<dstd::String> export_lines(dstd::Span<const dstd::Path> files,
                                        dstd::PathView index_dir) {
    const auto view =
        View::from_files(bootstrap_test::view_files_of(files, index_dir));
    LineSink sink;
    dftu_utils_test::ok(default_runtime().block_on(
        coro::named("bootstrap-export",
                    coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
                        dftu_utils_test::ok(co_await view.sink_json(sink));
                    }))));
    return sink.lines();
}

}  // namespace

TEST_SUITE("BootstrapParallelism") {
    TEST_CASE("a cold bootstrap keeps a file in flight per worker") {
        dftu_utils_test::TestEnvironment env(10);
        const auto files = write_traces(env.dir());
        const auto index_dir = env.dir() / "idx";

        configure_default_runtime({.threads = WORKERS, .eager = true});
        REQUIRE(default_runtime().threads() == WORKERS);

        trace::views::detail::bootstrap_counters().reset();
        trace::views::detail::bootstrap_counters().hold_until.store(
            RUNNING_WORKERS);
        const auto store_opens_before =
            dftracer::utils::store::internal::opens();
        const auto cold = bootstrap_test::count_by_name(files, index_dir);
        const auto store_opens =
            dftracer::utils::store::internal::opens() - store_opens_before;
        trace::views::detail::bootstrap_counters().hold_until.store(0);

        CHECK(trace::views::detail::bootstrap_counters().max_in_flight.load() ==
              RUNNING_WORKERS);
        CHECK(store_opens == 1);

        const auto warm = bootstrap_test::count_by_name(files, index_dir);
        CHECK(bootstrap_test::counts(cold) == bootstrap_test::counts(warm));
        std::int64_t total = 0;
        for (const auto& [name, n] : bootstrap_test::counts(cold)) total += n;
        CHECK(total == FILES * EVENTS);
    }

    TEST_CASE("two rejected files report a bootstrap error to the caller") {
        dftu_utils_test::TestEnvironment env(10);
        const dstd::Path files[] = {env.dir() / "a.pfw.gz",
                                    env.dir() / "b.pfw.gz"};
        for (const auto& path : files) {
            dftu_utils_test::FileOut out(path);
            out << "{\"name\":\"read\",\"cat\":\"POSIX\",\"ph\":1}\n";
        }
        configure_default_runtime({.threads = WORKERS, .eager = true});
        auto& counters = trace::views::detail::bootstrap_counters();
        counters.reset();
        counters.hold_until.store(2);
        const auto view = View::from_files(bootstrap_test::view_files_of(
                                               files, env.dir() / "idx"))
                              .group_by({GroupKey::name()})
                              .agg({{AggOp::Count, "", "n"}});
        const auto result = default_runtime().block_on(view.collect());
        counters.hold_until.store(0);
        CHECK(counters.max_in_flight.load() == 2);
        REQUIRE_FALSE(result.has_value());
        CHECK(result.error().message().find("not gzip") !=
              dstd::StringView::npos);
    }

    TEST_CASE("a bootstrap hides older copies only of a file it rebuilds") {
        dftu_utils_test::TestEnvironment env(10);
        constexpr int FEW = 4;
        dstd::Vector<dstd::Path> files;
        for (int i = 0; i < FEW; ++i)
            files.push_back(write_trace(env.dir(), i));
        const auto index_dir = env.dir() / "idx";

        auto& hiding = dftracer::utils::store::engine::g_hiding_publishes;
        hiding.store(0);
        const auto cold = bootstrap_test::count_by_name(files, index_dir);
        CHECK(hiding.load() == 0);

        write_trace(env.dir(), 0, EVENTS / 2);
        const auto rebuilt = bootstrap_test::count_by_name(files, index_dir);
        CHECK(hiding.load() > 0);
        std::int64_t before = 0;
        std::int64_t after = 0;
        for (const auto& [name, n] : bootstrap_test::counts(cold)) before += n;
        for (const auto& [name, n] : bootstrap_test::counts(rebuilt))
            after += n;
        CHECK(before == FEW * EVENTS);
        CHECK(after == FEW * EVENTS - EVENTS / 2);
    }

    TEST_CASE(
        "an export bootstrap opens the store once and equals a warm one") {
        dftu_utils_test::TestEnvironment env(10);
        const auto files = write_traces(env.dir());
        const auto index_dir = env.dir() / "idx";

        configure_default_runtime({.threads = WORKERS, .eager = true});
        const auto store_opens_before =
            dftracer::utils::store::internal::opens();
        const auto cold = export_lines(files, index_dir);
        const auto store_opens =
            dftracer::utils::store::internal::opens() - store_opens_before;
        CHECK(store_opens == 1);
        CHECK(cold.size() == static_cast<std::size_t>(FILES) * EVENTS);

        const auto warm = export_lines(files, index_dir);
        CHECK(cold == warm);
        CHECK(bootstrap_test::counts(
                  bootstrap_test::count_by_name(files, index_dir))
                  .size() == 7);
        CHECK_FALSE(memory::detail::Manager::get().leaked());
    }

    TEST_CASE("a timed schema keeps valid starts in the first pass") {
        dftu_utils_test::ok_ref(trace::index::register_schema(R"(
id: bootstrap_clock
fields:
  bootstrap_start: {type: int, role: time}
)",
                                                              "test"));
        dftu_utils_test::TestEnvironment env(10);
        const auto path = dftu_utils_test::write_gz_trace(
            env.dir() / "timed.pfw.gz", R"({"bootstrap_start":-2}
{"bootstrap_start":0}
{"other":5}
{"bootstrap_start":25}
)");
        auto view = View::from_file(path, env.dir() / "index")
                        .record_schema("bootstrap_clock")
                        .time_bucket(100, 0)
                        .agg({{AggOp::Count, "", "n"}});
        auto& counters = trace::views::detail::bootstrap_counters();
        counters.reset();
        for (int i = 0; i < 2; ++i) {
            const auto frame = dftu_utils_test::ok(view.collect().get());
            REQUIRE(frame.num_rows() == 1);
            CHECK(test_view_common::bnum(frame, 0, "n") == 2);
        }
        CHECK(counters.max_in_flight.load() == 1);
    }
}
