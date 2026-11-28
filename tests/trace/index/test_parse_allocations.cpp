// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

using namespace dftracer::utils;

namespace {

constexpr int FILES = 8;
constexpr int EVENTS = 4000;
constexpr double MAX_PER_EVENT = 8.0;
constexpr double MAX_PER_FILE = 2051.0;

dstd::String write_trace(dstd::CStringView dir, int n, int events = EVENTS) {
    dstd::String out;
    out += "[\n";
    for (int i = 0; i < events; ++i)
        dstd::fmt_append<
            "{\"id\":{},\"name\":\"read\",\"cat\":\"POSIX\",\"pid\":{},\"tid\":"
            "1,\"ph\":1,\"ts\":{},\"dur\":3,\"args\":{\"fname\":\"/data/"
            "file_number_{}_{}\",\"size\":{},\"hhash\":\"a1b2c3d4e5f60718\","
            "\"level\":{}}}\n">(out, i, 1 + i % 4, 1000 + i * 10, n, i % 37,
                                i % 4096, i % 3);
    out += "]\n";
    return dftu_utils_test::write_gz_trace(
        dstd::String(dir) + "/t" + dstd::String(dstd::to_string(n)) + ".pfw.gz",
        out);
}

struct PoolCount {
    trace::index::build::IndexBuildBatchResult result;
    decltype(memory::detail::debug_allocation_count()) pool;
};

// Builds `files` on four workers and counts the pool allocations of the build.
PoolCount build_counting_pool(dstd::Span<const dstd::String> files,
                              dstd::CStringView index_dir,
                              dstd::StringView name) {
    Runtime rt(4);
    PoolCount out;
    const auto pool_before = memory::detail::debug_allocation_count();
    auto task = coro::with_scope([&](coro::Scope&) -> coro::CoroTask<void> {
        auto config =
            dstd::make_shared<trace::index::build::IndexBuildBatchConfig>();
        config->file_paths.assign(files.begin(), files.end());
        config->index_dir = dstd::String(index_dir);
        config->parallelism = 4;
        out.result = co_await trace::index::build::BatchBuilder::process(
            std::move(config));
    });
    dftu_utils_test::ok(rt.submit(std::move(task), name).wait());
    out.pool = memory::detail::debug_allocation_count() - pool_before;
    REQUIRE(out.pool > 0);
    rt.shutdown();
    return out;
}

}  // namespace

TEST_SUITE("IndexParseAllocations") {
    TEST_CASE("the index parse makes few global allocations per event") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::String> files;
        for (int i = 0; i < FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i));

        const auto [result, pool] =
            build_counting_pool(files, env.dir() + "/idx", "parse-allocations");

        REQUIRE(result.indexed == FILES);
        const double per_event = static_cast<double>(pool) / (FILES * EVENTS);
        MESSAGE("global allocations per event: " << per_event);
        CHECK(per_event < MAX_PER_EVENT);
    }

    TEST_CASE(
        "a fresh build of many small files makes few allocations "
        "per file") {
        // Small files make the per-file work count. A fresh file id has
        // nothing to clear, so it must allocate nothing for clears.
        constexpr int SMALL_FILES = 64;
        constexpr int SMALL_EVENTS = 500;
        dftu_utils_test::TestEnvironment env(10);
        dstd::Vector<dstd::String> files;
        for (int i = 0; i < SMALL_FILES; ++i)
            files.emplace_back(write_trace(env.dir(), i, SMALL_EVENTS));

        const auto [result, pool] = build_counting_pool(
            files, env.dir() + "/idx", "parse-allocations-small");

        REQUIRE(result.indexed == SMALL_FILES);
        const double per_file = static_cast<double>(pool) / SMALL_FILES;
        MESSAGE("global allocations per file: " << per_file);
        CHECK(per_file < MAX_PER_FILE);
    }
}
