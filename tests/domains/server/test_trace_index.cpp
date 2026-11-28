// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <doctest/doctest.h>
#include <task_result.h>
#include <testing_utilities.h>

#include <atomic>

using namespace dftracer::utils;
using namespace dftracer::utils::domains::server;

// Initializes a TraceIndex over `dir` on a runtime, and calls `check` with it.
template <class Check>
static void with_index(dstd::PathView dir, Check check) {
    Runtime rt(2);
    auto body = [&]() -> coro::CoroTask<void> {
        const dstd::Path folder(dir);
        TraceIndex index(folder, folder);
        auto initialized = co_await index.initialize();
        CHECK(initialized.has_value());
        check(index);
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(body()));
}

// ============================================================================
// TraceIndex - file discovery
// ============================================================================

TEST_CASE("TraceIndex - discovers .pfw.gz files") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());

    auto file1 = dftu_utils_test::create_pfw_gz(env, 50, 1);
    auto file2 = dftu_utils_test::create_pfw_gz(env, 100, 2);
    REQUIRE(!file1.empty());
    REQUIRE(!file2.empty());

    std::atomic<bool> success{false};
    std::size_t file_count = 0;

    with_index(env.dir().str(), [&](TraceIndex& index) {
        file_count = index.file_count();
        if (file_count >= 2) {
            success.store(true);
        }
    });
    CHECK(success.load());
    CHECK(file_count >= 2);
}

TEST_CASE("TraceIndex - find_file by path") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());

    auto file = dftu_utils_test::create_pfw_gz(env, 50, 1);
    REQUIRE(!file.empty());

    std::atomic<bool> found{false};
    dstd::Path found_path;

    with_index(env.dir().str(), [&](TraceIndex& index) {
        auto* info = index.find_file(dstd::String(dstd::String(file.str())));
        if (info != nullptr) {
            found.store(true);
            found_path = info->path;
        }
    });
    CHECK(found.load());
    CHECK(found_path == file.str());
}

TEST_CASE("TraceIndex - find_file returns nullptr for missing file") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());

    auto file = dftu_utils_test::create_pfw_gz(env, 50, 1);
    REQUIRE(!file.empty());

    std::atomic<bool> is_null{false};

    with_index(env.dir().str(), [&](TraceIndex& index) {
        auto* info = index.find_file("/nonexistent/path.pfw.gz");
        if (info == nullptr) {
            is_null.store(true);
        }
    });
    CHECK(is_null.load());
}

TEST_CASE("TraceIndex - file_at by index") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());

    auto file = dftu_utils_test::create_pfw_gz(env, 50, 1);
    REQUIRE(!file.empty());

    std::atomic<bool> success{false};

    with_index(env.dir().str(), [&](TraceIndex& index) {
        REQUIRE(index.file_count() >= 1);
        auto* info = index.file_at(0);
        if (info != nullptr && !info->path.empty()) {
            success.store(true);
        }

        // Out of range returns nullptr
        auto* bad = index.file_at(999);
        REQUIRE(bad == nullptr);
    });
    CHECK(success.load());
}

TEST_CASE("TraceIndex - empty directory") {
    auto dir = dftu_utils_test::make_unique_test_path("trace_index_empty");
    REQUIRE(dstd::fs::create_directories(dir).has_value());

    std::atomic<std::size_t> count{999};

    with_index(dir.str(),
               [&](TraceIndex& index) { count.store(index.file_count()); });
    CHECK(count.load() == 0);

    dstd::fs::remove_all(dir).discard();
}

TEST_CASE("TraceIndex - directory and index_dir accessors") {
    TraceIndex index(dstd::Path("/some/dir"), dstd::Path("/some/index"));

    CHECK(index.directory().str() == "/some/dir");
    CHECK(index.index_dir().str() == "/some/index");
    CHECK(index.file_count() == 0);
    CHECK(index.files().empty());
}

TEST_CASE("TraceIndex - genesis output resolves run keys through runs") {
    dftu_utils_test::TestEnvironment env(10);
    REQUIRE(env.is_valid());
    dstd::String text = R"({"gtype":"run","run":"ab","app":"laghos","nodes":4})"
                        "\n";
    for (int i = 0; i < 20; ++i)
        text += R"({"gtype":"func","run":"ab","ts":1,"path":"main;f)" +
                dstd::to_string(i) + R"(","depth":1,"count":2})" + "\n";
    const dstd::Path gz = env.dir() / "genesis.pfw.gz";
    dftu_utils_test::write_gz_trace(gz, text);
    dftracer::utils::trace::index::IndexerOptions o;
    o.index_dir = env.dir().str();
    dftu_utils_test::ok(
        dftu_utils_test::ok(dftracer::utils::trace::index::Indexer::open(
                                {dstd::String(gz.str())}, o))
            .build());

    Runtime rt(2);
    dstd::String schema, app, nodes;
    auto body = [&]() -> coro::CoroTask<void> {
        TraceIndex index(env.dir(), env.dir());
        auto initialized = co_await index.initialize();
        CHECK(initialized.has_value());
        schema = index.record_schema().id;
        app = index.resolve("runs", "run", "app", "ab");
        nodes = index.resolve("runs", "run", "nodes", "ab");
        co_return;
    };
    dftu_utils_test::ok(rt.block_on(body()));
    CHECK(schema == "genesis");
    CHECK(app == "laghos");
    CHECK(nodes == "4");
}
