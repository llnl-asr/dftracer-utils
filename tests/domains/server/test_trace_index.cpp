// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/index_fold_driver.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/internal/utils.h>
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

TEST_CASE("TraceIndex - damaged files are named and the others served") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const auto good = dftu_utils_test::create_pfw_gz(env, 50, 1);
    const auto damaged = dftu_utils_test::create_pfw_gz(env, 50, 2);
    const auto text = env.dir() / "text.pfw.gz";
    REQUIRE(!good.empty());
    auto bytes = dstd::fs::read_file(damaged);
    REQUIRE(bytes.has_value());
    (*bytes)[bytes->size() / 2] ^= 0x55;
    REQUIRE(dstd::fs::write_file(damaged, *bytes).has_value());
    REQUIRE(dstd::fs::write_file(text, dstd::String(4096, 'x')).has_value());

    const auto check_index = [&](TraceIndex& index) {
        CHECK(index.file_count() == 3);
        REQUIRE(index.indexed_files().size() == 1);
        const auto* served = index.find_file(good);
        REQUIRE(served);
        CHECK(served->error.empty());
        CHECK(served->has_bloom_data);
        const auto check_error = [&](dstd::PathView file,
                                     dstd::StringView why) {
            const auto* info = index.find_file(file);
            REQUIRE(info);
            CAPTURE(info->error);
            CHECK_FALSE(info->has_bloom_data);
            CHECK(dftu_utils_test::has(info->error, file.str()));
            CHECK(dftu_utils_test::has(info->error, why));
        };
        check_error(damaged, "is damaged");
        check_error(text, "is not gzip");
    };
    for (int start = 0; start < 2; ++start) {
        CAPTURE(start);
        with_index(env.dir(), check_index);
    }

    // The next start reads the file that got well.
    REQUIRE(dstd::fs::copy_file(good, damaged, dstd::fs::CopyMode::Overwrite)
                .has_value());
    with_index(env.dir(), [&](TraceIndex& index) {
        const auto* info = index.find_file(damaged);
        REQUIRE(info);
        CHECK(info->error.empty());
        CHECK(index.indexed_files().size() == 2);
    });
}

namespace {

// Counts the files whose first chunk a build parses while it lives. The count
// stays 0 in a build with no test probes.
class ParseCount {
   public:
    ParseCount() {
        g_files = 0;
#if DFTRACER_UTILS_TEST_PROBES
        trace::index::build::g_parse_probe.store([](std::size_t chunk) {
            if (chunk == 0) ++g_files;
        });
#endif
    }
    ~ParseCount() {
#if DFTRACER_UTILS_TEST_PROBES
        trace::index::build::g_parse_probe.store(nullptr);
#endif
    }
    ParseCount(const ParseCount&) = delete;
    ParseCount& operator=(const ParseCount&) = delete;

    int count() const { return g_files; }

   private:
    inline static std::atomic<int> g_files{0};
};

}  // namespace

TEST_CASE("TraceIndex - each damaged file is built once") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const auto good = dftu_utils_test::create_pfw_gz(env, 50, 1);
    REQUIRE(!good.empty());
    const dstd::String whole = dftu_utils_test::ok(dstd::fs::read_file(good));
    dstd::String bad = whole;
    bad[bad.size() / 2] ^= 0x55;
    dstd::Vector<dstd::Path> damaged;
    for (int i = 0; i < 3; ++i) {
        damaged.push_back(env.dir() / dstd::fmt<"damaged_{}.pfw.gz">(i));
        REQUIRE(dstd::fs::write_file(damaged.back(), whole + bad).has_value());
    }
    const ParseCount parsed;
    with_index(env.dir(), [&](TraceIndex& index) {
        CHECK(index.indexed_files().size() == 1);
        for (const dstd::Path& path : damaged) {
            const auto* info = index.find_file(path);
            REQUIRE(info);
            CAPTURE(info->error);
            CHECK_FALSE(info->has_bloom_data);
            for (const dstd::Path& other : damaged)
                CHECK(dftu_utils_test::has(info->error, other.str()) ==
                      (other == path));
        }
    });
#if DFTRACER_UTILS_TEST_PROBES
    CHECK(parsed.count() == 4);
#endif
}

TEST_CASE("TraceIndex - an empty trace is served with no error") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const auto good = dftu_utils_test::create_pfw_gz(env, 50, 1);
    REQUIRE(!good.empty());
    const dstd::Path no_bytes = env.dir() / "no_bytes.pfw.gz";
    const dstd::Path no_events = env.dir() / "no_events.pfw.gz";
    REQUIRE(dstd::fs::write_file(no_bytes, "").has_value());
    dftu_utils_test::write_gz_trace(no_events, "");
    const dstd::Path bad = env.dir() / "bad.pfw.gz";
    REQUIRE(dstd::fs::write_file(bad, dstd::String(500, 'x')).has_value());
    for (int start = 0; start < 2; ++start) {
        CAPTURE(start);
        with_index(env.dir(), [&](TraceIndex& index) {
            CHECK(index.indexed_files().size() == 3);
            for (const dstd::Path& path : {good, no_bytes, no_events}) {
                const auto* info = index.find_file(path);
                REQUIRE(info);
                CHECK(info->error.empty());
                CHECK(info->has_bloom_data);
            }
            const auto* info = index.find_file(bad);
            REQUIRE(info);
            CHECK(dftu_utils_test::has(info->error, bad.str()));
        });
    }
}

TEST_CASE("TraceIndex - a table beside a trace is served at each start") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    REQUIRE(!dftu_utils_test::create_pfw_gz(env, 50, 1).empty());
    const dstd::Path table = env.dir() / "table.pfw.gz";
    dftu_utils_test::write_gz_trace(
        table,
        R"({"name":"dftu.table","cat":"dftu","pid":0,"tid":0,"ts":0,"ph":4,)"
        R"("args":{"format":"dftu.table","format_version":1,"table":"t",)"
        R"("nrows":1,"index":[],"index_names":[],"fields":[{"name":"i",)"
        R"("dtype":"int64"}],"meta":{}}})"
        "\n"
        R"({"name":"t","cat":"dftu","ts":1,"ph":3,"pid":0,"tid":0,)"
        R"("args":{"i":1}})"
        "\n");
    for (int start = 0; start < 2; ++start) {
        CAPTURE(start);
        with_index(env.dir(), [&](TraceIndex& index) {
            const auto* info = index.find_file(table);
            REQUIRE(info);
            CHECK(info->error == "");
            CHECK(index.indexed_files().size() == 2);
        });
    }
}

TEST_CASE("TraceIndex - a damaged table header fails only its own file") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const dstd::Path trace(dftu_utils_test::create_pfw_gz(env, 50, 1));
    REQUIRE(!trace.empty());
    const dstd::Path table = env.dir() / "table.pfw.gz";
    dftu_utils_test::write_gz_trace(
        table, R"({"name":"dftu.table","ph":4,"args":{"format":"other"}})"
               "\n");
    with_index(env.dir(), [&](TraceIndex& index) {
        const auto* bad = index.find_file(table);
        REQUIRE(bad);
        CHECK(bad->error.find("claims dftu.table") != dstd::String::npos);
        const auto* good = index.find_file(trace);
        REQUIRE(good);
        CHECK(good->error == "");
        CHECK(index.indexed_files().size() == 1);
    });
}

TEST_CASE("TraceIndex - an index that cannot be written fails its files") {
    dftu_utils_test::TestEnvironment env(100);
    REQUIRE(env.is_valid());
    const dstd::Path files[] = {dftu_utils_test::create_pfw_gz(env, 50, 1),
                                dftu_utils_test::create_pfw_gz(env, 50, 2)};
    // A file where the folder of the index goes.
    const dstd::Path root =
        trace::internal::determine_index_path(files[0], env.dir());
    REQUIRE(dstd::fs::write_file(root, "x").has_value());
    const ParseCount parsed;
    with_index(env.dir(), [&](TraceIndex& index) {
        CHECK(index.indexed_files().empty());
        for (const dstd::Path& path : files) {
            const auto* info = index.find_file(path);
            REQUIRE(info);
            CAPTURE(info->error);
            // The store names the real path, which a link can change.
            CHECK(dftu_utils_test::has(info->error, root.view().filename()));
        }
    });
#if DFTRACER_UTILS_TEST_PROBES
    CHECK(parsed.count() == 0);
#endif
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
