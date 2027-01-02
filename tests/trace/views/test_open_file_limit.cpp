// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/views/view.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_utilities.h>
#include <trace/bootstrap_test_common.h>

#include <cstdint>
#include <cstdlib>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::views;

namespace {

constexpr int FOLDERS = 60;
constexpr int EVENTS = 20;
constexpr std::int64_t TOTAL = FOLDERS * EVENTS;
constexpr int ENOUGH_FILES = 2048;
constexpr int CHILD_TIMEOUT_MS = 300000;
constexpr const char* ROOT_ENV = "DFTRACER_UTILS_TEST_TRACE_ROOT";
constexpr const char* LIMIT_ENV = "DFTRACER_UTILS_TEST_OPEN_FILES";

// Each trace is in its own folder, so each has its own index.
void write_folders(const dstd::Path& root) {
    dftu_utils_test::TextOut text;
    text << "[\n";
    for (int i = 0; i < EVENTS; ++i)
        text << R"({"id":)" << i << R"(,"name":"read","cat":"POSIX","pid":1)"
             << R"(,"tid":1,"ph":"X","ts":)" << i * 10
             << R"(,"dur":5,"args":{"hhash":"a"}})" << "\n";
    for (int i = 0; i < FOLDERS; ++i) {
        const dstd::Path dir = root / dstd::fmt<"f{}">(i);
        dftu_utils_test::require_ok(dstd::fs::create_directories(dir.view()),
                                    "create_directories");
        dftu_utils_test::write_gz_trace(dir / "t.pfw.gz", text.str());
    }
}

View open_view(const dstd::Path& root) {
    return dftu_utils_test::ok(
        default_runtime().block_on(View::from_directory(dstd::Path(root))));
}

// `count` gives the right total, or an error with the cause and a path.
template <class Count>
bool is_right_or_named(const dstd::Path& root, Count&& count) {
    const auto got = count(open_view(root));
    if (got.has_value()) {
        CHECK(*got == TOTAL);
        return true;
    }
    const dstd::String text = got.error().format();
    CAPTURE(text);
    CHECK(text.find("Too many open files") != dstd::String::npos);
    // The error can name the folder by its real path.
    CHECK(text.find(root.view().filename()) != dstd::String::npos);
    return false;
}

dstd::Result<std::int64_t> count_groups(const View& view) {
    auto table = view.group_by({GroupKey::name()})
                     .agg({{AggOp::Count, "", "n"}})
                     .collect()
                     .get();
    if (!table) return dstd::Unexpected(table.error());
    std::int64_t total = 0;
    for (const auto& [name, n] : bootstrap_test::counts(*table)) total += n;
    return total;
}

dstd::Result<std::int64_t> count_rows(const View& view) {
    auto table = view.collect().get();
    if (!table) return dstd::Unexpected(table.error());
    return table->num_rows();
}

// The same count by a plan whose builders read the columns first.
dstd::Result<std::int64_t> count_plan(const View& view) {
    auto table =
        view.lazy()
            .group_by(dstd::Vector<dstd::String>{"name"})
            .agg({dataframe::GroupAgg{dataframe::Agg::Count, "ts", "n"}})
            .collect()
            .get();
    if (!table) return dstd::Unexpected(table.error());
    std::int64_t total = 0;
    for (const auto& [name, n] : bootstrap_test::counts(*table)) total += n;
    return total;
}

// Each event overlaps the first event of every folder.
dstd::Result<std::int64_t> count_overlaps(const View& view) {
    const View pairs = view.duql(
        "let t = where id == 0 | select ts, dur, tid, who = hhash; "
        "where dur == 5 | derive ts = 0 | "
        "lookup t on tid overlap | select tid, who");
    auto table = pairs.collect().get();
    if (!table) return dstd::Unexpected(table.error());
    return table->num_rows() / FOLDERS;
}

// Two rounds of each count in a new process with `limit` open files. A limit
// must not stay in this process, nor what it leaves in the caches.
void run_counts(const dstd::Path& root, int limit) {
    CAPTURE(limit);
    ::setenv(ROOT_ENV, root.c_str(), 1);
    ::setenv(LIMIT_ENV, dstd::to_string(limit).c_str(), 1);
    const auto child =
        fresh_process::run("counts with few open files", CHILD_TIMEOUT_MS);
    ::unsetenv(ROOT_ENV);
    ::unsetenv(LIMIT_ENV);
    CHECK_MESSAGE(child.ok(), child.output);
}

}  // namespace

TEST_SUITE("OpenFileLimit") {
    TEST_CASE("counts with few open files" * doctest::skip()) {
        fresh_process::announce();
        const auto root = common::Env::get(ROOT_ENV);
        const auto limit = common::Env::get<int>(LIMIT_ENV);
        REQUIRE(root.has_value());
        REQUIRE(limit.has_value());
        const dstd::Path dir(*root);
        const dftu_utils_test::FewFiles few(static_cast<rlim_t>(*limit));
        bool is_right = true;
        for (int round = 0; round < 2; ++round) {
            CAPTURE(round);
            is_right &= is_right_or_named(dir, count_groups);
            is_right &= is_right_or_named(dir, count_rows);
            is_right &= is_right_or_named(dir, count_plan);
            is_right &= is_right_or_named(dir, count_overlaps);
        }
        if (few.count() == ENOUGH_FILES) CHECK(is_right);
    }

    TEST_CASE("a count is right or names the lack of open files" *
              doctest::skip(dftu_utils_test::NO_FILES_BLIND_UBSAN)) {
        dftu_utils_test::ScopedTestDir ready("open_file_limit_ready");
        write_folders(ready.path());
        run_counts(ready.path(), ENOUGH_FILES);
        for (const int limit : {32, 48, 64, 80, 100, 128, 160, 200, 256, 400}) {
            dftu_utils_test::ScopedTestDir fresh("open_file_limit_new");
            write_folders(fresh.path());
            run_counts(fresh.path(), limit);
            run_counts(ready.path(), limit);
        }
    }
}
