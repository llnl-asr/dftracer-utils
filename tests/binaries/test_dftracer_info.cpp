// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <doctest/doctest.h>
#include <few_files.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>
#include <string>

using namespace dftracer::utils;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_info_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_INFO_PATH",
                                                "dftracer_info");
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerInfo") {
    TEST_CASE("binary exists") {
        dftu_utils_test::check_binary_exists(
            find_info_binary(), "dftracer_info", "DFTRACER_UTILS_INFO_PATH");
    }

    TEST_CASE("info single file") {
        auto binary = find_info_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_info");

        dftu_utils_test::OneTrace one(50);

        int rc = 0;
        auto output =
            dftu_utils_test::run_tool_capture(binary, {one.trace}, &rc);
        CHECK(rc == 0);
        // Default summary mode prints aggregate totals.
        CHECK(output.find("Total Files") != dstd::String::npos);
    }

    TEST_CASE("a file name takes every letter") {
        dftu_utils_test::OneTrace one(50);
        // An a with two dots and the two characters of "Japan": no code page
        // of Windows has all three.
        const auto dir =
            one.env.dir() / "tr\xC3\xA4ger-\xE6\x97\xA5\xE6\x9C\xAC";
        REQUIRE(dstd::fs::create_directories(dir).has_value());
        const auto file = dir / "t.pfw.gz";
        REQUIRE(dstd::fs::rename(dstd::PathView(one.trace), file).has_value());
        const auto result = dftu_utils_test::run_tool_result(
            find_info_binary(), {dftu_utils_test::cli_arg(file)});
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
        dftu_utils_test::check_all(result.text, {"Total Files:"});
    }

    TEST_CASE("info uses the line count when the index has no statistics") {
        dftu_utils_test::TestEnvironment env(10);
        dstd::String lines;
        for (int i = 0; i < 10; ++i)
            lines +=
                R"({"ph":1,"name":"read","cat":"io","pid":1,"tid":1,"ts":1,"dur":2})"
                "\n";
        const auto file =
            dftu_utils_test::write_gz_trace(env.dir() / "t.pfw.gz", lines);
        trace::index::IndexerOptions options;
        options.bloom.reset();
        auto indexer = trace::index::Indexer::open(
            {dftu_utils_test::cli_arg(file)}, options);
        REQUIRE(indexer.has_value());
        REQUIRE(indexer->build().has_value());
        const auto result = dftu_utils_test::run_tool_result(
            find_info_binary(), {dftu_utils_test::cli_arg(file)});
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
        dftu_utils_test::check_all(result.text, {"Total Lines:        10\n",
                                                 "Valid Events:       10\n"});
    }

    TEST_CASE("info reports the good file next to an unreadable one") {
        dftu_utils_test::OneTrace one(30);
        const auto bad = one.env.dir() / "trace_1.pfw.gz";
        REQUIRE(dstd::fs::write_file(bad, "not a gzip stream").has_value());
        for (const char* report : {"summary", "detailed"}) {
            const auto result = dftu_utils_test::run_tool_result(
                find_info_binary(),
                {one.trace, dftu_utils_test::cli_arg(bad), "--report", report});
            CHECK(result.exit_code == 1);
            CHECK(dftu_utils_test::has(result.text, "is not gzip"));
            auto text = result.text;
            std::erase(text, ' ');
            CAPTURE(text);
            dftu_utils_test::check_all(
                text, {"TotalFiles:2\n", "Successful:1\n", "Failed:1\n"});
        }
    }

    TEST_CASE("info with directory") {
        dftu_utils_test::run_over_traces("DFTRACER_UTILS_INFO_PATH",
                                         "dftracer_info", 2, 20);
    }

    TEST_CASE("info reads more folders than the soft open-file limit allows") {
        constexpr int FOLDERS = 60;
        constexpr rlim_t FEW = 64;
        const dftu_utils_test::ScopedTestDir root("info_few_files");
        for (int i = 0; i < FOLDERS; ++i) {
            const dstd::Path dir = root.path() / dstd::fmt<"f{}">(i);
            dftu_utils_test::require_ok(
                dstd::fs::create_directories(dir.view()), "create_directories");
            dftu_utils_test::write_gz_trace(
                dir / "t.pfw.gz",
                R"({"ph":1,"name":"read","cat":"io","pid":1,"tid":1,"ts":1,"dur":2})"
                "\n");
        }
        const dftu_utils_test::FewFiles few(FEW);
        const auto result = dftu_utils_test::run_tool_result(
            find_info_binary(), {dftu_utils_test::cli_arg(root.path())});
        CAPTURE(result.text);
        CHECK(result.exit_code == 0);
        auto text = result.text;
        std::erase(text, ' ');
        dftu_utils_test::check_all(text,
                                   {"TotalFiles:60\n", "Successful:60\n"});
    }

    TEST_CASE("info counts every selected trace across folders") {
        dftu_utils_test::check_report_roots(
            find_info_binary(),
            {"Total Files:        2\n", "Valid Events:       30\n"});
    }

    TEST_CASE("info reports a trace beside one with no index folder") {
        dftu_utils_test::check_unwritable_root(
            find_info_binary(),
            {"Successful:         1\n", "Failed:             1\n",
             "Valid Events:       30\n"});
    }

    TEST_CASE("info detailed query produces more output") {
        auto binary = find_info_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_info");

        dftu_utils_test::OneTrace one(50);

        int rc_plain = 0;
        auto plain =
            dftu_utils_test::run_tool_capture(binary, {one.trace}, &rc_plain);
        CHECK(rc_plain == 0);

        int rc_detailed = 0;
        auto detailed = dftu_utils_test::run_tool_capture(
            binary, {one.trace, "--report", "detailed"}, &rc_detailed);
        CHECK(rc_detailed == 0);

        // Detailed query adds the "Detailed Statistics:" section.
        CHECK(detailed.find("Detailed Statistics") != dstd::String::npos);
    }

    TEST_CASE("info with force rebuild") {
        auto binary = find_info_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_info");

        dftu_utils_test::OneTrace one(30);

        int rc = dftu_utils_test::run_tool(binary, {one.trace, "--force"});
        CHECK(rc == 0);
    }

    TEST_CASE("rebuilds stale index on changed source") {
        auto binary = find_info_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_info");

        dftu_utils_test::check_stale_index_rebuild(binary, "Valid Events");
    }
}
