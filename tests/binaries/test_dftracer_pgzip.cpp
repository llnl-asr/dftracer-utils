// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fileio/gunzip.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>

#include <cstdlib>
#include <fstream>

using namespace dftracer::utils;
using dftu_fileio_test::gunzip_all;

// ============================================================================
// Helpers
// ============================================================================

namespace {

dstd::String find_pgzip_binary() {
    return dftu_utils_test::find_binary_by_name("DFTRACER_UTILS_PGZIP_PATH",
                                                "dftracer_pgzip");
}

// A plain trace compresses at `level`, leaving its .gz.
void check_level(dstd::StringView binary, dstd::StringView level) {
    dftu_utils_test::OneTrace one(20, true);

    int rc = dftu_utils_test::run_tool(
        dstd::String(binary),
        {dstd::String(one.env.dir().str()), "--compression-level",
         dstd::String(level), "--disable-watchdog"});
    CHECK(rc == 0);
    CHECK(dstd::fs::exists(one.trace + ".gz").value());
}

}  // namespace

// ============================================================================
// Integration tests
// ============================================================================

TEST_SUITE("DFTracerPgzip") {
    TEST_CASE("binary exists") {
        auto binary = find_pgzip_binary();
        if (binary.empty()) {
            MESSAGE(
                "dftracer_pgzip binary not found, skipping. "
                "Set DFTRACER_UTILS_PGZIP_PATH env to specify location.");
            return;
        }
        CHECK(!binary.empty());
    }

    TEST_CASE("compress single file") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::OneTrace one(50, true);

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--disable-watchdog"});
        CHECK(rc == 0);

        dstd::String gz_path = one.trace + ".gz";
        CHECK(dstd::fs::exists(gz_path).value());
        // Original plain file must be removed after successful compression.
        CHECK(!dstd::fs::exists(one.trace).value());
    }

    TEST_CASE("compressed file is valid gzip with JSON content") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::OneTrace one(10, true);

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(one.env.dir().str()), "--disable-watchdog"});
        CHECK(rc == 0);

        dstd::String gz_path = one.trace + ".gz";
        REQUIRE(dstd::fs::exists(gz_path).value());

        auto first = dftu_utils_test::gz_first_line(gz_path);
        REQUIRE(!first.empty());
        CHECK(first.front() == '[');
    }

    TEST_CASE("compression level 1 (fast) succeeds") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        check_level(binary, "1");
    }

    TEST_CASE("compression level 9 (best) succeeds") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        check_level(binary, "9");
    }

    TEST_CASE("compress multiple files") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        auto pfw0 = dftu_utils_test::create_plain_pfw(env, 15, 0);
        auto pfw1 = dftu_utils_test::create_plain_pfw(env, 15, 1);
        REQUIRE(!pfw0.empty());
        REQUIRE(!pfw1.empty());

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(env.dir().str()), "--disable-watchdog"});
        CHECK(rc == 0);
        CHECK(dstd::fs::exists(dstd::String(pfw0.str()) + ".gz").value());
        CHECK(dstd::fs::exists(dstd::String(pfw1.str()) + ".gz").value());
        CHECK(!dstd::fs::exists(pfw0).value());
        CHECK(!dstd::fs::exists(pfw1).value());
    }

    TEST_CASE("empty directory succeeds with nothing to do") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        // No .pfw files -- binary treats this as success (nothing to do).
        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(env.dir().str()), "--disable-watchdog"});
        CHECK(rc == 0);
    }

    TEST_CASE("last line without trailing newline round trips") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path pfw = env.dir() / "tail.pfw";
        dstd::String content;
        for (int i = 0; i < 2000; ++i)
            content += "{\"id\":" + dstd::to_string(i) + ",\"name\":\"e\"}\n";
        content += "{\"id\":-1,\"name\":\"no newline\"}";
        {
            dftu_utils_test::FileOut f(pfw);
            f << content;
        }

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(env.dir().str()), "--chunk-size", "4KB",
                     "--disable-watchdog"});
        CHECK(rc == 0);
        CHECK(gunzip_all(dstd::String(pfw.str()) + ".gz") == content);
        CHECK(!dstd::fs::exists(pfw).value());
    }

    TEST_CASE("empty file fails and is left in place") {
        auto binary = find_pgzip_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_pgzip");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        dstd::Path pfw = env.dir() / "empty.pfw";
        {
            dftu_utils_test::FileOut f(pfw);
        }

        int rc = dftu_utils_test::run_tool(
            binary, {dstd::String(env.dir().str()), "--disable-watchdog"});
        CHECK(rc != 0);
        CHECK(dstd::fs::exists(pfw).value());
        CHECK(!dstd::fs::exists(dstd::String(pfw.str()) + ".gz").value());
    }
}
