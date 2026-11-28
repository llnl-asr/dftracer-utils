// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <binaries/cli_tool.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <sys/wait.h>
#include <testing_utilities.h>
#include <unistd.h>
#include <zlib.h>

#include <cstdlib>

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
        auto binary = find_info_binary();
        if (binary.empty()) {
            MESSAGE(
                "dftracer_info binary not found, skipping. "
                "Set DFTRACER_UTILS_INFO_PATH env to specify location.");
            return;
        }
        CHECK(!binary.empty());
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

    TEST_CASE("info with directory") {
        auto binary = find_info_binary();
        DFTRACER_UTILS_SKIP_WITHOUT_BINARY(binary, "dftracer_info");

        dftu_utils_test::TestEnvironment env(100);
        REQUIRE(env.is_valid());

        for (int i = 0; i < 2; ++i) {
            auto f = dftu_utils_test::create_pfw_gz(env, 20, i);
            REQUIRE(!f.empty());
        }

        int rc =
            dftu_utils_test::run_tool(binary, {dstd::String(env.dir().str())});
        CHECK(rc == 0);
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
