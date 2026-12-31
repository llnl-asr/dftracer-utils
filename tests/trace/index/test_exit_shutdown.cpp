// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/index/cache/cache_store.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <testing_utilities.h>
#include <trace/exit_check_helpers.h>
#include <unix_process.h>

#include <cstdlib>

using namespace dftracer::utils;
using namespace dftracer::utils::trace::index;

namespace {

constexpr const char* TEST_DIR_ENV = "DFTRACER_UTILS_EXIT_SHUTDOWN_DIR";
constexpr const char* CHILD_CASE =
    "index: writes an index and a cache then returns";

dstd::String trace_text() {
    dstd::String text = "[\n";
    for (int i = 0; i < 8; ++i) {
        text += R"({"id":)" + dstd::to_string(i + 1) +
                R"(,"name":"read","cat":"POSIX","pid":1,"tid":1,"ph":1,"ts":)" +
                dstd::to_string(1000 + i * 100) +
                R"(,"dur":10,"args":{"ret":0,"fhash":"a1b2c3d4e5f60718"}})"
                "\n";
    }
    text += "]\n";
    return text;
}

}  // namespace

TEST_CASE("index: writes an index and a cache then returns" * doctest::skip()) {
    fresh_process::announce();
    const auto dir = common::Env::get(TEST_DIR_ENV);
    REQUIRE(dir.has_value());
    const dstd::String root(*dir);
    const dstd::Path trace = dftu_utils_test::write_gz_trace(
        dstd::PathView(root) / "t.pfw.gz", trace_text());
    REQUIRE(!trace.empty());
    REQUIRE(dftu_utils_test::build_index(trace,
                                         dstd::PathView(root) / ".dftindex"));
    auto held = cache::CacheStore::open((dstd::PathView(root) / "cache").str(),
                                        cache::CacheStore::Mode::ReadWrite);
    REQUIRE(held != nullptr);
    const dstd::Pair<dstd::String, dstd::String> entry[] = {{"k", "v"}};
    REQUIRE(held->put(7, entry, 1).has_value());
}

TEST_CASE("index: a process that wrote an index and a cache exits clean") {
    exit_check_helpers::expect_clean_exit(TEST_DIR_ENV, "exit_shutdown",
                                          CHILD_CASE);
}
