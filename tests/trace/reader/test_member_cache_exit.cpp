// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/env.h>
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/trace/reader/internal/member_decode_cache.h>
#include <dftracer/utils/trace/reader/trace_reader.h>
#include <doctest/doctest.h>
#include <generator_ok.h>
#include <memory/fresh_process.h>
#include <sys/wait.h>
#include <testing_runtime.h>
#include <testing_utilities.h>
#include <trace/exit_check_helpers.h>
#include <trace/reader/member_cache_helpers.h>

#include <cstdint>
#include <cstdlib>

using namespace dftracer::utils;

namespace {

constexpr const char* TEST_DIR_ENV = "DFTRACER_UTILS_MEMBER_CACHE_EXIT_DIR";
constexpr const char* CHILD_CASE =
    "member cache: fills from a read then returns";

}  // namespace

TEST_CASE("member cache: fills from a read then returns" * doctest::skip()) {
    fresh_process::announce();
    const auto dir = common::Env::get(TEST_DIR_ENV);
    REQUIRE(dir.has_value());
    const dstd::String root(*dir);
    const dstd::String plain = root + "/plain.pfw";
    const dstd::String gz = root + "/trace.pfw.gz";
    const dstd::String index_dir = root + "/idx";
    {
        dstd::fs::write_file(dstd::PathView(plain),
                             member_cache_helpers::make_trace(4000))
            .discard();
    }
    REQUIRE(
        dftu_utils_test::compress_file_to_gzip_multimember(plain, gz, 4096));
    REQUIRE(dftu_utils_test::build_index(gz, index_dir));

    trace::reader::internal::configure_global_member_decode_cache(64ull * 1024 *
                                                                  1024);
    auto* cache = trace::reader::internal::global_member_decode_cache();
    REQUIRE(cache != nullptr);

    const std::int64_t lines =
        member_cache_helpers::read_line_count(gz, index_dir);
    CHECK(lines >= 4000);
    CHECK(cache->stats().decodes > 0);
}

TEST_CASE("member cache: a process that filled the cache exits clean") {
    exit_check_helpers::expect_clean_exit(TEST_DIR_ENV, "member_cache_exit",
                                          CHILD_CASE);
}
