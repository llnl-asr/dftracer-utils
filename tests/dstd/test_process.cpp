// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <child_process.h>
#include <dftracer/utils/dstd/process.h>
#include <doctest/doctest.h>
#include <unix_process.h>

#include <cstdint>

using namespace dftracer::utils;

TEST_CASE("process_is_alive tells a running process from a gone one") {
    CHECK(dstd::process_is_alive(static_cast<std::uint64_t>(::getpid())));
    CHECK(dstd::process_is_alive(dftu_utils_test::running_process()));

    CHECK_FALSE(dstd::process_is_alive(0));
    // Numbers that are no pid, also where a pid_t cuts them to 0.
    CHECK_FALSE(dstd::process_is_alive(std::uint64_t{1} << 32));

    CHECK_FALSE(dstd::process_is_alive(dftu_utils_test::ended_process()));
}
