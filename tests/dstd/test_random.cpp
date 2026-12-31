// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/random.h>
#include <doctest/doctest.h>
#include <few_files.h>

#include <cstdint>

using namespace dftracer::utils;

TEST_CASE("random bits need no open file") {
#ifndef _WIN32
    const dftu_utils_test::FewFiles none(0);
#endif
    const auto first = dstd::random_bits();
    const auto second = dstd::random_bits();
    REQUIRE(first);
    REQUIRE(second);
    CHECK(*first != *second);
}

TEST_CASE("unique bits differ for each call and need no open file") {
#ifndef _WIN32
    const dftu_utils_test::FewFiles none(0);
#endif
    dstd::HashSet<std::uint64_t> seen;
    for (int i = 0; i < 1000; ++i)
        CHECK(seen.insert(dstd::unique_bits()).second);
}
