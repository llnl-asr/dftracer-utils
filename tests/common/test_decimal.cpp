// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/decimal.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <limits>

using namespace dftracer::utils;

TEST_SUITE("parse_decimal") {
    TEST_CASE("a whole number keeps each digit") {
        const dstd::Pair<dstd::StringView, dstd::int128_t> cases[] = {
            {"0", 0},
            {"-0", 0},
            {"007", 7},
            {"-01", -1},
            {"7.0", 7},
            {"2.007e3", 2007},
            {"2007000E-3", 2007},
            {"1e+2", 100},
            {"0e-400", 0},
            {"18446744073709551615", UINT64_MAX},
            {"-9223372036854775808", INT64_MIN},
            {"2007.000000000000000000000000000000000", 2007},
            {"9007199254740993.000000000000000000000000000000000",
             9007199254740993},
            {"0.00000000000000000000000000000000000000000005e44", 5},
        };
        for (const auto& [text, want] : cases) {
            CAPTURE(text);
            const auto got = common::parse_decimal(text);
            REQUIRE(got.has_value());
            REQUIRE(got->whole().has_value());
            CHECK((*got->whole() == want));
            CHECK(got->nearest() == dstd::int128_cast<double>(want));
        }
    }

    TEST_CASE("another number is the nearest double") {
        constexpr double INF = std::numeric_limits<double>::infinity();
        const dstd::Pair<dstd::StringView, double> cases[] = {
            {"40.5", 40.5},
            {"-0.1", -0.1},
            {"1e-400", 0},
            {"1e999", INF},
            {"-1e99999999999999999999", -INF},
            {"1.7976931348623157e308", 1.7976931348623157e308},
            {"5e-324", 5e-324},
            {"9007199254740992.99999999999999999999999999999999999999999",
             9007199254740992.0},
            {"100000000000000000000000000000000000000000", 1e41},
            {"10000000000000000000000000000000000002", 1e37},
            {"1000000000000000000000000000000000000.05e1", 1e37},
        };
        for (const auto& [text, want] : cases) {
            CAPTURE(text);
            const auto got = common::parse_decimal(text);
            REQUIRE(got.has_value());
            CHECK_FALSE(got->whole().has_value());
            CHECK(got->nearest() == want);
        }
    }

    TEST_CASE("another text is no number") {
        const dstd::StringView texts[] = {"",     "-",   "+1",  " 1",  "1 ",
                                          ".5",   "5.",  "1e",  "1e-", "1.2.3",
                                          "0x10", "nan", "inf", "40k", "--1"};
        for (const dstd::StringView text : texts) {
            CAPTURE(text);
            CHECK_FALSE(common::parse_decimal(text).has_value());
        }
    }
}
