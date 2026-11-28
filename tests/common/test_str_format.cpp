// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/common/str_format.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <cstdint>

using namespace dftracer::utils;

namespace {

struct Bytes {
    dstd::StringView text;
    std::uint64_t bytes;
};

struct Seconds {
    dstd::StringView text;
    double seconds;
};

void check_bytes(dstd::Span<const Bytes> cases) {
    for (const Bytes& one : cases) {
        INFO(dstd::String(one.text));
        CHECK(*common::parse_bytes(one.text) == one.bytes);
    }
}

void check_seconds(dstd::Span<const Seconds> cases) {
    for (const Seconds& one : cases) {
        INFO(dstd::String(one.text));
        CHECK(*common::parse_duration_seconds(one.text) ==
              doctest::Approx(one.seconds));
    }
}

/// Checks that @p parse refuses each of @p texts.
template <class Parse>
void check_refused(Parse parse, dstd::Span<const dstd::StringView> texts) {
    for (const dstd::StringView text : texts) {
        INFO(dstd::String(text));
        CHECK_FALSE(parse(text).has_value());
    }
}

}  // namespace

TEST_SUITE("str_format::parse_bytes") {
    TEST_CASE("bare number is bytes") {
        const Bytes cases[] = {
            {"0", 0},
            {"512", 512},
            {"1073741824", 1073741824ull},
        };
        check_bytes(cases);
    }

    TEST_CASE("byte units are always 1024-based; KB == KiB") {
        const Bytes cases[] = {
            {"1KB", 1024},
            {"1KiB", 1024},
            {"64KB", 64ull * 1024},
            {"64KiB", 64ull * 1024},
            {"2MB", 2ull * 1024 * 1024},
            {"1GB", 1024ull * 1024 * 1024},
            {"1TB", 1024ull * 1024 * 1024 * 1024},
            {"1PB", 1024ull * 1024 * 1024 * 1024 * 1024},
        };
        check_bytes(cases);
    }

    TEST_CASE("lowercase b is bits, divided by 8") {
        const Bytes cases[] = {
            {"8b", 1},
            {"8B", 8},
            {"8kb", 1024},   // 8 * 1024 bits / 8
            {"8Kib", 1024},  // 'i' ignored
            {"1Mb", 1024ull * 1024 / 8},
        };
        check_bytes(cases);
    }

    TEST_CASE("prefix magnitude is case-insensitive, unit char is not") {
        CHECK(*dftracer::utils::common::parse_bytes("1kB") ==
              *dftracer::utils::common::parse_bytes("1KB"));
        CHECK(*dftracer::utils::common::parse_bytes("1kb") ==
              *dftracer::utils::common::parse_bytes("1KB") / 8);
    }

    TEST_CASE("fractional values") {
        const Bytes cases[] = {
            {"1.5KiB", 1536},
            {"1.5KB", 1536},
            {"0.5MiB", 512ull * 1024},
        };
        check_bytes(cases);
    }

    TEST_CASE("surrounding and interior whitespace") {
        const Bytes cases[] = {
            {"  4MiB  ", 4ull * 1024 * 1024},
            {"4 MiB", 4ull * 1024 * 1024},
        };
        check_bytes(cases);
    }

    TEST_CASE("malformed input returns nullopt") {
        const dstd::StringView texts[] = {"",     "   ", "abc",
                                          "12xb", "5zz", "-4KB"};
        check_refused(
            [](dstd::StringView text) { return common::parse_bytes(text); },
            texts);
    }
}

TEST_SUITE("str_format::parse_duration_seconds") {
    TEST_CASE("bare number is seconds") {
        const Seconds cases[] = {
            {"0", 0.0},
            {"30", 30.0},
        };
        check_seconds(cases);
    }

    TEST_CASE("named units") {
        const Seconds cases[] = {
            {"45s", 45.0},
            {"5m", 300.0},
            {"2h", 7200.0},
            {"1d", 86400.0},
        };
        check_seconds(cases);
    }

    TEST_CASE("sub-second units") {
        const Seconds cases[] = {
            {"500ms", 0.5},
            {"1000us", 1e-3},
            {"1000000ns", 1e-3},
        };
        check_seconds(cases);
    }

    TEST_CASE("unit aliases and case insensitivity") {
        const Seconds cases[] = {
            {"5min", 300.0},
            {"2hr", 7200.0},
            {"90SEC", 90.0},
            {"1.5H", 5400.0},
        };
        check_seconds(cases);
    }

    TEST_CASE("fractional and whitespace") {
        const Seconds cases[] = {
            {"1.5h", 5400.0},
            {"  2m ", 120.0},
        };
        check_seconds(cases);
    }

    TEST_CASE("malformed input returns nullopt") {
        const dstd::StringView texts[] = {"", "abc", "10q", "-5s"};
        check_refused(
            [](dstd::StringView text) {
                return common::parse_duration_seconds(text);
            },
            texts);
    }
}
