// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/constants.h>
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/plugins/prims.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

using namespace dftracer::utils;

namespace {

int count_by_bit(std::uint64_t x) {
    int count = 0;
    for (int i = 0; i < 64; ++i) count += static_cast<int>((x >> i) & 1u);
    return count;
}

std::uint64_t next_value(std::uint64_t& state) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
}

}  // namespace

TEST_CASE("popcount_u64 counts every bit") {
    CHECK(dstd::bits::popcount_u64(0) == 0);
    CHECK(dstd::bits::popcount_u64(~std::uint64_t{0}) == 64);
    CHECK(dftu_popcount_u64(~std::uint64_t{0}) == 64);
    for (int i = 0; i < 64; ++i) {
        const std::uint64_t one = std::uint64_t{1} << i;
        CHECK(dstd::bits::popcount_u64(one) == 1);
        CHECK(dstd::bits::popcount_u64(~one) == 63);
    }
    std::uint64_t state = dstd::hash::GOLDEN_RATIO;
    for (int i = 0; i < 100000; ++i) {
        const std::uint64_t x = next_value(state);
        const int expected = count_by_bit(x);
        REQUIRE(dstd::bits::popcount_u64(x) == expected);
        REQUIRE(dftu_popcount_u64(x) == expected);
    }
}

TEST_CASE("popcount_bytes counts whole words and the tail") {
    std::uint8_t data[37];
    std::uint64_t state = 0x2545F4914F6CDD1DULL;
    for (auto& b : data) b = static_cast<std::uint8_t>(next_value(state));
    for (std::size_t n = 0; n <= sizeof(data); ++n) {
        for (std::size_t off = 0; off + n <= sizeof(data) && off < 8; ++off) {
            std::size_t expected = 0;
            for (std::size_t i = 0; i < n; ++i)
                expected +=
                    static_cast<std::size_t>(count_by_bit(data[off + i]));
            REQUIRE(dstd::bits::popcount_bytes(data + off, n) == expected);
        }
    }
}

TEST_CASE("sums, products and differences stop at the ends of the type") {
    constexpr std::uint64_t MOST = ~std::uint64_t{0};
    CHECK(dstd::bits::add_sat(MOST, std::uint64_t{1}) == MOST);
    CHECK(dstd::bits::mul_sat(MOST, std::uint64_t{2}) == MOST);
    CHECK(dstd::bits::sub_sat(std::uint64_t{1}, MOST) == 0);
    CHECK(dstd::bits::sub_sat(MOST, std::uint64_t{1}) == MOST - 1);
}

TEST_CASE("the position of a bit is right, also for zero") {
    CHECK(dstd::bits::clz_u64(0) == 64);
    CHECK(dstd::bits::ctz_u64(0) == 64);
    CHECK(dstd::bits::ctz_u32(0) == 32);
    CHECK(dstd::bits::ilog2_u64(0) == 0);
    CHECK(dstd::bits::bit_width_u64(0) == 0);
    CHECK(dftu_clz_u64(0) == 64);
    CHECK(dftu_ctz_u64(0) == 64);
    CHECK(dftu_ilog2_u64(0) == 0);
    CHECK(dftu_bit_width_u64(0) == 0);
    CHECK(dftu_ceil_pow2_u64(0) == 1);
    CHECK(dftu_floor_pow2_u64(0) == 0);
    for (int i = 0; i < 64; ++i) {
        const std::uint64_t one = std::uint64_t{1} << i;
        CHECK(dstd::bits::clz_u64(one | 1) == 63 - i);
        CHECK(dstd::bits::ctz_u64(one | std::uint64_t{1} << 63) == i);
        CHECK(dstd::bits::ilog2_u64(one | 1) == i);
        CHECK(dstd::bits::bit_width_u64(one | 1) == i + 1);
        CHECK(dftu_clz_u64(one | 1) == 63 - i);
        CHECK(dftu_ctz_u64(one | std::uint64_t{1} << 63) == i);
        CHECK(dftu_ilog2_u64(one | 1) == i);
        CHECK(dftu_bit_width_u64(one | 1) == i + 1);
        CHECK(dftu_ceil_pow2_u64(one) == one);
        if (i > 0) CHECK(dftu_ceil_pow2_u64(one + 1) == one << 1);
        CHECK(dftu_floor_pow2_u64(one | 1) == one);
        if (i < 32)
            CHECK(dstd::bits::ctz_u32(static_cast<std::uint32_t>(one)) == i);
    }
}

TEST_CASE_TEMPLATE("sums, differences and products tell when they do not fit",
                   T, std::int32_t, std::uint32_t, std::int64_t,
                   std::uint64_t) {
    constexpr T MAX = std::numeric_limits<T>::max();
    constexpr T MIN = std::numeric_limits<T>::min();
    constexpr T HALF = MAX / 2;
    constexpr T NONE = 0;
    constexpr T ONE = 1;
    const auto adds = [MAX](T a, T b, bool is_over, T expected) {
        T sum = 7;
        CHECK(dstd::bits::add_overflow(a, b, &sum) == is_over);
        CHECK(sum == expected);
        CHECK(dstd::bits::add_sat(a, b) == (is_over ? MAX : expected));
    };
    const auto subtracts = [](T a, T b, bool is_over, T expected) {
        T rest = 7;
        CHECK(dstd::bits::sub_overflow(a, b, &rest) == is_over);
        CHECK(rest == expected);
    };
    const auto multiplies = [MAX](T a, T b, bool is_over, T expected) {
        T product = 7;
        CHECK(dstd::bits::mul_overflow(a, b, &product) == is_over);
        CHECK(product == expected);
        CHECK(dstd::bits::mul_sat(a, b) == (is_over ? MAX : expected));
    };
    adds(MAX, NONE, false, MAX);
    adds(HALF, HALF, false, static_cast<T>(MAX - 1));
    adds(MAX, ONE, true, MIN);
    subtracts(MAX, MAX, false, NONE);
    subtracts(MAX, NONE, false, MAX);
    subtracts(MIN, ONE, true, MAX);
    subtracts(HALF, MAX, !std::is_signed_v<T>, static_cast<T>(HALF - MAX));
    multiplies(MAX, NONE, false, NONE);
    multiplies(MAX, ONE, false, MAX);
    multiplies(HALF, T{2}, false, static_cast<T>(MAX - 1));
    multiplies(MAX, T{2}, true, static_cast<T>(-2));
    multiplies(MAX, MAX, true, ONE);
    if constexpr (std::is_signed_v<T>) {
        const T minus = -1;
        adds(MIN, MAX, false, minus);
        adds(MIN, minus, true, MAX);
        subtracts(NONE, MIN, true, MIN);
        subtracts(minus, MIN, false, MAX);
        subtracts(MAX, minus, true, MIN);
        multiplies(MAX, minus, false, static_cast<T>(MIN + 1));
        multiplies(MIN, ONE, false, MIN);
        multiplies(MIN, minus, true, MIN);
        multiplies(minus, minus, false, ONE);
        multiplies(MIN, T{2}, true, NONE);
        multiplies(static_cast<T>(HALF + 1), T{-2}, false, MIN);
    }
}

TEST_CASE("the high half of a product and a square root are exact") {
    constexpr std::uint64_t MAX = ~std::uint64_t{0};
    CHECK(dftu_mul_hi_u64(MAX, MAX) == MAX - 1);
    CHECK(dftu_mul_hi_u64(MAX, 1) == 0);
    CHECK(dftu_mul_hi_u64(std::uint64_t{1} << 63, 6) == 3);
    CHECK(dftu_isqrt_u64(0) == 0);
    CHECK(dftu_isqrt_u64(24) == 4);
    CHECK(dftu_isqrt_u64(25) == 5);
    CHECK(dftu_isqrt_u64(MAX) == 0xFFFFFFFFULL);
}

// prims.h keeps its own copy of the SplitMix64 numbers, so plugins need no
// dstd header; the two must agree.
TEST_CASE("dftu_mix64 of the plugin ABI is dstd splitmix64") {
    CHECK(dftu_mix64(0) == dstd::hash::splitmix64(0));
    CHECK(dftu_mix64(~std::uint64_t{0}) ==
          dstd::hash::splitmix64(~std::uint64_t{0}));
    std::uint64_t state = dstd::hash::GOLDEN_RATIO;
    for (int i = 0; i < 10000; ++i) {
        const std::uint64_t x = next_value(state);
        REQUIRE(dftu_mix64(x) == dstd::hash::splitmix64(x));
    }
}
