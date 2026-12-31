// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/pair.h>
#include <doctest/doctest.h>

#include <cmath>
#include <cstdint>
#include <limits>

using namespace dftracer::utils;

namespace {

using I128 = dstd::int128_t;
using U128 = dstd::uint128_t;

constexpr U128 ONE{1};
const U128 I128_TOP = ONE << 127;
const I128 I128_MAX = static_cast<I128>(I128_TOP - ONE);
const I128 I128_MIN = static_cast<I128>(I128_TOP);

}  // namespace

TEST_CASE("a 128-bit integer becomes the nearest double") {
    const auto to_double = [](auto v) { return dstd::int128_cast<double>(v); };
    CHECK(to_double(I128{0}) == 0.0);
    CHECK(to_double(I128{-7}) == -7.0);
    CHECK(to_double(U128{std::numeric_limits<std::uint64_t>::max()}) ==
          std::ldexp(1.0, 64));
    CHECK(to_double(I128_MIN) == -std::ldexp(1.0, 127));
    CHECK(to_double(I128_MAX) == std::ldexp(1.0, 127));
    CHECK(to_double(U128{0} - ONE) == std::ldexp(1.0, 128));

    // Each shift puts the last bit a double holds at another place.
    for (int shift = 1; shift <= 74; ++shift) {
        CAPTURE(shift);
        const U128 even = ((ONE << 52) | ONE << 1) << shift;
        const U128 odd = even + (ONE << shift);
        const U128 tie = ONE << (shift - 1);
        const double unit = std::ldexp(1.0, shift);
        const double low = std::ldexp(0x1.0p52 + 2, shift);
        CHECK(to_double(even) == low);
        CHECK(to_double(odd) == low + unit);
        CHECK(to_double(even + tie) == low);
        CHECK(to_double(odd + tie) == low + 2 * unit);
        CHECK(to_double(static_cast<I128>(U128{0} - (odd + tie))) ==
              -(low + 2 * unit));
        if (shift == 1) continue;
        CHECK(to_double(even + tie + ONE) == low + unit);
        CHECK(to_double(even + tie - ONE) == low);
        CHECK(to_double(odd + tie - ONE) == low + unit);
    }
}

TEST_CASE("a 128-bit integer is rounded once on its way to a float") {
    // Just over a tie of floats, by a part that a double does not hold: a
    // stop at a double would make it the tie, which goes to the even side.
    const U128 value = (ONE << 100) + (ONE << 76) + ONE;
    CHECK(dstd::int128_cast<float>(value) ==
          std::ldexp(1.0f, 100) + std::ldexp(1.0f, 77));
    CHECK(dstd::int128_cast<float>(value - ONE) == std::ldexp(1.0f, 100));
    CHECK(dstd::int128_cast<float>(static_cast<I128>(U128{0} - value)) ==
          -std::ldexp(1.0f, 100) - std::ldexp(1.0f, 77));
}

TEST_CASE("a double becomes the 128-bit integer of its whole part") {
    const auto from_double = [](double v) {
        return dstd::int128_cast<I128>(v);
    };
    CHECK((from_double(0.0) == 0));
    CHECK((from_double(7.9) == 7));
    CHECK((from_double(-7.9) == -7));
    CHECK((from_double(-std::ldexp(1.0, 127)) == I128_MIN));
    CHECK((dstd::int128_cast<U128>(std::ldexp(1.0, 127)) == I128_TOP));
    const U128 all = (ONE << 53) - ONE;
    for (int shift = 0; shift <= 74; ++shift) {
        CAPTURE(shift);
        const double v = std::ldexp(0x1.0p53 - 1, shift);
        CHECK((from_double(v) == static_cast<I128>(all << shift)));
        CHECK((from_double(-v) == -static_cast<I128>(all << shift)));
    }
}

TEST_CASE("a 128-bit integer keeps the low bits of a narrower one") {
    CHECK(dstd::int128_cast<std::int64_t>(I128{-5}) == -5);
    CHECK(dstd::int128_cast<std::uint64_t>((ONE << 64) + ONE) == 1);
}

TEST_CASE("add_overflow shows a wrapped sum of 128-bit integers") {
    const auto adds = [](I128 a, I128 b, bool is_over, I128 expected) {
        I128 sum = 0;
        CHECK(dstd::bits::add_overflow(a, b, &sum) == is_over);
        CHECK((sum == expected));
    };
    adds(I128_MAX, 0, false, I128_MAX);
    adds(I128_MAX, 1, true, I128_MIN);
    adds(I128_MIN, -1, true, I128_MAX);
    adds(I128_MIN, I128_MAX, false, -1);
    adds(I128_MIN, I128_MIN, true, 0);
    adds(I128_MAX, I128_MAX, true, -2);
    adds(5, -5, false, 0);

    const U128 MOST = U128{0} - ONE;
    U128 sum = 0;
    CHECK_FALSE(dstd::bits::add_overflow(MOST, U128{0}, &sum));
    CHECK((sum == MOST));
    CHECK(dstd::bits::add_overflow(MOST, U128{2}, &sum));
    CHECK((sum == U128{1}));
}

TEST_CASE("sub_overflow shows a wrapped difference of 128-bit integers") {
    const auto subtracts = [](I128 a, I128 b, bool is_over, I128 expected) {
        I128 rest = 0;
        CHECK(dstd::bits::sub_overflow(a, b, &rest) == is_over);
        CHECK((rest == expected));
    };
    subtracts(I128_MIN, 0, false, I128_MIN);
    subtracts(I128_MIN, 1, true, I128_MAX);
    subtracts(I128_MAX, -1, true, I128_MIN);
    subtracts(-1, I128_MIN, false, I128_MAX);
    subtracts(0, I128_MIN, true, I128_MIN);
    subtracts(I128_MAX, I128_MAX, false, 0);
    subtracts(5, 7, false, -2);

    U128 rest = 0;
    CHECK_FALSE(dstd::bits::sub_overflow(I128_TOP, I128_TOP, &rest));
    CHECK((rest == U128{0}));
    CHECK(dstd::bits::sub_overflow(ONE, U128{2}, &rest));
    CHECK((rest == U128{0} - ONE));
}

TEST_CASE("mul_overflow shows a wrapped product of 128-bit integers") {
    const auto multiplies = [](I128 a, I128 b, bool is_over, I128 expected) {
        for (const auto& [l, r] :
             {dstd::make_pair(a, b), dstd::make_pair(b, a)}) {
            I128 product = 7;
            CHECK(dstd::bits::mul_overflow(l, r, &product) == is_over);
            CHECK((product == expected));
        }
    };
    const I128 half = static_cast<I128>(ONE << 126);
    multiplies(I128_MIN, 0, false, 0);
    multiplies(I128_MIN, 1, false, I128_MIN);
    multiplies(I128_MIN, -1, true, I128_MIN);
    multiplies(I128_MAX, -1, false, I128_MIN + 1);
    multiplies(I128_MAX, 2, true, -2);
    multiplies(half, 2, true, I128_MIN);
    multiplies(half, -2, false, I128_MIN);
    multiplies(I128_MIN, I128_MIN, true, 0);
    multiplies(I128_MAX, I128_MAX, true, 1);
    multiplies(-1, -1, false, 1);
    multiplies(static_cast<I128>(ONE << 64), static_cast<I128>(ONE << 63), true,
               I128_MIN);
    multiplies(static_cast<I128>(ONE << 63), static_cast<I128>(ONE << 63),
               false, half);

    U128 product = 0;
    CHECK_FALSE(dstd::bits::mul_overflow(I128_TOP - ONE, U128{2}, &product));
    CHECK((product == U128{0} - U128{2}));
    CHECK(dstd::bits::mul_overflow(I128_TOP, U128{2}, &product));
    CHECK((product == U128{0}));
    const U128 most = U128{0} - ONE;
    CHECK_FALSE(dstd::bits::mul_overflow(most, ONE, &product));
    CHECK((product == most));
    CHECK(dstd::bits::mul_overflow(most, most, &product));
    CHECK((product == ONE));
}
