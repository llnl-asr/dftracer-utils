// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_INT128_H
#define DFTRACER_UTILS_DSTD_INT128_H

#if defined(_MSC_VER)
#include <__msvc_int128.hpp>
#include <bit>
#include <cmath>
#include <cstdint>
#include <type_traits>
#endif

namespace dftracer::utils::dstd {

// The 128-bit integers, the one place they are named: wide sums and differences
// that must not wrap before a range check, and decimal arithmetic.
#if defined(_MSC_VER)
// Clang has __int128 on Windows too, but the runtime there cannot divide one.
using int128_t = std::_Signed128;
using uint128_t = std::_Unsigned128;
#else
// `__extension__` keeps -Wpedantic quiet.
__extension__ typedef __int128 int128_t;
__extension__ typedef unsigned __int128 uint128_t;
#endif

/// A cast from or to a 128-bit integer. An integer keeps the low bits. A
/// floating `To` gets the nearest value, ties to even. A floating `v` loses its
/// fraction, and its whole part must fit in `To`.
template <class To, class From>
To int128_cast(From v) noexcept {
#if defined(_MSC_VER)
    // The classes above convert from and to no floating type.
    if constexpr (std::is_floating_point_v<From>) {
        const From size = std::fabs(v);
        const auto high = static_cast<std::uint64_t>(size * 0x1p-64);
        const auto low =
            static_cast<std::uint64_t>(size - static_cast<From>(high) * 0x1p64);
        const uint128_t whole = (uint128_t{high} << 64) + low;
        return static_cast<To>(v < 0 ? uint128_t{0} - whole : whole);
    } else if constexpr (std::is_floating_point_v<To>) {
        if (v < 0) return -int128_cast<To>(uint128_t{0} - uint128_t(v));
        const uint128_t magnitude(v);
        const auto high = static_cast<std::uint64_t>(magnitude >> 64);
        if (high == 0)
            return static_cast<To>(static_cast<std::uint64_t>(magnitude));
        // The highest 64 bits, the last one set when a lower one is lost: the
        // one rounding below then sees which side of a tie `v` is on.
        const int lost = 64 - std::countl_zero(high);
        const auto top = static_cast<std::uint64_t>(magnitude >> lost);
        const bool exact = (magnitude & ((uint128_t{1} << lost) - 1)) == 0;
        return std::ldexp(static_cast<To>(top | (exact ? 0u : 1u)), lost);
    } else {
        return static_cast<To>(v);
    }
#else
    return static_cast<To>(v);
#endif
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_INT128_H
