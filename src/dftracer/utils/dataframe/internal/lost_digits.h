// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_LOST_DIGITS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_LOST_DIGITS_H

#include <cstdint>
#include <type_traits>

namespace dftracer::utils::dataframe {

/// The bits of the integer `d` in 64 bits, where 2^64 wraps to 0.
inline std::uint64_t wrapped_bits(double d) {
    if (d >= 0x1p64) return 0;
    return d >= 0x1p63
               ? static_cast<std::uint64_t>(d)
               : static_cast<std::uint64_t>(static_cast<std::int64_t>(d));
}

/// The integer `v` less the double that it converts to, 0 when they are equal.
template <class T>
std::int64_t lost_by_double(T v) {
    static_assert(std::is_same_v<T, std::int64_t> ||
                  std::is_same_v<T, std::uint64_t>);
    return static_cast<std::int64_t>(static_cast<std::uint64_t>(v) -
                                     wrapped_bits(static_cast<double>(v)));
}

/// The integer that converts to the double `d` and gave `lost` in @ref
/// lost_by_double: an int64 where it fits one, else a uint64.
struct RestoredInteger {
    std::uint64_t bits;
    bool is_unsigned;

    RestoredInteger(double d, std::int64_t lost)
        : bits(wrapped_bits(d) + static_cast<std::uint64_t>(lost)),
          is_unsigned(d >= 0x1p63 && (bits >> 63) != 0) {}
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_LOST_DIGITS_H
