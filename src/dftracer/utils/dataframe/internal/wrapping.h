// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_WRAPPING_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_WRAPPING_H

#include <type_traits>

namespace dftracer::utils::dataframe {

/// The unsigned type an integer op on `T` runs in: at least as wide as
/// `unsigned`, so an int8 or int16 product does not promote back to int.
template <class T>
using WrapInt = std::conditional_t<(sizeof(T) < sizeof(unsigned)), unsigned,
                                   std::make_unsigned_t<T>>;

template <class T>
inline constexpr bool WRAPS = std::is_integral_v<T> && !std::is_same_v<T, bool>;

/// `a + b` that wraps on an integer overflow as numpy does, where C++ leaves a
/// signed overflow undefined; a float adds as usual.
template <class T>
constexpr T wrap_add(T a, T b) noexcept {
    if constexpr (WRAPS<T>)
        return static_cast<T>(static_cast<WrapInt<T>>(a) +
                              static_cast<WrapInt<T>>(b));
    else
        return static_cast<T>(a + b);
}

template <class T>
constexpr T wrap_sub(T a, T b) noexcept {
    if constexpr (WRAPS<T>)
        return static_cast<T>(static_cast<WrapInt<T>>(a) -
                              static_cast<WrapInt<T>>(b));
    else
        return static_cast<T>(a - b);
}

template <class T>
constexpr T wrap_mul(T a, T b) noexcept {
    if constexpr (WRAPS<T>)
        return static_cast<T>(static_cast<WrapInt<T>>(a) *
                              static_cast<WrapInt<T>>(b));
    else
        return static_cast<T>(a * b);
}

/// `-a`; the minimum of a signed type wraps to itself. A float negates its
/// sign bit, so -0.0 and a NaN's sign come out as `-a` gives them.
template <class T>
constexpr T wrap_neg(T a) noexcept {
    if constexpr (WRAPS<T>)
        return wrap_sub(T{0}, a);
    else
        return static_cast<T>(-a);
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_WRAPPING_H
