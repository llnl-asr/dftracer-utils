// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_FLOAT_DIVMOD_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_FLOAT_DIVMOD_H

#include <cmath>

namespace dftracer::utils::dataframe {

/// Python's float `a // b` for a non-zero `b`: the quotient of `a - fmod(a,
/// b)`, so `1.0 // 0.1` is 9.0 (as Python and numpy give), not the 10.0 that
/// `floor(a / b)` rounds to.
// Adapted from CPython's float_divmod (Objects/floatobject.c),
// https://github.com/python/cpython, PSF License Version 2.
template <class T>
inline T float_floordiv(T a, T b) {
    T mod = std::fmod(a, b);
    T div = (a - mod) / b;
    if (mod != T{0} && ((b < 0) != (mod < 0))) div -= T{1};
    if (div == T{0}) return std::copysign(T{0}, a / b);
    T floordiv = std::floor(div);
    if (div - floordiv > T{0.5}) floordiv += T{1};
    return floordiv;
}

/// Python's float `a % b` for a non-zero `b`: the remainder takes the
/// divisor's sign, and a zero remainder is a zero of that sign (numpy's
/// npy_divmod).
template <class T>
inline T float_mod(T a, T b) {
    T r = std::fmod(a, b);
    if (r == T{0}) return std::copysign(T{0}, b);
    if ((r < 0) != (b < 0)) r += b;
    return r;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_FLOAT_DIVMOD_H
