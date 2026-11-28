// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_DOUBLE_WITH_POINT_H
#define DFTRACER_UTILS_DSTD_DOUBLE_WITH_POINT_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>

#include <cstddef>
#include <cstring>

namespace dftracer::utils::dstd {

/// Appends the shortest form of a finite `v` that reads back as `v`, with a
/// decimal point ("1.0", "1.0e+20") so a reader takes it for a float.
inline void append_double_with_point(String& out, double v) {
    constexpr std::size_t CAPACITY = 40;
    const std::size_t at = out.size();
    out.resize(at + CAPACITY);
    char* const begin = out.data() + at;
    char* const end = to_chars_double(begin, begin + CAPACITY - 2, v);
    std::size_t length = static_cast<std::size_t>(end - begin);
    std::size_t exponent = length;
    bool has_point = false;
    for (std::size_t i = 0; i < length; ++i) {
        if (begin[i] == '.') has_point = true;
        if (begin[i] == 'e') {
            exponent = i;
            break;
        }
    }
    if (!has_point) {
        std::memmove(begin + exponent + 2, begin + exponent, length - exponent);
        begin[exponent] = '.';
        begin[exponent + 1] = '0';
        length += 2;
    }
    out.resize(at + length);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_DOUBLE_WITH_POINT_H
