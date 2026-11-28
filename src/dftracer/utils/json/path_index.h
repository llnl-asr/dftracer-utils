// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_PATH_INDEX_H
#define DFTRACER_UTILS_JSON_PATH_INDEX_H

#include <dftracer/utils/dstd/string.h>

#include <cstddef>

namespace dftracer::utils::json::detail {

/// Reads the digits of a `[n]` path step from `rest`, the text after the `[`.
/// `used` is the length of the digits and of the `]` that follows them, when
/// there is one. False when no digit is there.
inline bool read_bracket_index(dstd::StringView rest, std::size_t& used,
                               std::size_t& index) {
    std::size_t at = 0;
    index = 0;
    while (at < rest.size() && rest[at] >= '0' && rest[at] <= '9') {
        index = index * 10 + static_cast<std::size_t>(rest[at] - '0');
        ++at;
    }
    const bool any = at != 0;
    if (at < rest.size() && rest[at] == ']') ++at;
    used = at;
    return any;
}

/// Reads a path key made only of digits as an array index.
inline bool read_digit_key(dstd::StringView key, std::size_t& index) {
    if (key.empty()) return false;
    index = 0;
    for (const char c : key) {
        if (c < '0' || c > '9') return false;
        index = index * 10 + static_cast<std::size_t>(c - '0');
    }
    return true;
}

}  // namespace dftracer::utils::json::detail

#endif  // DFTRACER_UTILS_JSON_PATH_INDEX_H
