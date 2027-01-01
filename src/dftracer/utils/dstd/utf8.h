// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_UTF8_H
#define DFTRACER_UTILS_DSTD_UTF8_H

#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd {

/// The length of the well-formed UTF-8 sequence that starts at `p`, or 0 when
/// the lead byte is not valid or fewer than `left` bytes (at least one) hold
/// a whole sequence. An ASCII byte gives 0 too. Overlong forms, surrogates and
/// code points past U+10FFFF are not well formed.
inline std::size_t utf8_sequence_size(const unsigned char* p,
                                      std::size_t left) {
    const unsigned char c = p[0];
    std::size_t need;
    unsigned char low = 0x80;
    unsigned char high = 0xBF;
    if (c >= 0xC2 && c <= 0xDF) {
        need = 2;
    } else if (c >= 0xE0 && c <= 0xEF) {
        need = 3;
        if (c == 0xE0) low = 0xA0;
        if (c == 0xED) high = 0x9F;
    } else if (c >= 0xF0 && c <= 0xF4) {
        need = 4;
        if (c == 0xF0) low = 0x90;
        if (c == 0xF4) high = 0x8F;
    } else {
        return 0;
    }
    if (left < need || p[1] < low || p[1] > high) return 0;
    for (std::size_t i = 2; i < need; ++i)
        if (p[i] < 0x80 || p[i] > 0xBF) return 0;
    return need;
}

/// The bytes of the first letter of `text`, which is not empty: 1 for an ASCII
/// byte and for a byte that starts no well-formed sequence.
inline std::size_t utf8_letter_size(StringView text) {
    const std::size_t size = utf8_sequence_size(
        reinterpret_cast<const unsigned char*>(text.data()), text.size());
    return size == 0 ? 1 : size;
}

/// Whether all of @p text is well-formed UTF-8.
inline bool is_utf8(StringView text) {
    const auto* p = reinterpret_cast<const unsigned char*>(text.data());
    for (std::size_t i = 0; i < text.size();) {
        const std::size_t size =
            p[i] < 0x80 ? 1 : utf8_sequence_size(p + i, text.size() - i);
        if (size == 0) return false;
        i += size;
    }
    return true;
}

/// The code point of the sequence of `size` bytes at `p` that
/// @ref utf8_sequence_size accepted.
inline std::uint32_t utf8_code_point(const unsigned char* p, std::size_t size) {
    std::uint32_t cp = p[0] & (0x7Fu >> size);
    for (std::size_t i = 1; i < size; ++i) cp = (cp << 6) | (p[i] & 0x3Fu);
    return cp;
}

/// Calls `put(char)` once for each UTF-8 byte of `cp`, at most U+10FFFF.
template <class Put>
inline void utf8_encode(std::uint32_t cp, Put&& put) {
    if (cp < 0x80) {
        put(static_cast<char>(cp));
    } else if (cp < 0x800) {
        put(static_cast<char>(0xC0 | (cp >> 6)));
        put(static_cast<char>(0x80 | (cp & 0x3F)));
    } else if (cp < 0x10000) {
        put(static_cast<char>(0xE0 | (cp >> 12)));
        put(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        put(static_cast<char>(0x80 | (cp & 0x3F)));
    } else {
        put(static_cast<char>(0xF0 | (cp >> 18)));
        put(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
        put(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
        put(static_cast<char>(0x80 | (cp & 0x3F)));
    }
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_UTF8_H
