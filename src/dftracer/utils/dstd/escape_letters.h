// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_ESCAPE_LETTERS_H
#define DFTRACER_UTILS_DSTD_ESCAPE_LETTERS_H

#include <array>

namespace dftracer::utils::dstd {

constexpr std::array<char, 256> make_escape_letters() {
    std::array<char, 256> t{};
    t[static_cast<unsigned char>('"')] = '"';
    t[static_cast<unsigned char>('\\')] = '\\';
    t[static_cast<unsigned char>('\b')] = 'b';
    t[static_cast<unsigned char>('\f')] = 'f';
    t[static_cast<unsigned char>('\n')] = 'n';
    t[static_cast<unsigned char>('\r')] = 'r';
    t[static_cast<unsigned char>('\t')] = 't';
    return t;
}

/// The letter after the backslash for a byte with a short escape in a JSON or
/// double-quoted YAML string, 0 for any other byte.
inline constexpr std::array<char, 256> ESCAPE_LETTER = make_escape_letters();

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_ESCAPE_LETTERS_H
