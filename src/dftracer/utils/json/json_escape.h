// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_JSON_ESCAPE_H
#define DFTRACER_UTILS_JSON_JSON_ESCAPE_H

#include <dftracer/utils/dstd/escape_letters.h>
#include <dftracer/utils/dstd/hex.h>
#include <dftracer/utils/dstd/string.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace dftracer::utils::json {

namespace detail {

/// What a byte becomes in a JSON string: itself, a backslash and one letter,
/// or `\u00XX`.
inline constexpr std::uint8_t ESCAPE_NONE = 0;
inline constexpr std::uint8_t ESCAPE_UNICODE = 1;

/// Bytes an escaped byte adds to its own: 0 for a byte written as is, 1 for a
/// short escape, 5 for `\u00XX`.
constexpr std::array<std::uint8_t, 256> make_escape_extra() {
    std::array<std::uint8_t, 256> t{};
    for (std::size_t i = 0; i < 256; ++i) {
        if (dstd::ESCAPE_LETTER[i] != 0)
            t[i] = 1;
        else if (i < 0x20)
            t[i] = 5;
    }
    return t;
}

inline constexpr std::array<std::uint8_t, 256> ESCAPE_EXTRA =
    make_escape_extra();

}  // namespace detail

/// The exact size of the JSON-escaped form of `s`, in one pass over it.
inline std::size_t escaped_json_size(dstd::StringView s) {
    std::size_t extra = 0;
    for (const char c : s)
        extra += detail::ESCAPE_EXTRA[static_cast<unsigned char>(c)];
    return s.size() + extra;
}

/// Writes the JSON-escaped form of `s`, as @ref append_json_escaped gives it,
/// to `dst`, which has room for @ref escaped_json_size of `s` bytes. Copies
/// each run of plain bytes at once. Returns the end of the written bytes.
inline char* escape_json_to(char* dst, dstd::StringView s) {
    const char* const end = s.data() + s.size();
    const char* run = s.data();
    for (const char* p = run; p != end; ++p) {
        const unsigned char u = static_cast<unsigned char>(*p);
        if (detail::ESCAPE_EXTRA[u] == 0) continue;
        const std::size_t clean = static_cast<std::size_t>(p - run);
        if (clean != 0) {
            std::memcpy(dst, run, clean);
            dst += clean;
        }
        run = p + 1;
        *dst++ = '\\';
        if (const char letter = dstd::ESCAPE_LETTER[u]; letter != 0) {
            *dst++ = letter;
        } else {
            *dst++ = 'u';
            *dst++ = '0';
            *dst++ = '0';
            *dst++ = dstd::HEX_LOWER[u >> 4];
            *dst++ = dstd::HEX_LOWER[u & 15];
        }
    }
    const std::size_t clean = static_cast<std::size_t>(end - run);
    if (clean != 0) {
        std::memcpy(dst, run, clean);
        dst += clean;
    }
    return dst;
}

/// Append the JSON-escaped form of `s` (quotes, backslash, the standard
/// control-character shorthands, and `\uXXXX` for every other control
/// character below 0x20, all required by the JSON spec) to `out`. No
/// temporary allocation, so callers building a JSON line in a loop don't
/// churn a string per field.
inline void append_json_escaped(dstd::String& out, dstd::StringView s) {
    const std::size_t size = escaped_json_size(s);
    if (size == s.size()) {
        out.append(s.data(), s.size());
        return;
    }
    const std::size_t at = out.size();
    out.resize(at + size);
    escape_json_to(out.data() + at, s);
}

/// Like @ref append_json_escaped, but backspace and form feed are written as
/// `\u0008` and `\u000c`, not as their short escapes.
inline void append_json_escaped_no_bf(dstd::String& out, dstd::StringView s) {
    for (char c : s) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (const auto u = static_cast<unsigned char>(c); u < 0x20) {
                    out += "\\u00";
                    out += dstd::HEX_LOWER[u >> 4];
                    out += dstd::HEX_LOWER[u & 15];
                } else {
                    out += c;
                }
        }
    }
}

/// Escape a string for embedding in a JSON string literal.
inline dstd::String escape_json_string(dstd::StringView s) {
    dstd::String result;
    result.reserve(s.size());
    append_json_escaped(result, s);
    return result;
}

}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_JSON_ESCAPE_H
