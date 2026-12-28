// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_FMT_H
#define DFTRACER_UTILS_JSON_FMT_H

#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/json/json_escape.h>

#include <cmath>
#include <limits>

namespace dftracer::utils::json {

/// Escape policy for dstd::fmt_with: string arguments are JSON-escaped (no
/// quotes added). The bound is the worst case of 6 bytes a byte for a string
/// under LONG_STRING bytes, and the exact escaped size, counted in one pass,
/// from there on, so a long string does not reserve up to 6 times its size.
struct JsonEscape {
    static constexpr std::size_t LONG_STRING = 64;
    static std::size_t bound(dstd::StringView s) {
        return s.size() < LONG_STRING ? 6 * s.size() : escaped_json_size(s);
    }
    static char* write(char* d, dstd::StringView s) {
        return escape_json_to(d, s);
    }
};

/// dstd::fmt with string arguments JSON-escaped; numbers, bools and chars
/// print as in dstd::fmt and dstd::fmt_detail::RawText is not escaped.
template <dstd::FixedString S, class... A>
dstd::String fmt(const A&... a) {
    return dstd::fmt_with<JsonEscape, S>(a...);
}

/// dstd::fmt_to with string arguments JSON-escaped. The cut, when the text
/// does not fit, falls on the escaped text.
template <dstd::FixedString S, class... A>
dstd::FmtResult fmt_to(char* buf, std::size_t cap, const A&... a) {
    return dstd::fmt_to_with<JsonEscape, S>(buf, cap, a...);
}

/// The number that stands for infinity in a JSON cell. It is valid JSON, which
/// has no name for infinity, a reader of doubles takes it as one, and as text
/// it sorts after every other number.
inline constexpr dstd::StringView INFINITY_TEXT = "9e999";

/// `v` as JSON text in its shortest round-trip form: an infinity is @ref
/// INFINITY_TEXT with its sign, and NaN is null.
inline dstd::String double_text(double v) {
    if (std::isnan(v)) return "null";
    if (std::isinf(v))
        return dstd::fmt<"{}{}">(v < 0 ? "-" : "", INFINITY_TEXT);
    return dstd::double_text(v);
}

/// The infinity that @ref double_text writes as `text`, if it writes one.
/// std::from_chars refuses that text on some platforms.
inline dstd::Optional<double> infinity_of(dstd::StringView text) {
    const bool is_negative = text.starts_with('-');
    if (text.substr(is_negative ? 1 : 0) != INFINITY_TEXT) return dstd::nullopt;
    const double v = std::numeric_limits<double>::infinity();
    return is_negative ? -v : v;
}

}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_FMT_H
