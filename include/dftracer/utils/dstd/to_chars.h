// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_TO_CHARS_H
#define DFTRACER_UTILS_DSTD_TO_CHARS_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <system_error>
#include <type_traits>

#ifdef __APPLE__
#include <xlocale.h>
#endif

#if defined(__APPLE__) && (!defined(__MAC_OS_X_VERSION_MIN_REQUIRED) || \
                           __MAC_OS_X_VERSION_MIN_REQUIRED < 130300)
// Apple libc++ availability-gates floating-point std::to_chars to macOS
// 13.3+; fall back to snprintf on older deployment targets (cibuildwheel
// arm64 default is 11.0).
#define DFTRACER_UTILS_FP_TO_CHARS_UNAVAILABLE 1
#endif

// libc++ has no floating-point std::from_chars before LLVM 20, and Apple's
// needs macOS 26.
#if defined(DFTRACER_UTILS_FP_TO_CHARS_UNAVAILABLE) ||        \
    (defined(_LIBCPP_VERSION) && _LIBCPP_VERSION < 200000) || \
    (defined(__APPLE__) && __MAC_OS_X_VERSION_MIN_REQUIRED < 260000)
#define DFTRACER_UTILS_FP_FROM_CHARS_UNAVAILABLE 1
#endif

namespace dftracer::utils::dstd {

/// "nan" (never signed), "inf" or "-inf" into [first, last), the same text on
/// every platform. Returns past-the-end pointer, nullptr when it does not fit.
inline char* to_chars_nonfinite(char* first, char* last, double v) noexcept {
    const char* text = std::isnan(v) ? "nan" : (v < 0 ? "-inf" : "inf");
    const std::size_t n = std::strlen(text);
    if (static_cast<std::size_t>(last - first) < n) return nullptr;
    std::memcpy(first, text, n);
    return first + n;
}

namespace detail {

/// snprintf of `v` as "%.*e", "%.*f" or "%.*g". Only Apple needs it outside of
/// tests, and there a comma of the user's locale does not change the text.
template <char Form>
inline int print_double(char* text, std::size_t size, int digits,
                        double v) noexcept {
    static_assert(Form == 'e' || Form == 'f' || Form == 'g');
#ifdef __APPLE__
    return ::snprintf_l(text, size, LC_C_LOCALE,
                        Form == 'e'   ? "%.*e"
                        : Form == 'f' ? "%.*f"
                                      : "%.*g",
                        digits, v);
#else
    return std::snprintf(text, size,
                         Form == 'e'   ? "%.*e"
                         : Form == 'f' ? "%.*f"
                                       : "%.*g",
                         digits, v);
#endif
}

/// strtod or strtof, on Apple without the user's locale. Sets `end`, if given,
/// to the first byte that it did not read.
template <class T>
inline T read_float(CStringView text, char** end = nullptr) noexcept {
#ifdef __APPLE__
    if constexpr (std::is_same_v<T, double>)
        return ::strtod_l(text.c_str(), end, LC_C_LOCALE);
    else
        return ::strtof_l(text.c_str(), end, LC_C_LOCALE);
#else
    if constexpr (std::is_same_v<T, double>)
        return std::strtod(text.c_str(), end);
    else
        return std::strtof(text.c_str(), end);
#endif
}

/// What std::to_chars gives for std::chars_format::scientific, without it: the
/// fewest digits that read back as the finite `v`. Returns past-the-end pointer
/// on success, nullptr when [first, last) is too short.
template <class T>
inline char* to_chars_scientific_by_printf(char* first, char* last,
                                           T v) noexcept {
    // "-1.7976931348623157e+308" and its end mark.
    char text[25];
    const auto reads_back_as_v = [&] { return read_float<T>(text) == v; };
    char* const digit_first = text + (std::signbit(v) ? 1 : 0);
    // A normal number that digits10 digits cannot tell from its neighbors needs
    // more. A subnormal one can need fewer.
    constexpr int MOST = std::numeric_limits<T>::max_digits10;
    const bool is_subnormal = std::fabs(v) < std::numeric_limits<T>::min();
    for (int digits = is_subnormal ? 1 : std::numeric_limits<T>::digits10;
         digits <= MOST; ++digits) {
        const int n = print_double<'e'>(text, sizeof(text), digits - 1,
                                        static_cast<double>(v));
        if (n <= 0 || static_cast<std::size_t>(n) >= sizeof(text))
            return nullptr;
        char* const mark = static_cast<char*>(
            std::memchr(text, 'e', static_cast<std::size_t>(n)));
        // These digits are enough, and answer in any rounding mode.
        bool reads_back = digits == MOST || reads_back_as_v();
        if (!reads_back) {
            // The numbers above a power of two are twice as far apart as those
            // below, so the next text up can read back where the nearest does
            // not.
            char* digit = mark - 1;
            while (digit > digit_first && *digit == '9') *digit-- = '0';
            if (*digit >= '0' && *digit < '9') {
                ++*digit;
                reads_back = reads_back_as_v();
            }
        }
        if (!reads_back) continue;
        char* keep = mark;
        if (digits > 1) {
            while (keep[-1] == '0') --keep;
            if (keep[-1] == '.') --keep;
        }
        const std::size_t kept = static_cast<std::size_t>(keep - text);
        const std::size_t tail = static_cast<std::size_t>(text + n - mark);
        if (kept + tail > static_cast<std::size_t>(last - first))
            return nullptr;
        std::memcpy(first, text, kept);
        std::memcpy(first + kept, mark, tail);
        return first + kept + tail;
    }
    return nullptr;
}

/// What std::to_chars with no format gives for the finite `v`, without it: the
/// shorter of the fixed and the scientific form, fixed on a tie. Returns
/// past-the-end pointer on success, nullptr when [first, last) is too short.
template <class T>
inline char* to_chars_by_printf(char* first, char* last, T v) noexcept {
    char text[25];
    char* const end =
        to_chars_scientific_by_printf(text, text + sizeof(text) - 1, v);
    if (end == nullptr) return nullptr;
    *end = 0;
    const std::size_t room = static_cast<std::size_t>(last - first);
    const char* const lead = text + (std::signbit(v) ? 1 : 0);
    const char* const mark = std::strchr(lead, 'e');
    const int exponent = std::atoi(mark + 1);
    const int digits =
        static_cast<int>(mark - lead) - (mark - lead > 1 ? 1 : 0);
    const bool is_whole = exponent >= digits - 1;
    const int fixed = exponent < 0 ? digits + 1 - exponent
                      : is_whole   ? exponent + 1
                                   : digits + 1;
    if (fixed > end - lead) {
        const std::size_t size = static_cast<std::size_t>(end - text);
        if (size > room) return nullptr;
        std::memcpy(first, text, size);
        return first + size;
    }
    if (static_cast<std::size_t>(lead - text) +
            static_cast<std::size_t>(fixed) >
        room)
        return nullptr;
    char* out = first;
    if (lead != text) *out++ = '-';
    if (is_whole) {
        // All digits of the number, not zeros after the shortest ones.
        char whole[25];
        if (print_double<'f'>(whole, sizeof(whole), 0,
                              std::fabs(static_cast<double>(v))) != fixed)
            return nullptr;
        std::memcpy(out, whole, static_cast<std::size_t>(fixed));
        return out + fixed;
    }
    const char* digit = lead;
    const auto next = [&] {
        if (*digit == '.') ++digit;
        return *digit++;
    };
    if (exponent < 0) {
        *out++ = '0';
    } else {
        for (int i = 0; i <= exponent; ++i) *out++ = next();
    }
    *out++ = '.';
    for (int i = -1; i > exponent; --i) *out++ = '0';
    while (digit < mark) *out++ = next();
    return out;
}

/// The shortest form of `v` that reads back as `v`, into [first, last). Returns
/// past-the-end pointer on success, nullptr when it does not fit.
template <class T>
inline char* to_chars_round_trip(char* first, char* last, T v) noexcept {
    if (last <= first) return nullptr;
    if (!std::isfinite(v))
        return to_chars_nonfinite(first, last, static_cast<double>(v));
#ifdef DFTRACER_UTILS_FP_TO_CHARS_UNAVAILABLE
    return to_chars_by_printf(first, last, v);
#else
    auto [p, ec] = std::to_chars(first, last, v);
    return ec == std::errc{} ? p : nullptr;
#endif
}

}  // namespace detail

/// Format a double into [first, last), the shortest form that reads back as
/// `v`. Returns past-the-end pointer on success, nullptr on overflow/error.
inline char* to_chars_double(char* first, char* last, double v) noexcept {
    return detail::to_chars_round_trip(first, last, v);
}

/// `v` in shortest round-trip form ("2.5", not "2.500000").
inline String double_text(double v) {
    char buf[32];
    char* end = to_chars_double(buf, buf + sizeof(buf), v);
    return end ? String(buf, end) : String();
}

/// Format a float into [first, last), the shortest form that reads back as
/// `v`. Returns past-the-end pointer on success, nullptr on overflow/error.
inline char* to_chars_float(char* first, char* last, float v) noexcept {
    return detail::to_chars_round_trip(first, last, v);
}

/// `v` in shortest round-trip form for a float ("0.1", not "0.100000001").
inline String float_text(float v) {
    char buf[32];
    char* end = to_chars_float(buf, buf + sizeof(buf), v);
    return end ? String(buf, end) : String();
}

/// Format an unsigned 64-bit integer into [first, last). Returns past-the-end
/// pointer on success, nullptr on overflow. The integer std::to_chars overload
/// is available on every supported platform (only the floating-point one is
/// availability-gated), so no fallback is needed.
inline char* to_chars_u64(char* first, char* last, std::uint64_t v) noexcept {
    auto [p, ec] = std::to_chars(first, last, v);
    return ec == std::errc{} ? p : nullptr;
}

/// Signed sibling of to_chars_u64; the integer overload is always available.
inline char* to_chars_i64(char* first, char* last, std::int64_t v) noexcept {
    auto [p, ec] = std::to_chars(first, last, v);
    return ec == std::errc{} ? p : nullptr;
}

/// The decimal text of an integer.
template <class I>
inline String int_text(I v) {
    static_assert(std::is_integral_v<I>,
                  "the float std::to_chars needs macOS 13.3; use fixed_text");
    char buf[24];
    auto [p, ec] = std::to_chars(buf, buf + sizeof(buf), v);
    return ec == std::errc{} ? String(buf, p) : String();
}

/// Parse a double from @p text like std::from_chars: no leading
/// whitespace or '+', `ptr` at the first byte not consumed, `ec` set and `out`
/// left as it was when no number starts there or it is past the double range.
/// Falls back to strtod on a copy where libc++ lacks the floating-point
/// overload.
inline std::from_chars_result from_chars_double(StringView text,
                                                double& out) noexcept {
    const char* const first = text.data();
    const char* const last = first + text.size();
#ifdef DFTRACER_UTILS_FP_FROM_CHARS_UNAVAILABLE
    if (first == last || *first == ' ' || *first == '+')
        return {first, std::errc::invalid_argument};
    char buf[64];
    String longer;
    const char* copy = buf;
    // "inf" and "nan" are words. Without the cut strtod also reads "0x10".
    const char lead = text[text.size() > 1 && *first == '-' ? 1 : 0];
    if (lead != 'i' && lead != 'I' && lead != 'n' && lead != 'N')
        text = text.substr(0, text.find_first_not_of("+-.0123456789eE"));
    else
        text = text.substr(0, sizeof(buf) - 1);
    if (text.size() < sizeof(buf)) {
        buf[text.copy(buf, text.size())] = 0;
    } else {
        longer = String(text);
        copy = longer.c_str();
    }
    char* end = nullptr;
    errno = 0;
    const double v = detail::read_float<double>(copy, &end);
    if (end == copy) return {first, std::errc::invalid_argument};
    const char* const stop = first + (end - copy);
    if (errno == ERANGE && (v == 0 || std::isinf(v)))
        return {stop, std::errc::result_out_of_range};
    out = v;
    return {stop, std::errc{}};
#else
    // libc++ also writes infinity or zero for a number out of range.
    double v = 0;
    const std::from_chars_result r = std::from_chars(first, last, v);
    if (r.ec == std::errc{}) out = v;
    return r;
#endif
}

template <class T>
inline constexpr bool IS_CHARS_NUMBER =
    (std::is_integral_v<T> && !std::is_same_v<T, bool>) ||
    std::is_same_v<T, float> || std::is_same_v<T, double>;

using ToCharsResult = std::to_chars_result;
using FromCharsResult = std::from_chars_result;

/// std::to_chars for integers, and the shortest form that reads back for a
/// float or double on every platform, where std::to_chars for floating point
/// is gated on older macOS. On a short buffer `ec` is value_too_large.
template <class T>
    requires IS_CHARS_NUMBER<T>
inline ToCharsResult to_chars(char* first, char* last, T v) noexcept {
    if constexpr (std::is_integral_v<T>) {
        return std::to_chars(first, last, v);
    } else {
        char* p = std::is_same_v<T, float>
                      ? to_chars_float(first, last, static_cast<float>(v))
                      : to_chars_double(first, last, static_cast<double>(v));
        if (p == nullptr) return {last, std::errc::value_too_large};
        return {p, std::errc{}};
    }
}

/// std::to_chars for an integer in `base` 2 to 36, lowercase digits.
template <class T>
    requires(std::is_integral_v<T> && !std::is_same_v<T, bool>)
inline ToCharsResult to_chars(char* first, char* last, T v, int base) noexcept {
    return std::to_chars(first, last, v, base);
}

namespace detail {

/// `v` with `precision` digits in the given notation, as printf("%.*f") or
/// printf("%.*g") gives it. Returns past-the-end pointer on success, nullptr
/// when [first, last) is too short. Falls back to snprintf where libc++ gates
/// the floating-point overload.
template <std::chars_format Format>
inline char* to_chars_precision(char* first, char* last, double v,
                                int precision) noexcept {
    if (last <= first) return nullptr;
    if (!std::isfinite(v))
        return to_chars_nonfinite(first, last, static_cast<double>(v));
#ifdef DFTRACER_UTILS_FP_TO_CHARS_UNAVAILABLE
    const std::size_t cap = static_cast<std::size_t>(last - first);
    constexpr char FORM = Format == std::chars_format::fixed ? 'f' : 'g';
    const int n = print_double<FORM>(first, cap, precision, v);
    return n > 0 && static_cast<std::size_t>(n) < cap ? first + n : nullptr;
#else
    auto [p, ec] = std::to_chars(first, last, v, Format, precision);
    return ec == std::errc{} ? p : nullptr;
#endif
}

}  // namespace detail

/// `v` in fixed notation with `precision` decimals, exact as printf("%.*f")
/// is.
inline char* to_chars_fixed(char* first, char* last, double v,
                            int precision) noexcept {
    return detail::to_chars_precision<std::chars_format::fixed>(first, last, v,
                                                                precision);
}

/// `v` as std::to_string gives it: fixed notation with six decimals.
inline String fixed_text(double v) {
    // DBL_MAX has 309 integer digits; add sign, point and six decimals.
    char buf[320];
    char* end = to_chars_fixed(buf, buf + sizeof(buf), v, 6);
    return end ? String(buf, end) : String();
}

/// `v` with six decimals (@ref fixed_text) when that text reads back as `v`,
/// else in shortest round-trip form (@ref double_text), so two numbers never
/// share a text.
inline String exact_fixed_text(double v) {
    const double millionths = std::nearbyint(v * 1e6);
    const double size = std::fabs(millionths);
    // From 2^53 millionths on, doubles are more than a millionth apart.
    if (millionths / 1e6 == v || !(size < 0x1p53)) return fixed_text(v);
    // From 2^51 on, the product can round to the millionth next to the text.
    if (size >= 0x1p51) {
        String text = fixed_text(v);
        double read = 0;
        from_chars_double(text, read);
        if (read == v) return text;
    }
    return double_text(v);
}

/// `v` with `precision` significant digits, as printf("%.*g") gives it: the
/// shorter of fixed and scientific notation, trailing zeros removed.
inline char* to_chars_general(char* first, char* last, double v,
                              int precision) noexcept {
    return detail::to_chars_precision<std::chars_format::general>(first, last,
                                                                  v, precision);
}

/// `v` in scientific notation with the fewest digits that read back as `v`
/// ("1.5e+00"). Returns past-the-end pointer on success, nullptr when
/// [first, last) is too short.
inline char* to_chars_scientific(char* first, char* last, double v) noexcept {
    if (last <= first) return nullptr;
    if (!std::isfinite(v)) return to_chars_nonfinite(first, last, v);
#ifdef DFTRACER_UTILS_FP_TO_CHARS_UNAVAILABLE
    return detail::to_chars_scientific_by_printf(first, last, v);
#else
    auto [p, ec] = std::to_chars(first, last, v, std::chars_format::scientific);
    return ec == std::errc{} ? p : nullptr;
#endif
}

/// std::from_chars for integers, float and double on every platform: no
/// leading whitespace or '+', `ptr` at the first byte not consumed, `ec` set
/// when no number starts there or the value is out of range for T.
template <class T>
    requires IS_CHARS_NUMBER<T>
inline FromCharsResult from_chars(StringView text, T& out) noexcept {
    if constexpr (std::is_integral_v<T>) {
        return std::from_chars(text.data(), text.data() + text.size(), out);
    } else if constexpr (std::is_same_v<T, double>) {
        return from_chars_double(text, out);
    } else {
        double d = 0;
        const FromCharsResult r = from_chars_double(text, d);
        if (r.ec != std::errc{}) return r;
        if (d > static_cast<double>(std::numeric_limits<float>::max()) ||
            d < -static_cast<double>(std::numeric_limits<float>::max()))
            return {r.ptr, std::errc::result_out_of_range};
        out = static_cast<float>(d);
        return r;
    }
}

/// The decimal text of `v`, as std::to_string gives it.
template <class T>
    requires(std::is_arithmetic_v<T> && !std::is_same_v<T, bool>)
inline String to_string(T v) {
    if constexpr (std::is_integral_v<T>) {
        return int_text(v);
    } else {
        return fixed_text(static_cast<double>(v));
    }
}

/// The number that is all of `text`, or nothing when `text` is not exactly
/// one number of type T. As in std::from_chars, leading whitespace, a leading
/// '+' and trailing bytes make it nothing, and so does an out-of-range value.
template <class T>
    requires IS_CHARS_NUMBER<T>
inline Optional<T> from_chars(StringView text) {
    T value{};
    const FromCharsResult r = from_chars(text, value);
    if (r.ec != std::errc{} || r.ptr != text.data() + text.size() ||
        text.empty())
        return nullopt;
    return value;
}

}  // namespace dftracer::utils::dstd

#endif
