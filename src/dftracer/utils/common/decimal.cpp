// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/decimal.h>
#include <dftracer/utils/dstd/ascii.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/to_chars.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <system_error>

namespace dftracer::utils::common {

namespace {

constexpr int MAX_DIGITS = 37;
// Past any power that a double or 128 bits hold, and far from the int range.
constexpr int MAX_EXPONENT = 1'000'000;

}  // namespace

dstd::Optional<dstd::int128_t> Decimal::whole() const {
    if (!is_exact) return dstd::nullopt;
    if (digits == 0) return digits;
    dstd::int128_t value = digits;
    for (int e = exponent; e < 0; ++e) {
        if (value % 10 != 0) return dstd::nullopt;
        value /= 10;
    }
    for (int e = exponent; e > 0; --e)
        if (dstd::bits::mul_overflow(value, dstd::int128_t{10}, &value))
            return dstd::nullopt;
    return value;
}

double Decimal::nearest() const {
    constexpr dstd::uint128_t HALF = 10'000'000'000'000'000'000U;
    const bool is_negative = digits < 0;
    const auto size = is_negative ? -static_cast<dstd::uint128_t>(digits)
                                  : static_cast<dstd::uint128_t>(digits);
    const dstd::String text = dstd::fmt<"{}{}{:019}e{}">(
        is_negative ? "-" : "", static_cast<std::uint64_t>(size / HALF),
        static_cast<std::uint64_t>(size % HALF), exponent);
    double value = 0;
    if (dstd::from_chars(dstd::StringView(text), value).ec ==
        std::errc::result_out_of_range) {
        value = exponent < 0 ? 0 : std::numeric_limits<double>::infinity();
        if (is_negative) value = -value;
    }
    return value;
}

dstd::Optional<Decimal> parse_decimal(dstd::StringView text) {
    const bool is_negative = !text.empty() && text.front() == '-';
    if (is_negative) text.remove_prefix(1);
    Decimal out;
    int kept = 0;
    std::int64_t exponent = 0;
    bool has_rest = false;
    const auto take_digits = [&](bool is_fraction) {
        std::size_t n = 0;
        for (; n < text.size() && dstd::is_ascii_digit(text[n]); ++n) {
            const int digit = text[n] - '0';
            if (kept == MAX_DIGITS) {
                has_rest = has_rest || digit != 0;
                if (!is_fraction) ++exponent;
                continue;
            }
            out.digits = out.digits * 10 + digit;
            if (out.digits != 0) ++kept;
            if (is_fraction) --exponent;
        }
        text.remove_prefix(n);
        return n > 0;
    };
    if (!take_digits(false)) return dstd::nullopt;
    if (!text.empty() && text.front() == '.') {
        text.remove_prefix(1);
        if (!take_digits(true)) return dstd::nullopt;
    }
    if (!text.empty() && (text.front() == 'e' || text.front() == 'E')) {
        text.remove_prefix(1);
        const bool is_down = !text.empty() && text.front() == '-';
        if (is_down || (!text.empty() && text.front() == '+'))
            text.remove_prefix(1);
        if (text.empty()) return dstd::nullopt;
        std::int64_t power = 0;
        for (; !text.empty() && dstd::is_ascii_digit(text.front());
             text.remove_prefix(1))
            power = std::min<std::int64_t>(power * 10 + (text.front() - '0'),
                                           MAX_EXPONENT);
        exponent += is_down ? -power : power;
    }
    if (!text.empty()) return dstd::nullopt;
    if (has_rest) {
        out.is_exact = false;
        out.digits = out.digits * 10 + 1;
        --exponent;
    }
    for (; out.digits != 0 && out.digits % 10 == 0; out.digits /= 10)
        ++exponent;
    if (is_negative) out.digits = -out.digits;
    out.exponent = static_cast<int>(
        std::clamp<std::int64_t>(exponent, -MAX_EXPONENT, MAX_EXPONENT));
    return out;
}

}  // namespace dftracer::utils::common
