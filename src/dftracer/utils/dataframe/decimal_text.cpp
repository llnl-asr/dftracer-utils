// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/decimal_text.h>

#include <algorithm>

namespace dftracer::utils::dataframe {

namespace {

// Appends the digits of a value, the lowest first, at `scale`.
void append_scaled(dstd::String& out, dstd::StringView digits, bool negative,
                   std::int64_t scale) {
    std::size_t n = digits.size();
    const bool zero = n == 1 && digits[0] == '0';
    const std::size_t zeros =
        scale < 0 && !zero ? static_cast<std::size_t>(-scale) : 0;
    // A caller that keeps the text pays for its size, not for a doubled one.
    if (out.empty())
        out.reserve((negative ? 1 : 0) +
                    (scale <= 0 ? n + zeros
                                : std::max(n + 1, static_cast<std::size_t>(
                                                      scale + 2))));
    if (negative) out += '-';
    if (scale <= 0) {
        while (n) out += digits[--n];
        out.append(zeros, '0');
        return;
    }
    const auto frac = static_cast<std::size_t>(scale);
    if (n <= frac) {
        out += "0.";
        out.append(frac - n, '0');
    } else {
        while (n > frac) out += digits[--n];
        out += '.';
    }
    while (n) out += digits[--n];
}

}  // namespace

void append_decimal128(dstd::String& out, I128 v, std::int32_t scale) {
    char digits[40];
    std::size_t n = 0;
    U128 mag = abs_u128(v);
    do {
        digits[n++] = static_cast<char>('0' + static_cast<int>(mag % 10));
        mag /= 10;
    } while (mag != 0);
    append_scaled(out, dstd::StringView(digits, n), v < 0, scale);
}

void append_decimal256(dstd::String& out, const Limbs256& v,
                       std::int32_t scale) {
    char digits[80];
    std::size_t n = 0;
    Limbs256 mag = abs256(v);
    do {
        U128 rest = 0;
        for (std::size_t w = mag.size(); w-- > 0;) {
            rest = (rest << 64) | mag[w];
            mag[w] = static_cast<std::uint64_t>(rest / 10);
            rest %= 10;
        }
        digits[n++] = static_cast<char>('0' + static_cast<int>(rest));
    } while (mag != Limbs256{});
    append_scaled(out, dstd::StringView(digits, n), is_negative256(v), scale);
}

std::size_t decimal_text_bytes(bool is_wide, std::int32_t scale) {
    // A sign, a zero, a point and the digits of the widest value.
    const std::size_t widest = 3 + (is_wide ? 77 : 39);
    if (scale < 0)
        return widest +
               static_cast<std::size_t>(-static_cast<std::int64_t>(scale));
    return std::max(widest, static_cast<std::size_t>(scale) + 3);
}

dstd::Optional<I128> parse_decimal128(dstd::StringView text,
                                      std::int32_t precision,
                                      std::int32_t scale) {
    std::size_t at = 0;
    const bool negative = !text.empty() && text[0] == '-';
    if (negative) at = 1;
    dstd::StringView whole = text.substr(at);
    dstd::StringView frac;
    if (const auto dot = whole.find('.'); dot != dstd::StringView::npos) {
        frac = whole.substr(dot + 1);
        whole = whole.substr(0, dot);
        if (frac.empty()) return dstd::nullopt;
    }
    if (whole.empty()) return dstd::nullopt;
    for (const dstd::StringView part : {whole, frac})
        for (const char c : part)
            if (c < '0' || c > '9') return dstd::nullopt;
    const auto is_zero = [](dstd::StringView digits) {
        return digits.find_first_not_of('0') == dstd::StringView::npos;
    };
    if (is_zero(whole) && is_zero(frac)) {
        if (precision <= 0) return dstd::nullopt;
        return I128{0};
    }
    while (!frac.empty() && static_cast<std::int32_t>(frac.size()) > scale &&
           frac.back() == '0')
        frac.remove_suffix(1);
    std::int32_t shift = scale - static_cast<std::int32_t>(frac.size());
    if (shift < 0 && !frac.empty()) return dstd::nullopt;
    while (shift < 0) {
        if (whole.empty() || whole.back() != '0') return dstd::nullopt;
        whole.remove_suffix(1);
        ++shift;
    }
    U128 mag = 0;
    std::int32_t significant = 0;
    for (const dstd::StringView part : {whole, frac})
        for (const char c : part) {
            if (mag == 0 && c == '0') continue;
            if (++significant > DECIMAL128_MAX_PRECISION) return dstd::nullopt;
            mag = mag * 10 + static_cast<U128>(c - '0');
        }
    if (mag != 0) {
        if (significant + shift > DECIMAL128_MAX_PRECISION)
            return dstd::nullopt;
        mag *= pow10_u128(shift);
    }
    const I128 v = negative ? -static_cast<I128>(mag) : static_cast<I128>(mag);
    if (!i128_fits_precision(v, precision)) return dstd::nullopt;
    return v;
}

}  // namespace dftracer::utils::dataframe
