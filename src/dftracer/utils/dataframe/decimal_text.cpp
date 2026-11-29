// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/decimal_text.h>

namespace dftracer::utils::dataframe {

void append_decimal128(dstd::String& out, I128 v, std::int32_t scale) {
    char digits[40];
    std::size_t n = 0;
    U128 mag = abs_u128(v);
    do {
        digits[n++] = static_cast<char>('0' + static_cast<int>(mag % 10));
        mag /= 10;
    } while (mag != 0);
    if (v < 0) out += '-';
    const bool zero = n == 1 && digits[0] == '0';
    if (scale <= 0) {
        while (n) out += digits[--n];
        if (!zero) out.append(static_cast<std::size_t>(-scale), '0');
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
