// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_COMMON_DECIMAL_H
#define DFTRACER_UTILS_COMMON_DECIMAL_H

#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

namespace dftracer::utils::common {

/// The number `digits * 10^exponent`.
struct Decimal {
    dstd::int128_t digits = 0;
    int exponent = 0;
    /// Whether `digits` holds each digit of the text, not one in place of many.
    bool is_exact = true;

    /// The number when it is an exact whole one that fits 128 bits.
    dstd::Optional<dstd::int128_t> whole() const;
    /// The nearest double, or an infinity past the double range.
    double nearest() const;
};

/// The number that is all of `text`: digits with an optional '-', fraction and
/// exponent, or nothing for any other text. After 37 digits it keeps only
/// whether a later one is not zero.
dstd::Optional<Decimal> parse_decimal(dstd::StringView text);

}  // namespace dftracer::utils::common

#endif  // DFTRACER_UTILS_COMMON_DECIMAL_H
