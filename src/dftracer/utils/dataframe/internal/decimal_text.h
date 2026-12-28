// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_DECIMAL_TEXT_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_DECIMAL_TEXT_H

#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// Appends the exact text of the unscaled decimal `v` at `scale`: "-12.340"
/// for -12340 at scale 3, and "1200" for 12 at scale -2.
void append_decimal128(dstd::String& out, I128 v, std::int32_t scale);
/// As above for a Decimal256.
void append_decimal256(dstd::String& out, const Limbs256& v,
                       std::int32_t scale);

/// The most bytes these texts take for a Decimal128, or for a Decimal256 when
/// `is_wide`, at `scale`.
std::size_t decimal_text_bytes(bool is_wide, std::int32_t scale);

/// The unscaled value of `text` ("-12.34", "7", "1200") at `scale`, or none
/// when it is not a plain decimal, needs more fraction digits than `scale`
/// keeps, or has more than `precision` digits.
dstd::Optional<I128> parse_decimal128(dstd::StringView text,
                                      std::int32_t precision,
                                      std::int32_t scale);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_DECIMAL_TEXT_H
