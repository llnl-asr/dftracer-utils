// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/bits.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// The bytes a null row of `col`, in any layout, takes once gathered: its
/// value, or each child a struct or fixed-size list fills for it, and a
/// validity bit. A gather of a fixed-size list lists its child rows too.
inline std::size_t null_row_bytes(const dftu_series& col) {
    constexpr std::size_t OFFSET_ROW_BYTES = 16;
    const dftu_series& c = *type_source(&col);
    if (const auto w = byte_width(c.type, c.fixed_size())) return *w + 1;
    if (c.type == TypeId::Struct) {
        std::size_t row = 1;
        for (const dftu_nested& f : c.nested)
            row = dstd::bits::add_sat(row, null_row_bytes(*f.series));
        return row;
    }
    if (c.type == TypeId::FixedSizeList && c.child())
        return dstd::bits::add_sat(
            dstd::bits::mul_sat(
                static_cast<std::size_t>(std::max(c.fixed_size(), 0)),
                dstd::bits::add_sat(null_row_bytes(*c.child()),
                                    sizeof(std::int64_t))),
            std::size_t{1});
    return OFFSET_ROW_BYTES + 1;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_NULL_ROW_H
