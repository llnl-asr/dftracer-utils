// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VARWIDTH_OFFSETS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VARWIDTH_OFFSETS_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/types.h>

#include <cstddef>
#include <cstdint>
#include <memory>

// String/Binary/List columns carry int32 offsets and their Large* variants
// int64 ones, in the one `offsets` buffer. A kernel's hot loop is written once
// as a template on the width `Off`, and the caller dispatches once, at the
// entry point, on the column's type - not per row.
namespace dftracer::utils::dataframe {

// String and LargeString, Binary and LargeBinary, List and LargeList differ
// only in the width of their offsets.
constexpr bool same_offset_family(TypeId a, TypeId b) noexcept {
    return a != b && narrow_varwidth_type(a) == narrow_varwidth_type(b);
}

/// The bytes of the offsets of `n` rows of a text or a list of `type`.
constexpr std::size_t offsets_bytes(TypeId type, std::int64_t n) noexcept {
    return (static_cast<std::size_t>(n) + 1) * (is_wide_offset_type(type)
                                                    ? sizeof(std::int64_t)
                                                    : sizeof(std::int32_t));
}

/// The bytes of @ref Series::nulls of `n` rows of the flat type `type`.
constexpr std::size_t nulls_bytes(const DataType& type,
                                  std::int64_t n) noexcept {
    const std::size_t cells =
        type.id == TypeId::Bool ? buffer_bytes(type.id, n)
        : byte_width(type) ? static_cast<std::size_t>(n) * *byte_width(type)
                           : offsets_bytes(type.id, n);
    return cells + static_cast<std::size_t>((n + 7) / 8);
}

/// The offsets buffer of `c`, read at width `Off`.
template <class Off>
inline const BufferView& offsets_of(const dftu_series& c) {
    return c.offsets;
}
template <class Off>
inline BufferView& offsets_of(dftu_series& c) {
    return c.offsets;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VARWIDTH_OFFSETS_H
