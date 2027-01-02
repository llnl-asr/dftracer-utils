// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VARWIDTH_OFFSETS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VARWIDTH_OFFSETS_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/result.h>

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

/// The type with 64-bit offsets of the text type `type`.
constexpr TypeId wide_text_type(TypeId type) noexcept {
    return narrow_varwidth_type(type) == TypeId::String ? TypeId::LargeString
                                                        : TypeId::LargeBinary;
}

/// Whether a FLAT column of `type` has offsets: a text, a list or a map.
constexpr bool has_offsets(TypeId type) noexcept {
    switch (type) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::List:
        case TypeId::Map:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::LargeList:
            return true;
        default:
            return false;
    }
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

/// Writes the `n` offsets at `from` to `to`, each with `by` added.
template <class To, class From, class By>
void move_offsets(const From* from, std::int64_t n, By by, To* to) {
    for (std::int64_t i = 0; i < n; ++i) to[i] = static_cast<To>(from[i] + by);
}

/// The `n + 1` offsets at `from` counted from the first of them.
template <class Off>
dstd::Result<BufferView> offsets_from_zero(const Off* from, std::int64_t n) {
    DFTRACER_UTILS_TRY(
        BufferView out,
        try_make_buffer((static_cast<std::size_t>(n) + 1) * sizeof(Off)));
    move_offsets(from, n + 1, -from[0], reinterpret_cast<Off*>(writable(out)));
    return out;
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
