// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_EXACT_CELLS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_EXACT_CELLS_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>

#include <cstdint>

namespace dftracer::utils::dataframe {

/// How the widest integer type that holds each cell of a type reads: Bool is a
/// signed 0 or 1.
enum class IntKind { None, Signed, Unsigned };

inline IntKind int_kind(TypeId t) noexcept {
    switch (t) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            return IntKind::Signed;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return IntKind::Unsigned;
        default:
            return IntKind::None;
    }
}

/// The reader of @ref with_exact_cells for a FLAT column that holds `T` itself.
template <class T>
auto flat_cells(const dftu_series& c) {
    const auto* raw = reinterpret_cast<const T*>(c.data.data());
    const std::uint8_t* own = c.validity.block() ? c.validity.data() : nullptr;
    return [raw, own](std::int64_t i, T& out) {
        if (own != nullptr && !bit_at(own, i)) return false;
        out = raw[i];
        return true;
    };
}

/// Calls `f(T{}, read)` with the widest type T that holds each cell of `c`
/// exactly: std::int64_t, std::uint64_t or, for a float or a Decimal, double.
/// `read(row, T& out)` is false for a null row.
template <class F>
auto with_exact_cells(const dftu_series& c, F f) {
    const dftu_series* h = &c;
    const TypeId type = physical_type(c.type);
    if (c.encoding == Encoding::Flat) {
        if (type == TypeId::Int64)
            return f(std::int64_t{}, flat_cells<std::int64_t>(c));
        if (type == TypeId::Float64) return f(0.0, flat_cells<double>(c));
    }
    switch (int_kind(type)) {
        case IntKind::Signed:
            return f(std::int64_t{}, [h](std::int64_t i, std::int64_t& out) {
                return try_cell_i64(h, i, out);
            });
        case IntKind::Unsigned:
            return f(std::uint64_t{}, [h](std::int64_t i, std::uint64_t& out) {
                if (cell_is_null(h, i)) return false;
                out = cell_u64(h, i);
                return true;
            });
        case IntKind::None:
            break;
    }
    return f(0.0, [h](std::int64_t i, double& out) {
        return try_cell_f64(h, i, out);
    });
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_EXACT_CELLS_H
