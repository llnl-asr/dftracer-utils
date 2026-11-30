// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_TYPE_PROMOTION_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_TYPE_PROMOTION_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/types.h>

namespace dftracer::utils::dataframe {

/// The type @ref promote_for_arithmetic gives a column of type @p t.
constexpr TypeId arithmetic_type(TypeId t) noexcept {
    if (t == TypeId::Float16) return TypeId::Float32;
    if (t == TypeId::Decimal128 || t == TypeId::Decimal256)
        return TypeId::Float64;
    return t;
}

/// Applies the one arithmetic/reduction promotion every such kernel entry
/// point runs before dispatch (see is_arithmetic_type's documentation):
/// Float16 -> Float32 (exact) and Decimal128/Decimal256 -> Float64 (lossy).
/// Every other type, including the plain numeric ones, passes through
/// unchanged. Returns `v` itself when no promotion applies; otherwise returns
/// a new column via `owned`, which the caller must dftu_series_free.
inline const dftu_series* promote_for_arithmetic(const dftu_series* v,
                                                 dftu_series*& owned) {
    owned = nullptr;
    const TypeId to = arithmetic_type(v->type);
    if (to != v->type) owned = dftu_series_cast(v, static_cast<dftu_dtype>(to));
    return owned != nullptr ? owned : v;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_TYPE_PROMOTION_H
