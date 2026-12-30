// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_NUMPY_TYPES_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_NUMPY_TYPES_H

#include <dftracer/utils/dataframe/types.h>

#include <cstddef>

namespace dftracer::utils::dataframe {

constexpr bool is_signed_int_id(TypeId t) noexcept {
    return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
           t == TypeId::Int64;
}

constexpr bool is_unsigned_int_id(TypeId t) noexcept {
    return t == TypeId::Uint8 || t == TypeId::Uint16 || t == TypeId::Uint32 ||
           t == TypeId::Uint64;
}

/// Text or bytes.
inline bool is_bytes_type(TypeId t) noexcept {
    const TypeId p = physical_type(t);
    return p == TypeId::String || p == TypeId::Binary ||
           p == TypeId::LargeString || p == TypeId::LargeBinary;
}

constexpr bool is_float_id(TypeId t) noexcept {
    return t == TypeId::Float16 || t == TypeId::Float32 || t == TypeId::Float64;
}

constexpr std::size_t numeric_width(TypeId t) noexcept {
    switch (t) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Uint8:
            return 1;
        case TypeId::Int16:
        case TypeId::Uint16:
        case TypeId::Float16:
            return 2;
        case TypeId::Int32:
        case TypeId::Uint32:
        case TypeId::Float32:
            return 4;
        default:
            return 8;
    }
}

/// numpy's result type of a binary op on two columns of @p a and @p b: Bool
/// takes the other type, a float takes the smallest float that holds the
/// other side's integers, and a signed and unsigned mix takes the next wider
/// signed type, Float64 past Int64. A Decimal counts as Float64.
constexpr TypeId numpy_result_type(TypeId a, TypeId b) noexcept {
    if (a == TypeId::Decimal128 || a == TypeId::Decimal256) a = TypeId::Float64;
    if (b == TypeId::Decimal128 || b == TypeId::Decimal256) b = TypeId::Float64;
    if (a == b) return a;
    if (a == TypeId::Bool) return b;
    if (b == TypeId::Bool) return a;
    if (is_float_id(a) || is_float_id(b)) {
        const TypeId f = is_float_id(a) ? a : b;
        const TypeId o = is_float_id(a) ? b : a;
        const std::size_t need = is_float_id(o)          ? numeric_width(o)
                                 : numeric_width(o) == 1 ? 2
                                 : numeric_width(o) == 2 ? 4
                                                         : 8;
        const std::size_t w = numeric_width(f) > need ? numeric_width(f) : need;
        return w == 2   ? TypeId::Float16
               : w == 4 ? TypeId::Float32
                        : TypeId::Float64;
    }
    const std::size_t wa = numeric_width(a);
    const std::size_t wb = numeric_width(b);
    if (is_signed_int_id(a) == is_signed_int_id(b)) return wa >= wb ? a : b;
    const TypeId s = is_signed_int_id(a) ? a : b;
    const std::size_t wu = is_signed_int_id(a) ? wb : wa;
    if (numeric_width(s) > wu) return s;
    return wu == 1   ? TypeId::Int16
           : wu == 2 ? TypeId::Int32
           : wu == 4 ? TypeId::Int64
                     : TypeId::Float64;
}

/// The type a running sum or a running product gives a column of type @p t,
/// as pandas gives it: an integer takes the 64-bit type of its sign, because a
/// sum of Uint8 cells passes 255, and a float keeps its own width. A duration
/// scans as the ticks it already counts, so it keeps its type too.
constexpr TypeId running_type(TypeId t) noexcept {
    if (is_signed_int_id(t)) return TypeId::Int64;
    if (is_unsigned_int_id(t)) return TypeId::Uint64;
    return t;
}

/// The type a difference gives, as pandas gives it: a float keeps its width,
/// int8 and int16 give a Float32 and every other integer a Float64, since the
/// difference of two 64-bit cells passes int64. A temporal column differs by
/// the Int64 ticks its window plan subtracts, so that is what the fall-through
/// answers.
constexpr TypeId diff_type(TypeId t) noexcept {
    if (t == TypeId::Int8 || t == TypeId::Int16) return TypeId::Float32;
    if (is_float_id(t)) return t;
    if (t == TypeId::Int32 || t == TypeId::Int64 || is_unsigned_int_id(t))
        return TypeId::Float64;
    return TypeId::Int64;
}

/// The type a kernel computes a @p result typed op in: Float32 for Float16
/// (numpy's half loops compute in float and round back), else the type.
constexpr TypeId compute_type(TypeId result) noexcept {
    return result == TypeId::Float16 ? TypeId::Float32 : result;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_NUMPY_TYPES_H
