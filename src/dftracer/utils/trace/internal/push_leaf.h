// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H
#define DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H

// The duql leaves of a column expression that filters the events of a scan.
// Internal to the trace library and its bindings; not installed.

#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/numpy_types.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builder.h>
#include <dftracer/utils/duql/query.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>
#include <variant>

namespace dftracer::utils::trace::internal {

/// The duql comparison that stands for `op`.
inline duql::CompareOp compare_of(dataframe::CmpOp op) {
    switch (op) {
        case dataframe::CmpOp::Gt:
            return duql::CompareOp::Gt;
        case dataframe::CmpOp::Ge:
            return duql::CompareOp::Ge;
        case dataframe::CmpOp::Lt:
            return duql::CompareOp::Lt;
        case dataframe::CmpOp::Le:
            return duql::CompareOp::Le;
        case dataframe::CmpOp::Eq:
            return duql::CompareOp::Eq;
        case dataframe::CmpOp::Ne:
            return duql::CompareOp::Ne;
    }
    return duql::CompareOp::Eq;
}

/// The duql literal of `rhs`; none for a scalar of a type the index cannot
/// compare and for a double that is not finite, which has no duql text.
inline dstd::Optional<duql::LiteralNode> literal_of(
    const dataframe::Scalar& rhs) {
    switch (rhs.tag()) {
        case DFTU_SCALAR_TAG_I64:
            return duql::LiteralNode{rhs.i64()};
        case DFTU_SCALAR_TAG_U64:
            return duql::LiteralNode{rhs.u64()};
        case DFTU_SCALAR_TAG_STR:
            return duql::LiteralNode{dstd::String(rhs.str())};
        case DFTU_SCALAR_TAG_F64:
            if (!std::isfinite(rhs.f64())) return dstd::nullopt;
            return duql::LiteralNode{rhs.f64()};
        default:
            return dstd::nullopt;
    }
}

/// The duql literals of the values of an is_in; none when one of them is null,
/// has no literal (see literal_of) or is above the int64 range, which duql text
/// cannot hold, and for JSON, whose text is not the value.
inline dstd::Optional<dstd::Vector<duql::LiteralNode>> literals_of(
    const dataframe::Series& column) {
    using dataframe::TypeId;
    if (column.is_json()) return dstd::nullopt;
    TypeId type = column.type();
    if (dataframe::is_signed_int_id(type))
        type = TypeId::Int64;
    else if (dataframe::is_unsigned_int_id(type))
        type = TypeId::Uint64;
    else if (dataframe::is_float_id(type))
        type = TypeId::Float64;
    else if (type != TypeId::String && type != TypeId::LargeString)
        return dstd::nullopt;
    dataframe::Series values =
        column.is_flat() ? column.share() : column.materialize();
    if (values.type() != type) values = values.cast(type);
    if (!values.valid() || values.null_count() != 0) return dstd::nullopt;
    if (type == TypeId::Uint64) {
        const std::uint64_t* u = values.data<std::uint64_t>();
        if (std::any_of(u, u + values.length(), [](std::uint64_t v) {
                return v > static_cast<std::uint64_t>(
                               std::numeric_limits<std::int64_t>::max());
            }))
            return dstd::nullopt;
    }
    const auto value_at = [&](std::int64_t i) -> dataframe::Scalar {
        if (type == TypeId::Int64)
            return dataframe::i64(values.data<std::int64_t>()[i]);
        if (type == TypeId::Uint64)
            return dataframe::i64(
                static_cast<std::int64_t>(values.data<std::uint64_t>()[i]));
        if (type == TypeId::Float64)
            return dataframe::f64(values.data<double>()[i]);
        return dataframe::str(values.string_at(i));
    };
    dstd::Vector<duql::LiteralNode> out;
    out.reserve(static_cast<std::size_t>(values.length()));
    for (std::int64_t i = 0; i < values.length(); ++i) {
        auto literal = literal_of(value_at(i));
        if (!literal) return dstd::nullopt;
        out.push_back(std::move(*literal));
    }
    return out;
}

/// `field in values`, where a bool stands after the numbers. The engine's
/// is_in is false for a null and the duql one is unknown, which differs only
/// under an odd number of NOTs (`negated`). There `and` makes an unknown false,
/// and only a row whose value is in `values` costs one compare more.
inline duql::Expr in_list(dstd::StringView field,
                          dstd::Vector<duql::LiteralNode> values,
                          bool negated) {
    using duql::detail::QueryAccess;
    const auto known_beside = [&](const duql::LiteralNode& value) {
        return dstd::fmt<"({}) is not null">(
            duql::field_cmp(field, duql::CompareOp::Eq, value).to_string());
    };
    dstd::String known;
    if (negated && values.empty()) {
        known = "false";
    } else if (negated) {
        known = known_beside(values.front());
        // A bool compares with no number.
        if (std::holds_alternative<bool>(values.back().value))
            known = dstd::fmt<"({} or {})">(known, known_beside(values.back()));
    }
    duql::Expr in = QueryAccess::expr(duql::detail::make_node(
        duql::detail::InNode{duql::detail::field_node(field),
                             duql::detail::ArrayNode{std::move(values), {}}}));
    if (!negated) return in;
    return std::move(in) &&
           QueryAccess::expr(duql::detail::make_node(
               duql::detail::ExprLeaf{nullptr, std::move(known)}));
}

}  // namespace dftracer::utils::trace::internal

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H
