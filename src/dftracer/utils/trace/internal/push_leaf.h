// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H
#define DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H

// The duql leaves of a column expression that filters the events of a scan.
// Internal to the trace library and its bindings; not installed.

#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/builder.h>
#include <dftracer/utils/duql/query.h>

#include <cmath>
#include <utility>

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

/// `field in values`. The engine's is_in is false for a null and the duql one
/// is unknown, which differs only under an odd number of NOTs (`negated`).
/// There `and` makes an unknown false, and only a row whose value is in
/// `values` costs one compare more.
inline duql::Expr in_list(dstd::StringView field,
                          dstd::Vector<duql::LiteralNode> values,
                          bool negated) {
    using duql::detail::QueryAccess;
    dstd::String known;
    if (negated)
        known = values.empty() ? dstd::String("false")
                               : dstd::fmt<"({}) is not null">(
                                     duql::field_cmp(field, duql::CompareOp::Eq,
                                                     values.front())
                                         .to_string());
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
