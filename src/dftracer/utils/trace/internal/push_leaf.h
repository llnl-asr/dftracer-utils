// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H
#define DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H

// The parts of a `column <cmp> scalar` predicate that a scan pushes to the
// index as a duql leaf. Internal to the trace library; not installed.

#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/query.h>

#include <cmath>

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
/// compare. With @p finite_only, a double that is not finite gives none too.
inline dstd::Optional<duql::LiteralNode> literal_of(
    const dataframe::Scalar& rhs, bool finite_only) {
    switch (rhs.tag()) {
        case DFTU_SCALAR_TAG_I64:
            return duql::LiteralNode{rhs.i64()};
        case DFTU_SCALAR_TAG_U64:
            return duql::LiteralNode{rhs.u64()};
        case DFTU_SCALAR_TAG_STR:
            return duql::LiteralNode{dstd::String(rhs.str())};
        case DFTU_SCALAR_TAG_F64:
            if (finite_only && !std::isfinite(rhs.f64())) return dstd::nullopt;
            return duql::LiteralNode{rhs.f64()};
        default:
            return dstd::nullopt;
    }
}

}  // namespace dftracer::utils::trace::internal

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_PUSH_LEAF_H
