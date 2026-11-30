// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_NATIVE_TRANSFORM_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_NATIVE_TRANSFORM_H

#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <optional>

namespace dftracer::utils::dataframe {

/// The group-wise transform `kind` over `plan`, grouped by `keys`, as one
/// native plan step instead of a window, a sort by row number and a
/// projection: cumsum, cummax, cummin, cumprod, cumcount, shift (a
/// non-negative `n` up to 1024), diff and ffill over integer and float
/// columns. `typed` is the schema the composed plan declares; the step returns
/// those columns, in the input row order. Empty when the kind, a column type or
/// a column name is not covered, and the caller then composes the plan.
dstd::Optional<LazyFrame> native_group_transform(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, std::int64_t n, const Schema& typed);

/// `plan` with its last step, a frame op that keeps its input columns and
/// appends `appended`, declaring those column types, so the plan's schema
/// knows them before it runs. `plan` itself when the last step is no such op.
LazyFrame declare_appended_types(const LazyFrame& plan,
                                 dstd::Span<const DataType> appended);

/// The window plan of the same transform: what the native step must equal.
dstd::Result<LazyFrame> composed_group_transform(
    const LazyFrame& plan, dstd::Span<const dstd::String> keys,
    GroupwiseOp kind, std::int64_t n, RankMethod method, bool ascending);

/// The rows the native transform has grouped on one numeric key column with no
/// key string, since the process started. For tests: a plan that should take
/// that path raises it by its row count.
std::uint64_t native_transform_single_key_rows();

/// The morsels the streaming column op and the streaming with_column have run
/// since the process started. For tests: a plan that should take that path
/// raises it by its morsel count.
std::uint64_t column_scan_morsels();

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_NATIVE_TRANSFORM_H
