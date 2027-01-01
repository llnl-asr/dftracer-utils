// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_PRUNE_H
#define DFTRACER_UTILS_ARTIFACT_PRUNE_H

#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// Clears in @p parts, one flag for each part, those that have no row which
/// @p filters all pass, as the bounds and the filters of the file tell. Column
/// `i` of a filter is the node `columns[i]`. Gives a vote for each filter,
/// `Inexact` for one that was asked.
///
/// Reads the filter rows that the values need from @p file, where the item
/// starts at @p base. A part it does not clear can still have no such row. Only
/// for a file whose bounds are believed.
dstd::Result<dstd::Vector<dataframe::Pushed>> prune_parts(
    const Directory& directory, const dstd::File& file, std::uint64_t base,
    dstd::Span<const std::uint32_t> columns,
    dstd::Span<const dataframe::Expr> filters,
    dstd::Vector<std::uint8_t>& parts);

/// Whether a query on a column of @p type believes @p bounds.
bool is_believed(const dataframe::DataType& type,
                 const StatisticRecord& bounds);

/// Whether @p bounds, which are believed, hide no value of a column of @p type
/// whose smallest and largest value are @p rows.
bool holds(dataframe::TypeId type, const StatisticRecord& bounds,
           const Bounds& rows);

/// Whether a query on a column of @p type asks a filter.
bool asks_filter(const dataframe::DataType& type);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_PRUNE_H
