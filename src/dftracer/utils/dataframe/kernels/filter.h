// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_FILTER_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_FILTER_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/scalar.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <memory>

namespace dftracer::utils::dataframe {

// A `try_` form gives OutOfMemory, with no operation named, when the hard limit
// refuses an allocation. The form with no `try_` ends the process then.

/// Rows of `v` whose value is greater than `threshold`, returned as a SELECTION
/// column over `v` (an index list; no value data is copied). `threshold` may be
/// any numeric type; it is converted to the column's element type, exactly for
/// 64-bit integers.
template <class T>
inline Series filter_gt(const Series& v, T threshold) {
    return Series{
        entry(dftu_series_filter_gt, v.handle(), to_scalar(threshold))};
}

/// Rows of `v` where the bit-packed Bool `mask` (same length) is true, as a
/// SELECTION column over `v`. Composes with the comparison/string kernels that
/// produce Bool masks. Invalid (empty) if `mask` is not a matching Bool column.
Series filter(const Series& v, const Series& mask);
dstd::Result<Series> try_filter(const dftu_series& v, const dftu_series& mask);

/// The row indices of the set bits of `bits` as an Int64 buffer, `count`
/// of them.
dstd::Result<BufferView> mask_to_indices(const std::uint8_t* bits,
                                         std::int64_t n, std::int64_t& count);
/// The same as an Int64 index column, for take().
Series mask_index_column(const std::uint8_t* bits, std::int64_t n);
/// The rows where a Bool `mask` in any layout (CHUNKED masks per chunk) is
/// set, in order.
dstd::Result<BufferView> mask_to_indices(const dftu_series& mask,
                                         std::int64_t& count);
Series mask_index_column(const Series& mask);
dstd::Result<Series> try_mask_index_column(const Series& mask);

/// Resolve any encoding to a new FLAT column (gather through the indirection).
Series materialize(const Series& v);
/// Invalid when `v` has a layout or a code that no row of its base answers.
dstd::Result<Series> try_materialize(const dftu_series& v);
/// A String or Binary column (FLAT, VIEW, or CHUNKED over FLAT or VIEW
/// chunks) as one VIEW column whose views point into the column's own data
/// buffers, so no text byte past a short value is copied. An invalid Series
/// for any other column, a JSON column, a Large type, which keeps its 64-bit
/// offsets, or when there is no memory for the views.
Series text_views(const Series& c);

/// Gather the rows of `v` at `indices` into a new FLAT column. Handles every
/// column type (nested List/Struct included) and propagates validity.
Series take(const Series& v, dstd::Span<const std::int64_t> indices);
/// Invalid for an index past the end.
dstd::Result<Series> try_take(const dftu_series& v,
                              dstd::Span<const std::int64_t> indices);
/// The same over 32-bit indices, for a caller whose rows fit (a join whose
/// sides are under 2^31 rows): half the index traffic, the same gather.
dstd::Result<Series> try_take(const dftu_series& v,
                              dstd::Span<const std::int32_t> indices);
/// @ref try_take made FLAT.
dstd::Result<Series> try_take_flat(const dftu_series& v,
                                   dstd::Span<const std::int64_t> indices);
/// The rows [offset, offset + len) as @ref dftu_series_slice gives them.
dstd::Result<Series> try_slice(const dftu_series& v, std::int64_t offset,
                               std::int64_t len);
/// The rows of a VIEW text column with no nulls at `rows`, gathered
/// straight into FLAT text (what take then materialize give, with no view
/// copy between). An invalid Series for any other column.
Series take_view_text(const Series& v, dstd::Span<const std::int64_t> rows);
/// Every column of a frame gathered by the same `n` indices, the index list
/// scanned once for all of them (its bound and its null sentinels).
dstd::Vector<Series> take_all(dstd::Span<const Series> columns,
                              const std::int64_t* idx, std::int64_t n);
dstd::Result<dstd::Vector<Series>> try_take_all(
    dstd::Span<const Series> columns, const std::int64_t* idx, std::int64_t n);
/// The same for indices known to rise with no null sentinel (a mask's
/// positions), so the index list is not scanned at all.
dstd::Result<dstd::Vector<Series>> try_take_all_ascending(
    dstd::Span<const Series> columns, const std::int64_t* idx, std::int64_t n);
dstd::Result<dstd::Vector<Series>> try_take_all_ascending(
    dstd::Span<const Series> columns, const std::int32_t* idx, std::int64_t n);
/// Every column of a frame of `n` rows filtered by the flat mask `bits`,
/// whose set rows are the rising `idx` (`count` of them). A FLAT column of
/// 4- or 8-byte cells is copied from the bits, the rest gathered by `idx`,
/// std::int64_t or std::int32_t row positions.
template <class Idx>
dstd::Result<dstd::Vector<Series>> try_filter_all(
    dstd::Span<const Series> columns, const std::uint8_t* bits, std::int64_t n,
    const Idx* idx, std::int64_t count);
/// The rows of `v` at `indices` as a SELECTION view over `v` (its flat root:
/// a view over a view composes), no value data copied. What a frame filter
/// hands each column, so a column the caller never reads is never gathered.
Series select_rows(const Series& v, dstd::Span<const std::int64_t> indices);
/// The same over every column of a frame, the index buffer shared.
dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 dstd::Span<const std::int64_t> indices);
/// A SELECTION over a VIEW text column as the plain VIEW of its rows (the
/// 16-byte views gathered, the strings shared); any other column as it is.
dstd::Result<Series> try_view_rows(const Series& c);
/// @ref try_view_rows for a caller that has no way to give the error: the
/// process ends when there is no memory.
Series view_rows(const Series& c);
/// The same with the index buffer of the FLAT Int64 column `positions`,
/// shared read-only by every result column. A VIEW text column stays a view
/// too: the frame filter's columns.
dstd::Vector<Series> select_rows(dstd::Span<const Series> columns,
                                 const Series& positions);
dstd::Result<dstd::Vector<Series>> try_select_rows(
    dstd::Span<const Series> columns, const Series& positions);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_FILTER_H
