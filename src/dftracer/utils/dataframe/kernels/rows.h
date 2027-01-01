// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_ROWS_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_ROWS_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>

#include <cstdint>

// The operations that keep some rows, OutOfMemory when the memory is not there.
// A form over a `const dftu_series&` is the kernel: no labels, no name in the
// error. One over a `const Series&` is the Series method: the labels move with
// the rows, and the error names it.
namespace dftracer::utils::dataframe {

/// The row numbers `first, ..., first + n - 1`.
dstd::Result<dstd::RawBuffer<std::int64_t>> run_of_rows(std::int64_t first,
                                                        std::int64_t n);
/// The same as a FLAT Int64 column.
dstd::Result<Series> row_numbers(std::int64_t first, std::int64_t n);
/// The `n` rows of `v` from `first`: a slice, or a copy for a layout with none.
/// `rows` keeps the row numbers of a copy for the next column.
dstd::Result<Series> try_run(const dftu_series& v, std::int64_t first,
                             std::int64_t n,
                             dstd::RawBuffer<std::int64_t>& rows);
/// The row numbers of `n` rows, the last one first.
dstd::Result<dstd::RawBuffer<std::int64_t>> reversed_rows(std::int64_t n);
/// `n` of `rows` row numbers, ascending, the choice fixed by `seed`.
dstd::Result<dstd::RawBuffer<std::int64_t>> sampled_rows(std::int64_t rows,
                                                         std::int64_t n,
                                                         std::uint64_t seed);

dstd::Result<Series> try_head(const dftu_series& v, std::int64_t n);
dstd::Result<Series> try_head(const Series& s, std::int64_t n);

dstd::Result<Series> try_drop_nulls(const dftu_series& v);
dstd::Result<Series> try_drop_nulls(const Series& s);

dstd::Result<Series> try_tail(const dftu_series& v, std::int64_t n);
dstd::Result<Series> try_tail(const Series& s, std::int64_t n);

dstd::Result<Series> try_take(const Series& s,
                              dstd::Span<const std::int64_t> indices);
dstd::Result<Series> try_filter(const Series& s, const Series& mask);

dstd::Result<Series> try_reverse(const dftu_series& v);
dstd::Result<Series> try_reverse(const Series& s);

/// A Bool column with no nulls, true for the rows of `v` that have a value.
dstd::Result<Series> try_has_value(const dftu_series& v);

dstd::Result<Series> try_sample(const dftu_series& v, std::int64_t n,
                                std::uint64_t seed);
dstd::Result<Series> try_sample(const Series& s, std::int64_t n,
                                std::uint64_t seed);

dstd::Result<Series> try_drop_nans(const dftu_series& v);
dstd::Result<Series> try_drop_nans(const Series& s);

/// @ref same_labels, or @ref dstd::Condition::OutOfMemory when it has no room
/// to compare them.
dstd::Result<bool> try_same_labels(const Series& a, const Series& b);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_ROWS_H
