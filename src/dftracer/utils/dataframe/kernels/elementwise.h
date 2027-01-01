// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_KERNELS_ELEMENTWISE_H
#define DFTRACER_UTILS_DATAFRAME_KERNELS_ELEMENTWISE_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/kernels/running.h>
#include <dftracer/utils/dataframe/scalar.h>

// Elementwise column transforms returning a new FLAT column. abs/clip/round are
// Highway-SIMD; fillna/cumsum are scalar (null-aware / sequential). Validity is
// shared zero-copy where the transform preserves it.
namespace dftracer::utils::dataframe {

/// Absolute value (unsigned columns are copied unchanged).
Series abs(const Series& v);

/// Clamp each value into [lo, hi] (scalars converted to the element type).
Series clip(const Series& v, dftu_scalar lo, dftu_scalar hi);

/// Round floats to the nearest integer value (integers unchanged).
Series round(const Series& v);

/// Replace null values with `fill`; the result has no nulls.
Series fillna(const Series& v, dftu_scalar fill);

/// Cumulative sum along the column (nulls contribute 0), same element type. A
/// row whose sum does not fit an integer type is null.
Series cumsum(const Series& v);

/// The sum of the integer rows of a column so far: `i` of Int64, `u` of Uint64.
struct IntegerSum {
    steps::SumI64 i;
    steps::SumU64 u;
};

/// cumsum() of a flat Int64 or Uint64 column whose rows come after those in
/// `so_far`, which then also holds the rows of `v`.
Series cumsum_on(const Series& v, IntegerSum& so_far);

/// Cumulative (running) maximum along the column, skipping nulls; same type.
Series cummax(const Series& v);

/// Cumulative (running) minimum along the column, skipping nulls; same type.
Series cummin(const Series& v);

/// Cumulative (running) product (nulls contribute 1), same element type.
Series cum_prod(const Series& v);

/// Running count of non-null rows, as an Int64 column.
Series cum_count(const Series& v);

/// Round floats toward +inf / -inf / zero (integers unchanged); SIMD.
Series ceil(const Series& v);
Series floor(const Series& v);
Series trunc(const Series& v);

/// Sign of each value as -1/0/1 in the column's type (SIMD).
Series sign(const Series& v);

/// Unary minus (SIMD).
Series negate(const Series& v);

/// First discrete difference x[i]-x[i-1] (same type); row 0 is null.
Series diff(const Series& v);

/// Percent change x[i]/x[i-1] - 1 as Float64 (Float32 for a Float32 column);
/// row 0 is null.
Series pct_change(const Series& v);

/// sqrt/exp/log over the values, as a Float64 column (sqrt is SIMD).
Series sqrt(const Series& v);
Series exp(const Series& v);
Series log(const Series& v);
/// log(1 + x) and exp(x) - 1 as a Float64 column, exact for a tiny x.
Series log1p(const Series& v);
Series expm1(const Series& v);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_KERNELS_ELEMENTWISE_H
