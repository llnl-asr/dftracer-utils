// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_REDUCE_SIMD_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_REDUCE_SIMD_H

#include <dftracer/utils/dataframe/c_api.h>

#include <cstdint>

struct dftu_series;

namespace dftracer::utils::dataframe {

/// The least or greatest cell of `v` (DFTU_REDUCE_MIN/MAX) into `out` with a
/// lane-wise kernel. True when it is done; false for a sum, whose scalar loop
/// the compiler vectorizes, for an empty column and for one with nulls.
bool reduce(const dftu_series& v, std::int32_t op, dftu_scalar& out);

/// Null-aware SIMD scan of a bool bitmap: `any_bits` returns true if any valid
/// bit is set; `all_bits` returns true if every valid bit is set (both true for
/// an all-null or empty column). Result is identical to the scalar bit scan.
bool any_bits(const dftu_series& v);
bool all_bits(const dftu_series& v);

/// SIMD arg_min / arg_max over a FLAT, no-null numeric column: writes the
/// earliest index of the extreme value to `out_idx` and returns true. Returns
/// false (leaving the scalar path to handle it) for null-bearing or
/// non-fixed-width columns.
bool arg_extreme_simd(const dftu_series& v, bool is_min, std::int64_t& out_idx);

/// The largest magnitude among the finite cells of `p[0, n)`: an infinity or a
/// NaN is left out, and zero is the answer for no finite cell.
double finite_abs_max(const double* p, std::int64_t n);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_REDUCE_SIMD_H
