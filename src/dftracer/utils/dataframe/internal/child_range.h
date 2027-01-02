// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/kernels/filter.h>
#include <dftracer/utils/dataframe/kernels/rows.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/result.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

// The `count` values of `child` from `base`: `child` itself when they are all
// of it, else a slice when `TrySlice` and the type allows one, else a gather of
// their rows. `GATHER_MSG` is the caller's own error, checked at compile time.
template <bool TrySlice, dstd::FixedString GATHER_MSG>
dstd::Result<Series> child_range(Series child, std::int64_t base,
                                 std::int64_t count) {
    if (base == 0 && count == child.length()) return child;
    if constexpr (TrySlice) {
        DFTRACER_UTILS_TRY(Series cut, try_slice(*child.handle(), base, count));
        if (cut.valid()) return cut;
    }
    DFTRACER_UTILS_TRY(const auto rows, run_of_rows(base, count));
    DFTRACER_UTILS_TRY(Series out, try_take(*child.handle(), rows));
    if (!out.valid())
        return common::make_error<GATHER_MSG>(
            common::ErrorCode::InvalidArgument, type_name(child.type()));
    return out;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H
