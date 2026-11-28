// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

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
        if (Series cut = child.slice(base, count); cut.valid()) return cut;
    }
    dstd::Vector<std::int64_t> rows(static_cast<std::size_t>(count));
    for (std::int64_t i = 0; i < count; ++i)
        rows[static_cast<std::size_t>(i)] = base + i;
    Series out = child.take(rows);
    if (!out.valid())
        return common::make_error<GATHER_MSG>(
            common::ErrorCode::InvalidArgument, type_name(child.type()));
    return out;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_CHILD_RANGE_H
