// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_BORROWED_INPUTS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_BORROWED_INPUTS_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// The input columns of a C call as Series that do not free them: `cols`
/// points at one Series per input, and the destructor gives each handle back
/// to the caller.
struct BorrowedInputs {
    dstd::Vector<Series> owned;
    dstd::Vector<const Series*> cols;

    BorrowedInputs(const dftu_series* const* inputs, std::int32_t n) {
        owned.reserve(static_cast<std::size_t>(n));
        cols.reserve(static_cast<std::size_t>(n));
        for (std::int32_t i = 0; i < n; ++i) {
            owned.emplace_back(const_cast<dftu_series*>(inputs[i]));
            cols.push_back(&owned.back());
        }
    }
    ~BorrowedInputs() {
        for (Series& c : owned) c.release();
    }
    BorrowedInputs(const BorrowedInputs&) = delete;
    BorrowedInputs& operator=(const BorrowedInputs&) = delete;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_BORROWED_INPUTS_H
