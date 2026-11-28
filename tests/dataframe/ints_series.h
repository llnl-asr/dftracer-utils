// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_INTS_SERIES_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_INTS_SERIES_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// An Int64 column of `v`. A non-empty `valid` marks each row 1 for a value and
// 0 for a null.
inline dftracer::utils::dataframe::Series ints(
    dftracer::utils::dstd::Vector<std::int64_t> v,
    dftracer::utils::dstd::Vector<std::uint8_t> valid = {}) {
    dftracer::utils::dstd::Vector<std::uint8_t> bits((v.size() + 7) / 8, 0);
    for (std::size_t i = 0; i < v.size(); ++i)
        if (valid.empty() || valid[i])
            bits[i >> 3] |= static_cast<std::uint8_t>(1U << (i & 7));
    return dftracer::utils::dataframe::Series::flat_i64(
        v.data(), static_cast<std::int64_t>(v.size()),
        valid.empty() ? nullptr : bits.data());
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_INTS_SERIES_H
