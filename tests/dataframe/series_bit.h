// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H

#include <dftracer/utils/dataframe/series.h>

#include <cstdint>

// Bit `i` of a Bool column.
inline bool bit(const dftracer::utils::dataframe::Series& s, std::int64_t i) {
    return (static_cast<const std::uint8_t*>(s.data<void>())[i >> 3] >>
            (i & 7)) &
           1;
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H
