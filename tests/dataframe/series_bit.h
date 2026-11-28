// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/span.h>
#include <doctest/doctest.h>

#include <cstdint>

// Bit `i` of a Bool column.
inline bool bit(const dftracer::utils::dataframe::Series& s, std::int64_t i) {
    return (static_cast<const std::uint8_t*>(s.data<void>())[i >> 3] >>
            (i & 7)) &
           1;
}

inline void check_bits(const dftracer::utils::dataframe::Series& m,
                       dftracer::utils::dstd::Span<const bool> want) {
    REQUIRE(m.valid());
    REQUIRE(static_cast<std::size_t>(m.length()) == want.size());
    REQUIRE(m.data<std::uint8_t>() != nullptr);
    for (std::size_t i = 0; i < want.size(); ++i) {
        CAPTURE(i);
        CHECK(bit(m, static_cast<std::int64_t>(i)) == want[i]);
    }
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_BIT_H
