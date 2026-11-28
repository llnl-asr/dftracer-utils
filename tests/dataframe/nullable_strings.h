// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_NULLABLE_STRINGS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_NULLABLE_STRINGS_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// A flat String column of `rows`, a row with no value being null. The column
// has no validity bits when no row is null.
inline dftracer::utils::dataframe::Series strings_with_nulls(
    dftracer::utils::dstd::Vector<
        dftracer::utils::dstd::Optional<dftracer::utils::dstd::String>>
        rows) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::StringView> views;
    dftracer::utils::dstd::Vector<std::uint8_t> validity((rows.size() + 7) / 8,
                                                         0);
    bool any_null = false;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        views.emplace_back(rows[i] ? dftracer::utils::dstd::StringView(*rows[i])
                                   : dftracer::utils::dstd::StringView());
        if (rows[i])
            validity[i >> 3] |= static_cast<std::uint8_t>(1u << (i & 7));
        else
            any_null = true;
    }
    return dftracer::utils::dataframe::Series::strings(
        views, any_null ? validity.data() : nullptr);
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_NULLABLE_STRINGS_H
