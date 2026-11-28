// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_C_FRAME_VALUES_H
#define DFTRACER_UTILS_TESTS_PLUGINS_C_FRAME_VALUES_H

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstdint>

namespace dftracer::utils::plugin_test {

// The 64-bit values of column `name` of a C frame; `check_type` also checks
// that the column is Int64.
inline dstd::Vector<std::int64_t> c_i64_column(const dftu_dataframe* df,
                                               dstd::CStringView name,
                                               bool check_type = false) {
    dstd::Vector<std::int64_t> out;
    dftu_series* column = dftu_dataframe_column(df, name.c_str());
    REQUIRE(column);
    if (check_type) CHECK(dftu_series_type(column) == DFTU_TYPE_INT64);
    const auto* data =
        static_cast<const std::int64_t*>(dftu_series_data(column));
    for (std::int64_t i = 0; i < dftu_series_length(column); ++i)
        out.push_back(data[i]);
    dftu_series_free(column);
    return out;
}

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_C_FRAME_VALUES_H
