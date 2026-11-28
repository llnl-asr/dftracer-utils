// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PLUGINS_SERIES_COLS_H
#define DFTRACER_UTILS_TESTS_PLUGINS_SERIES_COLS_H
// The named columns of a C frame, each required to exist, freed on scope exit.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>

#include <initializer_list>

namespace dftracer::utils::plugin_test {

class SeriesCols {
   public:
    SeriesCols(const dftu_dataframe* df,
               std::initializer_list<dstd::CStringView> names) {
        for (const dstd::CStringView& name : names) {
            INFO("column " << name.c_str());
            dftu_series* column = dftu_dataframe_column(df, name.c_str());
            REQUIRE(column);
            cols_[dstd::String(name.c_str())] = column;
        }
    }
    SeriesCols(const SeriesCols&) = delete;
    SeriesCols& operator=(const SeriesCols&) = delete;
    ~SeriesCols() {
        for (auto& entry : cols_) dftu_series_free(entry.second);
    }

    dftu_series* operator[](dstd::CStringView name) {
        auto it = cols_.find(dstd::String(name.c_str()));
        INFO("column " << name.c_str());
        REQUIRE(it != cols_.end());
        return it->second;
    }

   private:
    dstd::Map<dstd::String, dftu_series*> cols_;
};

}  // namespace dftracer::utils::plugin_test

#endif  // DFTRACER_UTILS_TESTS_PLUGINS_SERIES_COLS_H
