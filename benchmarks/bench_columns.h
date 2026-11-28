// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_COLUMNS_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_COLUMNS_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftu::bench {

/// `rows` values, value i made by `value(i)`.
template <class T, class Value>
dftracer::utils::dstd::Vector<T> column_values(std::int64_t rows, Value value) {
    dftracer::utils::dstd::Vector<T> out(static_cast<std::size_t>(rows));
    for (std::int64_t i = 0; i < rows; ++i) {
        out[static_cast<std::size_t>(i)] = value(i);
    }
    return out;
}

inline void add_column(dftracer::utils::dataframe::DataFrame& frame,
                       dftracer::utils::dstd::StringView name,
                       dftracer::utils::dataframe::Series column) {
    frame.names.push_back(dftracer::utils::dstd::SharedString(name));
    frame.columns.push_back(std::move(column));
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_COLUMNS_H
