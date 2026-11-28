// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H

#include <dataframe/series_bit.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

// Row `i` of `in` as text, so two columns compare by value whatever their
// encoding is.
inline dftracer::utils::dstd::String repr(
    const dftracer::utils::dataframe::Series& in, std::int64_t i) {
    using dftracer::utils::dataframe::TypeId;
    if (in.is_null(i)) return "<null>";
    switch (in.type()) {
        case TypeId::Int64:
            return dftracer::utils::dstd::to_string(in.data<std::int64_t>()[i]);
        case TypeId::Float64:
            return dftracer::utils::dstd::to_string(in.data<double>()[i]);
        case TypeId::Bool:
            return bit(in, i) ? "T" : "F";
        default:
            return dftracer::utils::dstd::String(in.string_at(i));
    }
}

// Every row of `in` as text, a chunked or encoded column read flat.
inline dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> reprs(
    const dftracer::utils::dataframe::Series& in) {
    dftracer::utils::dataframe::Series flat =
        in.is_flat() ? in.share() : in.materialize();
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> out;
    for (std::int64_t i = 0; i < flat.length(); ++i)
        out.push_back(repr(flat, i));
    return out;
}

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SERIES_REPRS_H
