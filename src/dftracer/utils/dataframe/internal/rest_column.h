// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_REST_COLUMN_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_REST_COLUMN_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/shared_string.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>
#include <memory>
#include <utility>

namespace dftracer::utils::dataframe {

/// The plan column that carries, as one Struct, the columns a scan returns
/// beyond the plan's schema. Never part of a collected frame or a public
/// schema. The first byte is no UTF-8, so no user column has this name.
inline constexpr dstd::StringView REST_COLUMN = "\xFF[rest]";

/// A flat Struct of `rows` rows over `fields` named `names`. Unlike
/// Series::structs it keeps the length of a struct with no fields.
template <class Name>
inline Series struct_of_length_of(dstd::Span<const Name> names,
                                  dstd::Vector<Series> fields,
                                  std::int64_t rows) {
    auto* col = new dftu_series();
    col->type = TypeId::Struct;
    col->encoding = Encoding::Flat;
    col->length = rows;
    col->nested.reserve(fields.size());
    for (std::size_t i = 0; i < fields.size(); ++i)
        col->nested.push_back({adopt_series(fields[i].release()),
                               dstd::String{dstd::StringView{names[i]}}});
    return Series{col};
}

inline Series struct_of_length(dstd::Span<const dstd::String> names,
                               dstd::Vector<Series> fields, std::int64_t rows) {
    return struct_of_length_of<dstd::String>(names, std::move(fields), rows);
}

inline Series struct_of_length(dstd::Span<const dstd::SharedString> names,
                               dstd::Vector<Series> fields, std::int64_t rows) {
    return struct_of_length_of<dstd::SharedString>(names, std::move(fields),
                                                   rows);
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_REST_COLUMN_H
