// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_VIEWS_PLAIN_CELL_TEXT_H
#define DFTRACER_UTILS_TRACE_VIEWS_PLAIN_CELL_TEXT_H

#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::trace::views::detail {

/// Row `r` of `s` as text when it is null ("null"), a string (as is) or a bool
/// ("true" or "false"); nullopt for a cell of another type.
inline dstd::Optional<dstd::String> plain_cell_text(const dataframe::Series& s,
                                                    std::int64_t r) {
    if (s.is_null(r)) return dstd::String("null");
    if (s.type() == dataframe::TypeId::String)
        return dstd::String(s.string_at(r));
    if (s.type() == dataframe::TypeId::Bool)
        return dstd::String(
            s.cast(dataframe::TypeId::Int64).data<std::int64_t>()[r] ? "true"
                                                                     : "false");
    return dstd::nullopt;
}

}  // namespace dftracer::utils::trace::views::detail

#endif  // DFTRACER_UTILS_TRACE_VIEWS_PLAIN_CELL_TEXT_H
