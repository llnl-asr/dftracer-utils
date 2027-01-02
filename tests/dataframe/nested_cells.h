// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_NESTED_CELLS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_NESTED_CELLS_H

#include <dataframe/builders_types.h>
#include <dataframe/series_reprs.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::test_types {

/// `c` with the nulls of `valid`, a bit a row.
inline Series with_valid(Series c, dstd::Span<const std::uint8_t> valid) {
    set_validity(c.handle(), valid.data(), c.length());
    return c;
}

inline Series with_nulls(Series c, std::uint8_t valid) {
    return with_valid(std::move(c), {&valid, 1});
}

inline Series one_field(dstd::StringView name, Series field) {
    dstd::Vector<Series> fields;
    fields.push_back(std::move(field));
    const dstd::String names[] = {dstd::String(name)};
    return Series::structs(dstd::Span<const dstd::String>(names),
                           std::move(fields));
}

/// A Map column of the one key "k" over `values`.
inline Series map_of(dstd::Vector<std::int32_t> offsets, Series values) {
    dstd::Vector<Series> fields;
    fields.push_back(
        make_string(Cells(static_cast<std::size_t>(values.length()), "k")));
    fields.push_back(std::move(values));
    Series out = Series::list(
        offsets, Series::structs({"key", "value"}, std::move(fields)));
    out.handle()->type = TypeId::Map;
    return out;
}

/// Whether every level of `c` is in a file: no buffer is on the heap but chunk
/// starts and the values behind dictionary codes.
inline bool is_in_file(const dftu_series& c) {
    if (!c.is_chunked() && c.data.size() > 0 && is_owned(c.data)) return false;
    for (const BufferView* b : {&c.offsets, &c.validity})
        if (b->size() > 0 && is_owned(*b)) return false;
    if (c.encoding == Encoding::Dictionary) return true;
    for (const dftu_nested& n : c.nested)
        if (!is_in_file(*n.series)) return false;
    return true;
}

/// The bytes of the heap blocks that `c` keeps, whole, but those of a
/// dictionary.
inline std::size_t kept_block_bytes(const dftu_series& c) {
    std::size_t total = 0;
    const auto add = [&](const BufferView& b) {
        if (b.block() && is_owned(b)) total += b.block().get()->size();
    };
    for (const BufferView* b : {&c.data, &c.offsets, &c.validity}) add(*b);
    if (c.blobs)
        for (const BufferView& b : *c.blobs) add(b);
    if (c.encoding == Encoding::Dictionary) return total;
    for (const dftu_nested& n : c.nested) total += kept_block_bytes(*n.series);
    return total;
}

/// Row `i` of `c` and all cells below it as text.
inline void append_cell_text(dstd::String& out, const Series& c,
                             std::int64_t i) {
    if (!is_nested(c.type()) || c.is_null(i)) {
        out += repr(c, i);
        return;
    }
    out += '(';
    if (c.type() == TypeId::Struct) {
        for (std::int64_t f = 0; f < c.num_children(); ++f) {
            append_cell_text(out, c.child(f).materialize(), i);
            out += ',';
        }
    } else {
        const dftu_series& h = *c.handle();
        const Series items =
            Series{dftu_series_share(h.child().get())}.materialize();
        const std::int64_t wide = h.fixed_size();
        const bool is_large = c.type() == TypeId::LargeList;
        const auto offset = [&](std::int64_t row) -> std::int64_t {
            if (c.type() == TypeId::FixedSizeList) return row * wide;
            if (is_large) return dftu_series_offsets64(&h)[row];
            return dftu_series_offsets(&h)[row];
        };
        for (std::int64_t at = offset(i); at < offset(i + 1); ++at) {
            append_cell_text(out, items, at);
            out += ',';
        }
    }
    out += ')';
}

/// Each row of `c` and all cells below it as text.
inline dstd::Vector<dstd::String> nested_texts(const Series& c) {
    const Series flat = c.materialize();
    dstd::Vector<dstd::String> out(static_cast<std::size_t>(c.length()));
    for (std::size_t i = 0; i < out.size(); ++i)
        append_cell_text(out[i], flat, static_cast<std::int64_t>(i));
    return out;
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_NESTED_CELLS_H
