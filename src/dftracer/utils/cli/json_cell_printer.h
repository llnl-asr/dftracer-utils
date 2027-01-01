// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CLI_JSON_CELL_PRINTER_H
#define DFTRACER_UTILS_CLI_JSON_CELL_PRINTER_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/decimal_text.h>
#include <dftracer/utils/dataframe/internal/nested_view.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>
#include <dftracer/utils/json/json_escape.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>

// The printer of rows as JSON lines, for each tool that prints a table.
namespace dftracer::utils::cli {

namespace detail {

/// `text` escaped, with `?` for each byte that is not UTF-8, which JSON cannot
/// hold.
inline void append_text(dstd::String& s, dstd::StringView text) {
    if (dstd::is_utf8(text)) return json::append_json_escaped(s, text);
    dstd::String clean(text);
    const auto* p = reinterpret_cast<const unsigned char*>(text.data());
    for (std::size_t i = 0; i < text.size();) {
        std::size_t size = 1;
        if (p[i] >= 0x80)
            size = dstd::utf8_sequence_size(p + i, text.size() - i);
        if (size == 0) clean[i] = '?';
        i += std::max<std::size_t>(size, 1);
    }
    json::append_json_escaped(s, clean);
}

}  // namespace detail

/// Appends `v` as a JSON number that reads back as `v` in the width of its
/// column. NaN and the infinities are as @ref json::double_text writes them.
inline void append_float_json(dstd::String& s, double v, bool is_double) {
    if (!std::isfinite(v)) {
        s += json::double_text(v);
        return;
    }
    if (v >= -0x1p63 && v < 0x1p63 && std::trunc(v) == v) {
        s += dstd::int_text(static_cast<std::int64_t>(v));
        return;
    }
    if (is_double) {
        s += dstd::exact_fixed_text(v);
        return;
    }
    const float narrow = static_cast<float>(v);
    const dstd::String fixed = dstd::fixed_text(v);
    s += dstd::from_chars<float>(fixed) == narrow ? fixed
                                                  : dstd::float_text(narrow);
}

/// Append one Batch cell as a JSON value: null cells as `null`, strings
/// quoted and escaped, numerics bare, decimals quoted and exact, dates and
/// durations as their raw underlying integer, lists as arrays, structs as
/// objects and a map as an array of objects with `key` and `value`.
///
/// Every TypeId has an explicit case, so -Wswitch flags a type added to the
/// engine without an entry here rather than letting it fall through to a
/// guessing default that reads past the column's buffer.
inline void append_cell_json(dstd::String& s, const dataframe::Series& c,
                             std::int64_t i) {
    using dataframe::TypeId;
    if (c.is_null(i)) {
        s += "null";
        return;
    }
    switch (c.type()) {
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
        case TypeId::FixedSizeBinary: {
            // A JSON column holds each value's JSON text.
            if (c.is_json()) {
                s += dataframe::read_bytes(c, i);
                break;
            }
            s += '"';
            detail::append_text(s, dataframe::read_bytes(c, i));
            s += '"';
            break;
        }
        case TypeId::Bool:
            s += dataframe::read_i64(c, i) != 0 ? "true" : "false";
            break;
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Date32:
        case TypeId::Date64:
        case TypeId::Time32:
        case TypeId::Time64:
        case TypeId::Timestamp:
        case TypeId::Duration:
            s += dstd::int_text(dataframe::read_i64(c, i));
            break;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            s += dstd::int_text(dataframe::read_u64(c, i));
            break;
        case TypeId::Float16:
        case TypeId::Float32:
        case TypeId::Float64:
            append_float_json(s, dataframe::read_f64(c, i),
                              c.type() == TypeId::Float64);
            break;
        // A JSON number cannot hold 38 digits in a double.
        case TypeId::Decimal128:
        case TypeId::Decimal256: {
            const void* bytes = dataframe::read_bytes(c, i).data();
            const std::int32_t scale = c.data_type().decimal_scale();
            s += '"';
            if (c.type() == TypeId::Decimal128) {
                dataframe::I128 value;
                std::memcpy(&value, bytes, sizeof value);
                dataframe::append_decimal128(s, value, scale);
            } else {
                dataframe::append_decimal256(s, dataframe::load_limbs256(bytes),
                                             scale);
            }
            s += '"';
            break;
        }
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Map:
        case TypeId::Struct: {
            // The row is read where it lives (a chunk, a base row), with no
            // join.
            std::int64_t at = 0;
            auto piece = dataframe::nested_row(c, i, at);
            if (!piece) {
                s += "null";
                break;
            }
            const dataframe::NestedPiece& p = *piece;
            if (p.type() == TypeId::Struct) {
                s += '{';
                for (std::int64_t f = 0; f < p.num_children(); ++f) {
                    if (f > 0) s += ',';
                    s += '"';
                    json::append_json_escaped(s, p.field_name(f));
                    s += "\":";
                    append_cell_json(
                        s, dataframe::Series{new dftu_series(p.child(f))}, at);
                }
                s += '}';
                break;
            }
            const dataframe::Series values{new dftu_series(p.child(0))};
            const dataframe::ValueRange r = p.values_of(at);
            s += '[';
            for (std::int64_t k = r.lo; k < r.hi; ++k) {
                if (k > r.lo) s += ',';
                append_cell_json(s, values, k);
            }
            s += ']';
            break;
        }
        case TypeId::Unknown:
            s += "null";
            break;
    }
}

/// Appends the rows [`first`, `last`) of `table`, one JSON object per line.
inline void append_rows_json(dstd::String& s, const dataframe::DataFrame& table,
                             std::int64_t first, std::int64_t last) {
    dstd::Vector<dstd::String> keys;
    keys.reserve(table.columns.size());
    for (std::size_t c = 0; c < table.columns.size(); ++c) {
        dstd::String& key = keys.emplace_back(c == 0 ? "{\"" : ",\"");
        json::append_json_escaped(key, table.names[c]);
        key += "\":";
    }
    for (std::int64_t r = first; r < last; ++r) {
        if (keys.empty()) s += '{';
        for (std::size_t c = 0; c < keys.size(); ++c) {
            s += keys[c];
            append_cell_json(s, table.columns[c], r);
        }
        s += "}\n";
    }
}

}  // namespace dftracer::utils::cli

#endif  // DFTRACER_UTILS_CLI_JSON_CELL_PRINTER_H
