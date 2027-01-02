// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_KEY_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_KEY_H

#include <dftracer/utils/dataframe/internal/cell_ops.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::dataframe {

/// A number as equal numbers of every type key: an integer by its value, and
/// a float as the integer it equals or, when it equals none, by its bits.
struct NumberKey {
    enum class Kind : char { Int = 'i', Uint = 'u', Float = 'f', NaN = 'n' };
    Kind kind = Kind::Int;
    std::uint64_t bits = 0;
};

NumberKey number_key(double v);
NumberKey number_key(std::uint64_t v);

/// What one cell of a JSON column holds, as the column of that type keys it.
struct JsonCell {
    enum class Kind : std::uint8_t {
        Text,    ///< `text` is the decoded string
        Bool,    ///< `number` is 0 or 1
        Number,  ///< `number`; its text is the one a number column gives
        Other,   ///< `text` is the cell itself
    };
    Kind kind = Kind::Other;
    dstd::StringView text;
    NumberKey number;
};

/// Reads `cell`. A string with escapes is decoded into `scratch`.
JsonCell read_json_cell(dstd::StringView cell, dstd::String& scratch);

/// Appends cell `i` of `c` to a row's key. Equal values of two column types
/// share one key: 1, 1u, 1.0 and the JSON text 1, or a text and the JSON
/// string of it. Every NaN is one key. A struct keys by its fields that are not
/// null. A cell of any other type keys by its type and its bytes. No cell's key
/// starts the key of another, so the keys of a row's cells join to one key.
/// `Key` is dstd::String or @ref PartKey.
template <class Key>
void append_value_key(Key& key, const Series& c, std::int64_t i,
                      KeyRefusal& refusal);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_KEY_H
