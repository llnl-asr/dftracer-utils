// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/row_keys.h>
#include <dftracer/utils/dataframe/internal/value_key.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/string_arena.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/json/fmt.h>
#include <dftracer/utils/json/line.h>
#include <dftracer/utils/json/value_access.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

namespace dftracer::utils::dataframe {

namespace {

constexpr double TWO_63 = 9223372036854775808.0;

template <class Key>
void append_text(Key& key, char tag, dstd::StringView text) {
    const auto size = static_cast<std::int32_t>(text.size());
    key.push_back(tag);
    key.append(
        dstd::StringView(reinterpret_cast<const char*>(&size), sizeof(size)));
    key.append(text);
}

template <class Key>
void append_bool(Key& key, bool v) {
    key.push_back('b');
    key.push_back(v ? '\1' : '\0');
}

// The number that is all of `text`, when a number column writes it as `text`.
dstd::Optional<NumberKey> own_number(dstd::StringView text) {
    if (const auto i = dstd::from_chars<std::int64_t>(text))
        return NumberKey{NumberKey::Kind::Int, static_cast<std::uint64_t>(*i)};
    if (const auto u = dstd::from_chars<std::uint64_t>(text))
        return number_key(*u);
    if (const auto far = json::infinity_of(text)) return number_key(*far);
    const auto d = dstd::from_chars<double>(text);
    if (!d || dstd::double_text(*d) != text) return dstd::nullopt;
    return number_key(*d);
}

}  // namespace

NumberKey number_key(double v) {
    using Kind = NumberKey::Kind;
    if (std::isnan(v)) return {Kind::NaN, 0};
    if (v == std::trunc(v)) {
        if (v >= -TWO_63 && v < TWO_63)
            return {Kind::Int,
                    static_cast<std::uint64_t>(static_cast<std::int64_t>(v))};
        if (v >= 0 && v < 2 * TWO_63)
            return {Kind::Uint, static_cast<std::uint64_t>(v)};
    }
    return {Kind::Float, std::bit_cast<std::uint64_t>(v)};
}

NumberKey number_key(std::uint64_t v) {
    constexpr auto MOST =
        static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
    return {v > MOST ? NumberKey::Kind::Uint : NumberKey::Kind::Int, v};
}

JsonCell read_json_cell(dstd::StringView cell, dstd::String& scratch) {
    using Kind = JsonCell::Kind;
    cell = json::trim_space(cell);
    if (cell.empty()) return {Kind::Other, cell, {}};
    const char c = cell.front();
    if (c == '"') {
        if (cell.find('\\') == dstd::StringView::npos)
            return {Kind::Text, cell.substr(1, cell.size() - 2), {}};
        dstd::StringArena arena(cell.size());
        if (const auto text = json::detail::read_string(cell, arena)) {
            scratch.assign(*text);
            // Other escapes of one text are other cells.
            if (json::fmt<"\"{}\"">(scratch) == cell)
                return {Kind::Text, scratch, {}};
        }
    } else if (c == 't' || c == 'f') {
        return {Kind::Bool, {}, {NumberKey::Kind::Int, c == 't' ? 1u : 0u}};
    } else if (c == '-' || (c >= '0' && c <= '9')) {
        if (const auto v = own_number(cell)) return {Kind::Number, {}, *v};
    }
    return {Kind::Other, cell, {}};
}

namespace {

template <class Key>
void append_value_key(Key& key, NumberKey v) {
    key.push_back(static_cast<char>(v.kind));
    if (v.kind != NumberKey::Kind::NaN)
        key.append(dstd::StringView(reinterpret_cast<const char*>(&v.bits),
                                    sizeof(v.bits)));
}

template <class Key>
void append_value_key(Key& key, dstd::StringView cell, bool is_json) {
    if (!is_json) {
        append_text(key, '\1', cell);
        return;
    }
    dstd::String scratch;
    const JsonCell v = read_json_cell(cell, scratch);
    switch (v.kind) {
        case JsonCell::Kind::Text:
            append_text(key, '\1', v.text);
            break;
        case JsonCell::Kind::Bool:
            append_bool(key, v.number.bits != 0);
            break;
        case JsonCell::Kind::Number:
            append_value_key(key, v.number);
            break;
        case JsonCell::Kind::Other:
            append_text(key, 'j', v.text);
            break;
    }
}

// The cell of a struct by its fields that are not null, in the order of their
// names. Their count comes first, so one cell never starts another.
template <class Key>
void append_struct_key(Key& key, const Series& c, std::int64_t i,
                       KeyRefusal& refusal) {
    dstd::Vector<dstd::Pair<dstd::String, Series>> fields;
    for (std::int64_t f = 0; f < c.num_children(); ++f)
        if (Series field = c.child(f); !field.is_null(i))
            fields.emplace_back(c.field_name(f), std::move(field));
    std::ranges::sort(fields, {}, &dstd::Pair<dstd::String, Series>::first);
    const auto count = static_cast<std::uint32_t>(fields.size());
    key.push_back('s');
    key.append(
        dstd::StringView(reinterpret_cast<const char*>(&count), sizeof(count)));
    for (const auto& [name, field] : fields) {
        append_text(key, '\1', name);
        append_value_key(key, field, i, refusal);
    }
}

}  // namespace

template <class Key>
void append_value_key(Key& key, const Series& c, std::int64_t i,
                      KeyRefusal& refusal) {
    const TypeId t = c.type();
    if (c.is_null(i)) {
        append_cell(key, c, i, refusal);
    } else if (t == TypeId::String || t == TypeId::LargeString) {
        append_value_key(key, c.string_at(i), c.is_json());
    } else if (!c.is_flat() && c.encoding() != Encoding::View) {
        at_cell(c.handle(), i, [&](const Series& leaf, std::int64_t at) {
            append_value_key(key, leaf, at, refusal);
            return 0;
        });
    } else if (t == TypeId::Float32 || t == TypeId::Float64) {
        append_value_key(key, number_key(read_f64(c, i)));
    } else if (t == TypeId::Uint64) {
        append_value_key(key, number_key(read_u64(c, i)));
    } else if (is_numeric(t)) {
        append_value_key(key, {NumberKey::Kind::Int, read_u64(c, i)});
    } else if (t == TypeId::Bool) {
        const auto* bits =
            static_cast<const std::uint8_t*>(dftu_series_data(c.handle()));
        append_bool(key, (bits[i >> 3] >> (i & 7) & 1) != 0);
    } else if (t == TypeId::Struct) {
        append_struct_key(key, c, i, refusal);
    } else {
        // The type gives the bytes their length.
        key.push_back('x');
        key.push_back(static_cast<char>(narrow_varwidth_type(t)));
        append_cell(key, c, i, refusal);
    }
}

template void append_value_key(dstd::String&, const Series&, std::int64_t,
                               KeyRefusal&);
template void append_value_key(PartKey&, const Series&, std::int64_t,
                               KeyRefusal&);

}  // namespace dftracer::utils::dataframe
