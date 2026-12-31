// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_ARTIFACT_FRAMES_H
#define DFTRACER_UTILS_TESTS_ARTIFACT_FRAMES_H

// Frames of every type for the artifact tests, and a comparison of two frames
// cell by cell that knows nothing of the file format.

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <cstring>
#include <random>
#include <utility>

namespace dftracer::utils::artifact::test_files {

using dataframe::DataFrame;
using dataframe::DataType;
using dataframe::Field;
using dataframe::Series;
using dataframe::TimeUnit;
using dataframe::TypeId;
using Random = std::mt19937_64;

/// How the values of a column repeat.
enum class Shape { Mixed, Few, Constant, Rising };

inline std::uint64_t below(Random& random, std::uint64_t n) {
    return random() % n;
}

/// Every type with no fields, with some of its parameters.
inline dstd::Vector<DataType> flat_types() {
    dstd::Vector<DataType> out;
    for (const TypeId id :
         {TypeId::Bool, TypeId::Int8, TypeId::Int16, TypeId::Int32,
          TypeId::Int64, TypeId::Uint8, TypeId::Uint16, TypeId::Uint32,
          TypeId::Uint64, TypeId::Float16, TypeId::Float32, TypeId::Float64,
          TypeId::String, TypeId::Binary, TypeId::LargeString,
          TypeId::LargeBinary, TypeId::Date32, TypeId::Date64})
        out.push_back(dataframe::scalar(id));
    const auto timed = [&](TypeId id, TimeUnit unit,
                           dstd::StringView zone = "") {
        out.push_back(
            dataframe::scalar(id).set_time_unit(unit).set_timezone(zone));
    };
    timed(TypeId::Time32, TimeUnit::Second);
    timed(TypeId::Time32, TimeUnit::Milli);
    timed(TypeId::Time64, TimeUnit::Micro);
    timed(TypeId::Time64, TimeUnit::Nano);
    timed(TypeId::Timestamp, TimeUnit::Second);
    timed(TypeId::Timestamp, TimeUnit::Milli, "UTC");
    timed(TypeId::Timestamp, TimeUnit::Micro, "Asia/Jakarta");
    timed(TypeId::Timestamp, TimeUnit::Nano);
    timed(TypeId::Duration, TimeUnit::Second);
    timed(TypeId::Duration, TimeUnit::Nano);
    out.push_back(dataframe::scalar(TypeId::Decimal128).set_decimal(38, -3));
    out.push_back(dataframe::scalar(TypeId::Decimal256).set_decimal(76, 10));
    out.push_back(dataframe::scalar(TypeId::FixedSizeBinary).set_fixed_size(5));
    out.push_back(dataframe::scalar(TypeId::FixedSizeBinary).set_fixed_size(0));
    out.push_back(dataframe::scalar(TypeId::String).set_json(true));
    out.push_back(dataframe::scalar(TypeId::LargeString).set_json(true));
    return out;
}

/// A type of at most @p depth levels.
inline DataType random_type(Random& random, int depth) {
    const dstd::Vector<DataType> flat = flat_types();
    const std::uint64_t kind = depth <= 1 ? 9 : below(random, 10);
    if (kind > 5) return flat[below(random, flat.size())];
    DataType type;
    const auto child = [&](dstd::StringView name) {
        return Field{dstd::String(name), random_type(random, depth - 1), true};
    };
    switch (kind) {
        case 0:
            type.id = TypeId::List;
            type.fields.push_back(child(""));
            break;
        case 1:
            type.id = TypeId::LargeList;
            type.fields.push_back(child(""));
            break;
        case 2:
            type.id = TypeId::FixedSizeList;
            type.set_fixed_size(static_cast<std::int32_t>(below(random, 4)));
            type.fields.push_back(child(""));
            break;
        case 3: {
            type.id = TypeId::Map;
            DataType entry;
            entry.id = TypeId::Struct;
            entry.fields.push_back(child("key"));
            entry.fields.push_back(child("value"));
            type.fields.push_back(Field{"", std::move(entry), true});
            break;
        }
        default: {
            type.id = TypeId::Struct;
            const std::uint64_t fields = below(random, 4);
            for (std::uint64_t i = 0; i < fields; ++i)
                type.fields.push_back(child(i == 1 ? "" : "f"));
        }
    }
    return type;
}

inline std::int64_t next_code(Random& random, Shape shape, std::int64_t row) {
    switch (shape) {
        case Shape::Mixed:
            return static_cast<std::int64_t>(random());
        case Shape::Few:
            return static_cast<std::int64_t>(below(random, 5));
        case Shape::Constant:
            return 7;
        case Shape::Rising:
            return row * 3 + 1'000'000;
    }
    return 0;
}

/// A FLAT column of @p rows rows, about @p nulls in 100 of them null.
inline Series make_column(Random& random, const DataType& type,
                          std::int64_t rows, unsigned nulls, Shape shape) {
    auto* col = new dftu_series();
    Series owner{col};
    col->type = type.id;
    col->encoding = dataframe::Encoding::Flat;
    col->params = type.params;
    col->length = rows;
    const auto n = static_cast<std::size_t>(rows);
    dstd::Vector<bool> valid(n, true);
    if (nulls != 0) {
        for (std::size_t i = 0; i < n; ++i)
            valid[i] = below(random, 100) >= nulls;
        for (std::size_t i = 0; i < n; ++i) col->null_count += valid[i] ? 0 : 1;
        if (col->null_count != 0) {
            const auto bits = dataframe::bitmap_of(valid);
            col->validity = dataframe::copy_buffer(bits.data(), bits.size());
        }
    }
    const bool wide = col->wide_offsets();
    // Null rows keep some bytes, as Arrow allows.
    const auto put_offsets = [&](dstd::Span<const std::int64_t> offsets) {
        col->offsets = dataframe::new_buffer(offsets.size() * (wide ? 8 : 4));
        std::uint8_t* to = dataframe::writable(col->offsets);
        for (std::size_t i = 0; i < offsets.size(); ++i) {
            const auto narrow = static_cast<std::int32_t>(offsets[i]);
            if (wide)
                std::memcpy(to + i * 8, &offsets[i], 8);
            else
                std::memcpy(to + i * 4, &narrow, 4);
        }
    };
    switch (type.id) {
        case TypeId::Struct:
            for (const Field& f : type.fields)
                col->nested.push_back(
                    {adopt_series(
                         make_column(random, f.type, rows, nulls, shape)
                             .release()),
                     f.name});
            return owner;
        case TypeId::FixedSizeList:
            col->set_child(
                adopt_series(make_column(random, type.fields[0].type,
                                         rows * type.fixed_size(), nulls, shape)
                                 .release()));
            return owner;
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::Map: {
            dstd::Vector<std::int64_t> offsets{0};
            for (std::size_t i = 0; i < n; ++i)
                offsets.push_back(offsets.back() +
                                  static_cast<std::int64_t>(below(random, 4)));
            put_offsets(offsets);
            col->set_child(
                adopt_series(make_column(random, type.fields[0].type,
                                         offsets.back(), nulls, shape)
                                 .release()));
            return owner;
        }
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary: {
            dstd::String data;
            dstd::Vector<std::int64_t> offsets{0};
            for (std::size_t i = 0; i < n; ++i) {
                const std::int64_t code =
                    next_code(random, shape, static_cast<std::int64_t>(i));
                // Every eighth text is empty.
                if (code % 8 != 3) {
                    if (type.is_json()) data += '"';
                    data += dstd::to_string(code);
                    if (code % 5 == 0) data += "/a/longer/path/to/see";
                    if (type.is_json()) data += '"';
                } else if (type.is_json()) {
                    data += "null";
                }
                offsets.push_back(static_cast<std::int64_t>(data.size()));
            }
            put_offsets(offsets);
            col->data = dataframe::copy_buffer(data.data(), data.size());
            return owner;
        }
        case TypeId::Bool: {
            dstd::Vector<bool> values(n);
            for (std::size_t i = 0; i < n; ++i)
                values[i] =
                    next_code(random, shape, static_cast<std::int64_t>(i)) & 1;
            const auto bits = dataframe::bitmap_of(values);
            col->data = dataframe::copy_buffer(bits.data(), bits.size());
            return owner;
        }
        default:
            break;
    }
    const std::size_t width = type.id == TypeId::FixedSizeBinary
                                  ? static_cast<std::size_t>(type.fixed_size())
                                  : dataframe::byte_width(type.id).value_or(0);
    col->data = dataframe::new_buffer(n * width);
    std::uint8_t* to = dataframe::writable(col->data);
    for (std::size_t i = 0; i < n; ++i) {
        std::int64_t words[4];
        for (std::int64_t& w : words)
            w = next_code(random, shape, static_cast<std::int64_t>(i));
        if (type.id == TypeId::Float32) {
            const auto f = static_cast<float>(words[0]) / 7;
            std::memcpy(words, &f, sizeof f);
        } else if (type.id == TypeId::Float64) {
            const double d = static_cast<double>(words[0]) / 7;
            std::memcpy(words, &d, sizeof d);
        }
        for (std::size_t at = 0; at < width; at += sizeof words)
            std::memcpy(to + i * width + at, words,
                        std::min(sizeof words, width - at));
    }
    return owner;
}

inline DataFrame make_frame(Random& random, dstd::Vector<DataType> types,
                            std::int64_t rows, unsigned nulls, Shape shape) {
    DataFrame out;
    for (std::size_t i = 0; i < types.size(); ++i) {
        out.names.emplace_back(dstd::StringView(dstd::fmt<"c{}">(i)));
        out.columns.push_back(
            make_column(random, types[i], rows, nulls, shape));
    }
    return out;
}

inline std::int64_t offset_at(const dftu_series& s, std::int64_t i) {
    return s.wide_offsets()
               ? reinterpret_cast<const std::int64_t*>(s.offsets.data())[i]
               : reinterpret_cast<const std::int32_t*>(s.offsets.data())[i];
}

/// Whether the cell @p i of @p a is the cell @p k of @p b, both FLAT. Fields
/// below a null struct count too, as the file keeps them.
inline bool same_cell(const dftu_series& a, std::int64_t i,
                      const dftu_series& b, std::int64_t k) {
    const auto valid = [](const dftu_series& s, std::int64_t at) {
        return s.null_count == 0 || dataframe::bit_at(s.validity.data(), at);
    };
    if (a.type != b.type || valid(a, i) != valid(b, k)) return false;
    if (a.type == TypeId::Struct) {
        if (a.nested.size() != b.nested.size()) return false;
        for (std::size_t f = 0; f < a.nested.size(); ++f)
            if (a.nested[f].name != b.nested[f].name ||
                !same_cell(*a.nested[f].series, i, *b.nested[f].series, k))
                return false;
        return true;
    }
    if (a.type == TypeId::FixedSizeList) {
        const std::int32_t width = a.fixed_size();
        for (std::int32_t j = 0; j < width; ++j)
            if (!same_cell(*a.child(), i * width + j, *b.child(),
                           k * width + j))
                return false;
        return true;
    }
    if (!valid(a, i)) return true;
    if (a.type == TypeId::Bool)
        return dataframe::bit_at(a.data.data(), i) ==
               dataframe::bit_at(b.data.data(), k);
    if (a.offsets.size() != 0) {
        const std::int64_t from_a = offset_at(a, i);
        const std::int64_t from_b = offset_at(b, k);
        const std::int64_t size = offset_at(a, i + 1) - from_a;
        if (size != offset_at(b, k + 1) - from_b) return false;
        if (!a.child())
            return size == 0 ||
                   std::memcmp(a.data.data() + from_a, b.data.data() + from_b,
                               static_cast<std::size_t>(size)) == 0;
        for (std::int64_t j = 0; j < size; ++j)
            if (!same_cell(*a.child(), from_a + j, *b.child(), from_b + j))
                return false;
        return true;
    }
    const std::size_t width = a.type == TypeId::FixedSizeBinary
                                  ? static_cast<std::size_t>(a.fixed_size())
                                  : dataframe::byte_width(a.type).value_or(0);
    return width == 0 ||
           std::memcmp(a.data.data() + static_cast<std::size_t>(i) * width,
                       b.data.data() + static_cast<std::size_t>(k) * width,
                       width) == 0;
}

/// Whether @p got has the names, types, index and cells of @p want. Says what
/// differs.
inline bool same_frame(const DataFrame& got, const DataFrame& want) {
    if (got.columns.size() != want.columns.size() ||
        got.num_rows() != want.num_rows()) {
        MESSAGE("rows ", got.num_rows(), " and not ", want.num_rows(),
                ", columns ", got.columns.size(), " and not ",
                want.columns.size());
        return false;
    }
    if (got.index_names().size() != want.index_names().size()) return false;
    for (std::size_t i = 0; i < want.index_names().size(); ++i)
        if (got.index_names()[i] != want.index_names()[i]) return false;
    for (std::size_t c = 0; c < want.columns.size(); ++c) {
        if (got.names[c] != want.names[c] ||
            got.columns[c].data_type() != want.columns[c].data_type()) {
            MESSAGE("column ", c, " has another name or type");
            return false;
        }
        const Series a = got.columns[c].materialize();
        const Series b = want.columns[c].materialize();
        for (std::int64_t r = 0; r < want.num_rows(); ++r)
            if (!same_cell(*a.handle(), r, *b.handle(), r)) {
                MESSAGE("column ", c, " differs in row ", r);
                return false;
            }
    }
    return true;
}

inline dstd::Result<DataFrame> collect(const dataframe::LazyFrame& plan) {
    return default_runtime().block_on(plan.collect());
}

}  // namespace dftracer::utils::artifact::test_files

#endif  // DFTRACER_UTILS_TESTS_ARTIFACT_FRAMES_H
