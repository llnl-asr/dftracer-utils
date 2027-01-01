// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/byte_split.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/child_range.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::Field;
using dataframe::Series;
using dataframe::TypeId;

// The values of a column go to the file as they lie in memory.
static_assert(std::endian::native == std::endian::little);

namespace {

using Bytes = dstd::Vector<std::uint8_t>;

bool is_text_like(TypeId t) {
    return t == TypeId::String || t == TypeId::Binary ||
           t == TypeId::LargeString || t == TypeId::LargeBinary;
}

bool is_list_like(TypeId t) {
    return t == TypeId::List || t == TypeId::LargeList || t == TypeId::Map;
}

std::size_t width_of(const dftu_series& s) {
    if (s.type == TypeId::FixedSizeBinary)
        return static_cast<std::size_t>(s.fixed_size());
    return dataframe::byte_width(s.type).value_or(0);
}

std::int64_t offset_at(const dftu_series& s, std::int64_t i) {
    return s.wide_offsets()
               ? reinterpret_cast<const std::int64_t*>(s.offsets.data())[i]
               : reinterpret_cast<const std::int32_t*>(s.offsets.data())[i];
}

/// Tries the encodings of one piece and keeps the one with the fewest stored
/// bytes.
class Choice {
   public:
    /// @p bitmap goes before the values in every encoding.
    explicit Choice(Bytes bitmap) : bitmap_(std::move(bitmap)) {}

    /// The bitmap and room for @p bytes more.
    Bytes start(std::size_t bytes) const {
        Bytes raw;
        raw.reserve(bitmap_.size() + bytes);
        raw = bitmap_;
        return raw;
    }

    void offer(PieceEncoding encoding, Bytes raw) {
        dstd::Vector<PackedBlock> blocks;
        std::uint64_t stored = 0;
        for (std::size_t at = 0; at < raw.size(); at += MAX_BLOCK) {
            const std::size_t size =
                std::min<std::size_t>(raw.size() - at, MAX_BLOCK);
            blocks.push_back(pack_block(dstd::ByteView(raw.data() + at, size)));
            stored += blocks.back().stored.size();
        }
        if (is_set_ && stored >= stored_) return;
        is_set_ = true;
        stored_ = stored;
        encoding_ = encoding;
        size_ = raw.size();
        blocks_ = std::move(blocks);
        small_ = raw.size() < SMALL_PIECE ? std::move(raw) : Bytes{};
    }

    void take(EncodedPiece& piece) {
        if (!is_set_) offer(PieceEncoding::None, start(0));
        piece.encoding = encoding_;
        piece.size = size_;
        piece.blocks = std::move(blocks_);
        piece.small = std::move(small_);
    }

   private:
    Bytes bitmap_;
    bool is_set_ = false;
    std::uint64_t stored_ = 0;
    PieceEncoding encoding_ = PieceEncoding::None;
    std::uint64_t size_ = 0;
    dstd::Vector<PackedBlock> blocks_;
    Bytes small_;
};

Bytes validity_of(const dftu_series& s) {
    const auto n = static_cast<std::size_t>(s.length);
    Bytes bits(s.validity.data(), s.validity.data() + (n + 7) / 8);
    if (n % 8 != 0)
        bits.back() &= static_cast<std::uint8_t>((1U << (n % 8)) - 1U);
    return bits;
}

std::uint8_t* grow(Bytes& raw, std::size_t bytes) {
    const std::size_t at = raw.size();
    raw.resize(at + bytes);
    return raw.data() + at;
}

/// The lengths of a text or a list as unsigned numbers of @p width bytes.
Bytes lengths_as(dstd::Span<const std::uint64_t> lengths, std::size_t width) {
    Bytes out(lengths.size() * width);
    for (std::size_t i = 0; i < lengths.size(); ++i)
        std::memcpy(out.data() + i * width, &lengths[i], width);
    return out;
}

void put_lengths(Bytes& raw, dstd::Span<const std::uint64_t> lengths,
                 std::size_t width) {
    const Bytes plain = lengths_as(lengths, width);
    split_bytes(plain.data(), lengths.size(), width, grow(raw, plain.size()));
}

template <class T>
dstd::Optional<Bounds> bounds_of(const std::uint8_t* values,
                                 std::size_t count) {
    if (count == 0) return dstd::nullopt;
    const T* v = reinterpret_cast<const T*>(values);
    const auto [low, high] = std::minmax_element(v, v + count);
    if constexpr (std::is_signed_v<T>)
        return Bounds{
            StatisticForm::Int64,
            static_cast<std::uint64_t>(static_cast<std::int64_t>(*low)),
            static_cast<std::uint64_t>(static_cast<std::int64_t>(*high))};
    else
        return Bounds{StatisticForm::Uint64, *low, *high};
}

template <class At>
dstd::Optional<Bounds> float_bounds(std::size_t count, At at) {
    double low = std::numeric_limits<double>::infinity();
    double high = -low;
    for (std::size_t i = 0; i < count; ++i) {
        const double v = at(i);
        if (std::isnan(v)) return dstd::nullopt;
        low = std::min(low, v);
        high = std::max(high, v);
    }
    if (count == 0) return dstd::nullopt;
    return Bounds{StatisticForm::Float64, std::bit_cast<std::uint64_t>(low),
                  std::bit_cast<std::uint64_t>(high)};
}

dstd::Optional<Bounds> bounds_of_type(TypeId t, const std::uint8_t* values,
                                      std::size_t count) {
    if (t == TypeId::Float16) {
        const auto* v = reinterpret_cast<const std::uint16_t*>(values);
        return float_bounds(count, [&](std::size_t i) {
            return static_cast<double>(dataframe::half_to_float(v[i]));
        });
    }
    if (t == TypeId::Float32) {
        const auto* v = reinterpret_cast<const float*>(values);
        return float_bounds(
            count, [&](std::size_t i) { return static_cast<double>(v[i]); });
    }
    if (t == TypeId::Float64) {
        const auto* v = reinterpret_cast<const double*>(values);
        return float_bounds(count, [&](std::size_t i) { return v[i]; });
    }
    switch (dataframe::physical_type(t)) {
        case TypeId::Int8:
            return bounds_of<std::int8_t>(values, count);
        case TypeId::Int16:
            return bounds_of<std::int16_t>(values, count);
        case TypeId::Int32:
            return bounds_of<std::int32_t>(values, count);
        case TypeId::Int64:
            return bounds_of<std::int64_t>(values, count);
        case TypeId::Uint8:
            return bounds_of<std::uint8_t>(values, count);
        case TypeId::Uint16:
            return bounds_of<std::uint16_t>(values, count);
        case TypeId::Uint32:
            return bounds_of<std::uint32_t>(values, count);
        case TypeId::Uint64:
            return bounds_of<std::uint64_t>(values, count);
        default:
            return dstd::nullopt;
    }
}

template <class T>
void hash_numbers(const std::uint8_t* values, std::size_t count,
                  dstd::Vector<std::uint64_t>& out) {
    const T* v = reinterpret_cast<const T*>(values);
    out.reserve(count);
    // A run of one value is common, and one hash of it is enough.
    for (std::size_t i = 0; i < count; ++i) {
        if (i != 0 && v[i] == v[i - 1]) continue;
        if constexpr (std::is_signed_v<T>)
            out.push_back(dstd::hash::value_hash_int64(v[i]));
        else
            out.push_back(dstd::hash::value_hash_uint64(v[i]));
    }
}

/// The hashes of plain integers; none for every other type.
dstd::Vector<std::uint64_t> integer_hashes(TypeId t, const std::uint8_t* values,
                                           std::size_t count) {
    dstd::Vector<std::uint64_t> out;
    switch (t) {
        case TypeId::Int8:
            hash_numbers<std::int8_t>(values, count, out);
            break;
        case TypeId::Int16:
            hash_numbers<std::int16_t>(values, count, out);
            break;
        case TypeId::Int32:
            hash_numbers<std::int32_t>(values, count, out);
            break;
        case TypeId::Int64:
            hash_numbers<std::int64_t>(values, count, out);
            break;
        case TypeId::Uint8:
            hash_numbers<std::uint8_t>(values, count, out);
            break;
        case TypeId::Uint16:
            hash_numbers<std::uint16_t>(values, count, out);
            break;
        case TypeId::Uint32:
            hash_numbers<std::uint32_t>(values, count, out);
            break;
        case TypeId::Uint64:
            hash_numbers<std::uint64_t>(values, count, out);
            break;
        default:
            break;
    }
    return out;
}

bool is_valid(const dftu_series& s, std::int64_t i) {
    return dataframe::bit_at(s.validity.data(), i);
}

/// The bytes [@p first, @p last) of the values of @p s. They are copied to
/// @p copy when somebody can still write them, so that the rows, the bounds and
/// the filter are of the same bytes.
const std::uint8_t* stable_bytes(const dftu_series& s, std::size_t first,
                                 std::size_t last,
                                 dstd::RawBuffer<std::uint8_t>& copy) {
    const std::uint8_t* bytes = s.data.data() + first;
    if (first == last || !dataframe::is_lent(s.data)) return bytes;
    copy.resize(last - first);
    std::memcpy(copy.data(), bytes, last - first);
    return copy.data();
}

/// The values of @p s that are not null, side by side: its own bytes, or a copy
/// in @p dense when there are nulls or @ref stable_bytes makes one.
const std::uint8_t* dense_values(const dftu_series& s, std::uint64_t nulls,
                                 std::size_t width,
                                 dstd::RawBuffer<std::uint8_t>& dense) {
    const auto n = static_cast<std::size_t>(s.length);
    if (nulls == 0) return stable_bytes(s, 0, n * width, dense);
    const std::uint8_t* values = s.data.data();
    dense.resize((n - static_cast<std::size_t>(nulls)) * width);
    std::uint8_t* to = dense.data();
    for (std::size_t i = 0; i < n; ++i) {
        if (!is_valid(s, static_cast<std::int64_t>(i))) continue;
        std::memcpy(to, values + i * width, width);
        to += width;
    }
    return dense.data();
}

/// The texts of @p s that are not null, in @p copy when @ref stable_bytes makes
/// one.
dstd::Vector<dstd::StringView> cells_of(const dftu_series& s,
                                        std::uint64_t nulls,
                                        dstd::RawBuffer<std::uint8_t>& copy) {
    dstd::Vector<dstd::StringView> cells;
    cells.reserve(static_cast<std::size_t>(s.length) -
                  static_cast<std::size_t>(nulls));
    const std::int64_t first = offset_at(s, 0);
    const char* data = reinterpret_cast<const char*>(
        stable_bytes(s, static_cast<std::size_t>(first),
                     static_cast<std::size_t>(offset_at(s, s.length)), copy));
    for (std::int64_t i = 0; i < s.length; ++i) {
        if (nulls != 0 && !is_valid(s, i)) continue;
        const std::int64_t at = offset_at(s, i);
        cells.emplace_back(data + (at - first),
                           static_cast<std::size_t>(offset_at(s, i + 1) - at));
    }
    return cells;
}

class ColumnEncoder {
   public:
    explicit ColumnEncoder(EncodedColumn& out) : out_(out) {}

    dstd::Result<void> node(const Field& field, const Series& in,
                            bool is_root) {
        DFTRACER_UTILS_TRY(const Series column, flatten(in));
        const dftu_series& s = *column.handle();
        if (s.type != field.type.id ||
            !s.params.same(s.type, field.type.params))
            return common::make_error<
                "the column '{}' changes its type from {} to {}">(
                ErrorCode::InvalidArgument, field.name,
                dataframe::type_name(field.type.id),
                dataframe::type_name(s.type));
        const std::size_t at = out_.pieces.size();
        out_.pieces.emplace_back();
        EncodedPiece piece;
        piece.values = static_cast<std::uint64_t>(s.length);
        piece.nulls = static_cast<std::uint64_t>(column.null_count());
        Choice choice(piece.nulls > 0 && piece.nulls < piece.values
                          ? validity_of(s)
                          : Bytes{});
        dstd::Result<void> done;
        if (s.type == TypeId::Struct)
            done = struct_fields(field, column);
        else if (s.type == TypeId::FixedSizeList)
            done = fixed_list(field, column);
        else if (is_list_like(s.type))
            done = list(field, column, piece.nulls, choice);
        else if (piece.nulls != piece.values)
            done = is_text_like(s.type)
                       ? text(s, piece.nulls, choice, is_root)
                       : fixed(s, piece.nulls, choice, is_root);
        if (!done) return done.error();
        choice.take(piece);
        out_.pieces[at] = std::move(piece);
        return {};
    }

   private:
    dstd::Result<void> struct_fields(const Field& field, const Series& s) {
        if (static_cast<std::size_t>(s.num_children()) !=
            field.type.fields.size())
            return common::make_error<"the column '{}' changes its fields">(
                ErrorCode::InvalidArgument, field.name);
        for (std::size_t i = 0; i < field.type.fields.size(); ++i) {
            const Series child = s.child(static_cast<std::int64_t>(i));
            if (!child.valid())
                return common::make_error<
                    "the field '{}' of the column '{}' has no values">(
                    ErrorCode::InvalidArgument, field.type.fields[i].name,
                    field.name);
            if (child.length() != s.length())
                return common::make_error<
                    "the column '{}' has a field of another length">(
                    ErrorCode::InvalidArgument, field.name);
            DFTRACER_UTILS_TRY_VOID(node(field.type.fields[i], child, false));
        }
        return {};
    }

    dstd::Result<void> fixed_list(const Field& field, const Series& s) {
        DFTRACER_UTILS_TRY(
            const Series child,
            values_of(s, 0, s.length() * field.type.fixed_size()));
        return node(field.type.fields.front(), child, false);
    }

    static dstd::Result<Series> values_of(const Series& s, std::int64_t base,
                                          std::int64_t count) {
        return dataframe::child_range<true,
                                      "the {} values of a list cannot be read">(
            s.child(0), base, count);
    }

    dstd::Result<void> list(const Field& field, const Series& column,
                            std::uint64_t nulls, Choice& choice) {
        const dftu_series& s = *column.handle();
        const std::int64_t n = s.length;
        dstd::Vector<std::uint64_t> lengths;
        lengths.reserve(static_cast<std::size_t>(n) -
                        static_cast<std::size_t>(nulls));
        std::int64_t null_values = 0;
        for (std::int64_t i = 0; i < n; ++i) {
            const std::int64_t length = offset_at(s, i + 1) - offset_at(s, i);
            if (nulls != 0 && !is_valid(s, i))
                null_values += length;
            else
                lengths.push_back(static_cast<std::uint64_t>(length));
        }
        if (!lengths.empty()) {
            const std::size_t width =
                dataframe::is_wide_offset_type(s.type) ? 8 : 4;
            Bytes raw = choice.start(lengths.size() * width);
            put_lengths(raw, lengths, width);
            choice.offer(PieceEncoding::Lengths, std::move(raw));
        }
        const std::int64_t base = n == 0 ? 0 : offset_at(s, 0);
        const std::int64_t last = n == 0 ? 0 : offset_at(s, n);
        if (null_values == 0) {
            DFTRACER_UTILS_TRY(const Series child,
                               values_of(column, base, last - base));
            return node(field.type.fields.front(), child, false);
        }
        dstd::Vector<std::int64_t> rows;
        rows.reserve(static_cast<std::size_t>(last - base - null_values));
        for (std::int64_t i = 0; i < n; ++i)
            if (is_valid(s, i))
                for (std::int64_t k = offset_at(s, i); k < offset_at(s, i + 1);
                     ++k)
                    rows.push_back(k);
        return node(field.type.fields.front(), column.child(0).take(rows),
                    false);
    }

    dstd::Result<void> text(const dftu_series& s, std::uint64_t nulls,
                            Choice& choice, bool is_root) {
        dstd::RawBuffer<std::uint8_t> copy;
        const dstd::Vector<dstd::StringView> cells = cells_of(s, nulls, copy);
        const auto offer_constant = [&] {
            Bytes raw = choice.start(cells.front().size());
            raw.insert(raw.end(), cells.front().begin(), cells.front().end());
            choice.offer(PieceEncoding::Constant, std::move(raw));
        };
        const bool has_filter = is_root && (s.type == TypeId::String ||
                                            s.type == TypeId::LargeString);
        if (std::all_of(cells.begin(), cells.end(),
                        [&](dstd::StringView c) { return c == cells[0]; })) {
            offer_constant();
            if (has_filter) {
                const std::uint64_t hash =
                    dstd::hash::value_hash_string(cells.front());
                out_.filter =
                    make_filter(dstd::Span<const std::uint64_t>(&hash, 1));
            }
            return {};
        }
        index_values(cells);
        const std::size_t width =
            dataframe::is_wide_offset_type(s.type) ? 8 : 4;
        Bytes raw = choice.start(0);
        put_texts(raw, cells, width);
        choice.offer(PieceEncoding::Lengths, std::move(raw));
        if (entries_.size() <= cells.size() / 2)
            choice.offer(PieceEncoding::Dictionary,
                         dictionary(choice.start(0), width));
        if (has_filter) out_.filter = make_filter(entry_hashes_);
        return {};
    }

    static void put_texts(Bytes& raw, dstd::Span<const dstd::StringView> cells,
                          std::size_t width) {
        dstd::Vector<std::uint64_t> lengths;
        lengths.reserve(cells.size());
        std::size_t bytes = 0;
        for (const dstd::StringView c : cells) {
            lengths.push_back(c.size());
            bytes += c.size();
        }
        put_lengths(raw, lengths, width);
        std::uint8_t* to = grow(raw, bytes);
        for (const dstd::StringView c : cells) {
            if (!c.empty()) std::memcpy(to, c.data(), c.size());
            to += c.size();
        }
    }

    /// Fills the distinct cells and the code of each cell.
    void index_values(dstd::Span<const dstd::StringView> cells) {
        const std::size_t slots = std::bit_ceil(cells.size() * 2);
        dstd::Vector<std::uint32_t> table(slots, 0);
        entries_.clear();
        entry_hashes_.clear();
        codes_.clear();
        codes_.reserve(cells.size());
        for (const dstd::StringView c : cells) {
            const std::uint64_t hash = dstd::hash::value_hash_string(c);
            std::size_t at = static_cast<std::size_t>(hash) & (slots - 1);
            while (table[at] != 0 && (entry_hashes_[table[at] - 1] != hash ||
                                      entries_[table[at] - 1] != c))
                at = (at + 1) & (slots - 1);
            if (table[at] == 0) {
                entries_.push_back(c);
                entry_hashes_.push_back(hash);
                table[at] = static_cast<std::uint32_t>(entries_.size());
            }
            codes_.push_back(table[at] - 1);
        }
    }

    Bytes dictionary(Bytes raw, std::size_t length_width) const {
        const std::size_t width = entries_.size() <= 0x100     ? 1
                                  : entries_.size() <= 0x10000 ? 2
                                                               : 4;
        dstd::append_u32_le(raw, static_cast<std::uint32_t>(entries_.size()));
        dstd::append_u32_le(raw, static_cast<std::uint32_t>(width));
        put_texts(raw, entries_, length_width);
        Bytes plain(codes_.size() * width);
        for (std::size_t i = 0; i < codes_.size(); ++i)
            std::memcpy(plain.data() + i * width, &codes_[i], width);
        split_bytes(plain.data(), codes_.size(), width,
                    grow(raw, plain.size()));
        return raw;
    }

    dstd::Result<void> fixed(const dftu_series& s, std::uint64_t nulls,
                             Choice& choice, bool is_root) {
        const auto n = static_cast<std::size_t>(s.length);
        const std::size_t count = n - static_cast<std::size_t>(nulls);
        if (s.type == TypeId::Bool) {
            bools(s, nulls, count, choice);
            return {};
        }
        const std::size_t width = width_of(s);
        if (width == 0) return {};
        dstd::RawBuffer<std::uint8_t> dense;
        const std::uint8_t* values = dense_values(s, nulls, width, dense);
        if (is_root) {
            out_.bounds = bounds_of_type(s.type, values, count);
            const dstd::Vector<std::uint64_t> hashes =
                integer_hashes(s.type, values, count);
            if (!hashes.empty())
                out_.filter = make_filter(distinct_hashes(hashes));
        }
        const std::size_t bytes = count * width;
        if (std::memcmp(values, values + width, bytes - width) == 0) {
            Bytes raw = choice.start(width);
            raw.insert(raw.end(), values, values + width);
            choice.offer(PieceEncoding::Constant, std::move(raw));
            return {};
        }
        Bytes raw = choice.start(bytes);
        raw.insert(raw.end(), values, values + bytes);
        choice.offer(PieceEncoding::Plain, std::move(raw));
        if (width > 1) {
            raw = choice.start(bytes);
            split_bytes(values, count, width, grow(raw, bytes));
            choice.offer(PieceEncoding::Split, std::move(raw));
        }
        if (has_deltas(s.type)) {
            raw = choice.start(bytes);
            split_deltas(values, count, width, grow(raw, bytes));
            choice.offer(PieceEncoding::DeltaSplit, std::move(raw));
        }
        return {};
    }

    static void bools(const dftu_series& s, std::uint64_t nulls,
                      std::size_t count, Choice& choice) {
        Bytes bits((count + 7) / 8, 0);
        std::size_t at = 0;
        std::size_t set = 0;
        for (std::int64_t i = 0; i < s.length; ++i) {
            if (nulls != 0 && !is_valid(s, i)) continue;
            if (dataframe::bit_at(s.data.data(), i)) {
                bits[at / 8] |= static_cast<std::uint8_t>(1U << (at % 8));
                ++set;
            }
            ++at;
        }
        Bytes raw = choice.start(bits.size());
        if (set == 0 || set == count) {
            raw.push_back(set == 0 ? 0 : 1);
            choice.offer(PieceEncoding::Constant, std::move(raw));
            return;
        }
        raw.insert(raw.end(), bits.begin(), bits.end());
        choice.offer(PieceEncoding::Plain, std::move(raw));
    }

    EncodedColumn& out_;
    // Of the last text node.
    dstd::Vector<dstd::StringView> entries_;
    dstd::Vector<std::uint64_t> entry_hashes_;
    dstd::Vector<std::uint32_t> codes_;
};

/// The stored length of a text or of a list.
constexpr std::uint64_t LENGTH_BYTES = 4;

std::uint64_t range_bytes(const dftu_series& s, std::int64_t base,
                          std::int64_t count);

// The sum over the rows of `s`, a column that is not FLAT.
std::uint64_t coded_bytes(const dftu_series& s, std::int64_t base,
                          std::int64_t count) {
    const auto rows_of = [&](auto index) {
        const auto* at =
            reinterpret_cast<const decltype(index)*>(s.data.data());
        std::uint64_t sum = 0;
        for (std::int64_t i = base; i < base + count; ++i)
            sum += dataframe::cell_is_null(&s, i)
                       ? LENGTH_BYTES
                       : range_bytes(*s.child(), at[i], 1);
        return sum;
    };
    switch (s.encoding) {
        case dataframe::Encoding::Constant:
            return dstd::bits::mul_sat(
                range_bytes(dataframe::constant_row(s), 0, 1),
                static_cast<std::uint64_t>(count));
        case dataframe::Encoding::Dictionary:
            return rows_of(std::int32_t{});
        case dataframe::Encoding::Selection:
            return rows_of(std::int64_t{});
        case dataframe::Encoding::View: {
            constexpr std::int64_t VIEW_BYTES = 16;
            std::uint64_t sum =
                static_cast<std::uint64_t>(count) * LENGTH_BYTES;
            for (std::int64_t i = base; i < base + count; ++i)
                if (!dataframe::cell_is_null(&s, i))
                    sum += dstd::read_u32_le(s.data.data() + i * VIEW_BYTES);
            return sum;
        }
        case dataframe::Encoding::Chunked: {
            std::uint64_t sum = 0;
            while (count > 0) {
                std::int64_t local = 0;
                const dftu_series& chunk = s.chunk_at(base, local);
                const std::int64_t n = std::min(count, chunk.length - local);
                sum += range_bytes(chunk, local, n);
                base += n;
                count -= n;
            }
            return sum;
        }
        case dataframe::Encoding::Flat:
            break;
    }
    return 0;
}

std::uint64_t range_bytes(const dftu_series& s, std::int64_t base,
                          std::int64_t count) {
    const auto rows = static_cast<std::uint64_t>(count);
    if (count == 0) return 0;
    const bool is_text = is_text_like(s.type);
    if (!is_text && !dataframe::is_nested(s.type))
        return s.type == TypeId::Bool ? rows / 8 : rows * width_of(s);
    if (s.encoding != dataframe::Encoding::Flat)
        return coded_bytes(s, base, count);
    if (is_text)
        return rows * LENGTH_BYTES +
               static_cast<std::uint64_t>(offset_at(s, base + count) -
                                          offset_at(s, base));
    if (s.type == TypeId::Struct) {
        std::uint64_t sum = rows / 8;
        for (const dftu_nested& f : s.nested)
            sum += range_bytes(*f.series, base, count);
        return sum;
    }
    if (s.type == TypeId::FixedSizeList)
        return range_bytes(*s.child(), base * s.fixed_size(),
                           count * s.fixed_size());
    const std::int64_t first = offset_at(s, base);
    return rows * LENGTH_BYTES +
           range_bytes(*s.child(), first, offset_at(s, base + count) - first);
}

}  // namespace

PackedBlock pack_block(dstd::ByteView raw) {
    PackedBlock out;
    dstd::Vector<std::uint8_t> scratch;
    const Packed packed = pack(raw, scratch);
    out.extent = extent_of(packed, 0, raw.size());
    if (packed.codec == Codec::None)
        out.stored.assign(
            packed.bytes.as<std::uint8_t>(),
            packed.bytes.as<std::uint8_t>() + packed.bytes.size());
    else
        out.stored = std::move(scratch);
    return out;
}

std::uint64_t EncodedPiece::stored_bytes() const {
    std::uint64_t sum = 0;
    for (const PackedBlock& b : blocks) sum += b.stored.size();
    return sum;
}

dstd::Result<Series> flatten(const Series& column) {
    Series out = column.is_flat() ? column.share() : column.materialize();
    if (!out.valid() || !out.is_flat())
        return common::make_error<"a {} column cannot be read">(
            ErrorCode::InvalidArgument, dataframe::type_name(column.type()));
    return out;
}

std::uint64_t plain_bytes(const Series& column, std::int64_t offset,
                          std::int64_t count) {
    return range_bytes(*column.handle(), offset, count);
}

dstd::Result<EncodedColumn> encode_column(const Field& field,
                                          const Series& column) {
    EncodedColumn out;
    ColumnEncoder encoder(out);
    DFTRACER_UTILS_TRY_VOID(encoder.node(field, column, true));
    return out;
}

bool can_have_bounds(TypeId type) {
    const std::uint64_t zero = 0;
    return bounds_of_type(type, reinterpret_cast<const std::uint8_t*>(&zero), 1)
        .has_value();
}

ValueFacts facts_of(const Series& column, bool has_hashes) {
    const dftu_series& s = *column.handle();
    const auto nulls = static_cast<std::uint64_t>(column.null_count());
    ValueFacts out;
    out.has_values = nulls != static_cast<std::uint64_t>(s.length);
    if (!out.has_values) return out;
    if (is_text_like(s.type)) {
        if (!has_hashes) return out;
        dstd::RawBuffer<std::uint8_t> copy;
        for (const dstd::StringView c : cells_of(s, nulls, copy))
            out.hashes.push_back(dstd::hash::value_hash_string(c));
    } else if (can_have_bounds(s.type)) {
        const std::size_t count = static_cast<std::size_t>(s.length) -
                                  static_cast<std::size_t>(nulls);
        dstd::RawBuffer<std::uint8_t> dense;
        const std::uint8_t* values = dense_values(s, nulls, width_of(s), dense);
        out.bounds = bounds_of_type(s.type, values, count);
        if (has_hashes) out.hashes = integer_hashes(s.type, values, count);
    }
    return out;
}

}  // namespace dftracer::utils::artifact::detail
