// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/byte_split.h>
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/piece_decoder.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::Series;
using dataframe::TypeId;
using dataframe::writable;
using memory::BufferView;

static_assert(std::endian::native == std::endian::little);

namespace {

using Bytes = dstd::Span<const std::uint8_t>;

std::size_t width_of(const dataframe::DataType& type) {
    if (type.id == TypeId::FixedSizeBinary)
        return static_cast<std::size_t>(type.fixed_size());
    return dataframe::byte_width(type.id).value_or(0);
}

/// The unsigned numbers of @p width bytes that lie as split bytes.
class Numbers {
   public:
    /// @p split has `count * width` bytes.
    static dstd::Result<Numbers> of(Bytes split, std::size_t count,
                                    std::size_t width) {
        Numbers out;
        DFTRACER_UTILS_TRY(out.plain_, room_for(split.size(), "a piece"));
        if (count != 0)
            join_bytes(split.data(), count, width, writable(out.plain_));
        out.width_ = width;
        return out;
    }

    std::uint64_t operator[](std::size_t i) const {
        std::uint64_t v = 0;
        std::memcpy(&v, plain_.data() + i * width_, width_);
        return v;
    }

   private:
    BufferView plain_;
    std::size_t width_ = 1;
};

class ColumnDecoder {
   public:
    ColumnDecoder(dstd::Span<const Node> nodes, std::uint32_t root,
                  dstd::Span<const PieceBytes> pieces)
        : nodes_(nodes), root_(root), pieces_(pieces) {}

    dstd::Result<Series> node(std::uint32_t index) {
        const Node& node = nodes_[index];
        const PieceBytes& piece = pieces_[index - root_];
        const PieceRecord& r = piece.record;
        const TypeId type = node.type.id;
        if (type == TypeId::Unknown)
            return common::make_error<
                "the column '{}' has a type that this build does not know "
                "({})">(dstd::Condition::Unsupported, column_name(),
                        node.type_number);
        if (r.encoding > static_cast<std::uint16_t>(PieceEncoding::Dictionary))
            return common::make_error<
                "the column '{}' has an encoding that this build does not "
                "know ({})">(dstd::Condition::Unsupported, column_name(),
                             r.encoding);
        auto* col = new dftu_series();
        Series owner{col};
        col->type = type;
        col->encoding = dataframe::Encoding::Flat;
        col->params = node.type.params;
        col->length = static_cast<std::int64_t>(r.values);
        Bytes rest(piece.bytes.as<std::uint8_t>(), piece.bytes.size());
        DFTRACER_UTILS_TRY_VOID(validity(r, rest, *col));

        switch (type) {
            case TypeId::Struct:
                DFTRACER_UTILS_TRY_VOID(no_values(r, rest));
                DFTRACER_UTILS_TRY_VOID(struct_fields(index, r, *col));
                return owner;
            case TypeId::FixedSizeList: {
                DFTRACER_UTILS_TRY_VOID(no_values(r, rest));
                const auto width =
                    static_cast<std::uint64_t>(node.type.fixed_size());
                DFTRACER_UTILS_TRY_VOID(child_of(
                    index, dstd::bits::mul_sat(r.values, width), *col));
                return owner;
            }
            case TypeId::List:
            case TypeId::LargeList:
            case TypeId::Map: {
                DFTRACER_UTILS_TRY(const std::uint64_t total,
                                   list(r, rest, *col));
                DFTRACER_UTILS_TRY_VOID(child_of(index, total, *col));
                return owner;
            }
            case TypeId::String:
            case TypeId::Binary:
            case TypeId::LargeString:
            case TypeId::LargeBinary:
                DFTRACER_UTILS_TRY_VOID(text(r, rest, *col));
                return owner;
            case TypeId::Bool:
                DFTRACER_UTILS_TRY_VOID(bools(r, rest, *col));
                return owner;
            default:
                DFTRACER_UTILS_TRY_VOID(fixed(r, rest, node.type, *col));
                return owner;
        }
    }

   private:
    static PieceEncoding encoding_of(const PieceRecord& r) {
        return static_cast<PieceEncoding>(r.encoding);
    }
    static bool is_valid(const dftu_series& col, std::size_t i) {
        return dataframe::bit_at(col.validity.data(),
                                 static_cast<std::int64_t>(i));
    }
    dstd::StringView column_name() const { return nodes_[root_].name; }
    dstd::Unexpected<dstd::Error> bad(dstd::StringView why) const {
        return common::make_error<"the column '{}' is damaged: {}">(
            ErrorCode::Parse, column_name(), why);
    }
    dstd::Result<BufferView> room(std::uint64_t bytes) const {
        return room_for(bytes, column_name());
    }

    /// Takes the bitmap off the front of @p rest.
    dstd::Result<void> validity(const PieceRecord& r, Bytes& rest,
                                dftu_series& col) const {
        if (r.nulls == 0) return {};
        col.null_count = static_cast<std::int64_t>(r.nulls);
        const std::uint64_t bytes = r.values / 8 + (r.values % 8 != 0 ? 1 : 0);
        if (r.nulls == r.values) {
            DFTRACER_UTILS_TRY(col.validity, room(bytes));
            std::memset(writable(col.validity), 0, col.validity.size());
            return {};
        }
        if (rest.size() < bytes) return bad("the bitmap is cut short");
        const Bytes bitmap = rest.first(static_cast<std::size_t>(bytes));
        const unsigned tail = r.values % 8;
        if (tail != 0 && (bitmap.back() >> tail) != 0)
            return bad("the bitmap has bits after its last row");
        if (dstd::bits::popcount_bytes(bitmap.data(), bitmap.size()) !=
            r.values - r.nulls)
            return bad("the bitmap has another number of nulls");
        DFTRACER_UTILS_TRY(col.validity, room(bytes));
        std::memcpy(writable(col.validity), bitmap.data(), bitmap.size());
        rest = rest.subspan(bitmap.size());
        return {};
    }

    /// Whether every cell is null, after a check that no value follows.
    dstd::Result<bool> is_all_null(const PieceRecord& r, Bytes rest) const {
        if (r.nulls != r.values) return false;
        DFTRACER_UTILS_TRY_VOID(no_values(r, rest));
        return true;
    }

    dstd::Result<void> no_values(const PieceRecord& r, Bytes rest) const {
        if (encoding_of(r) != PieceEncoding::None)
            return bad("a piece with no values has an encoding");
        if (!rest.empty()) return bad("a piece with no values has bytes");
        return {};
    }

    dstd::Result<void> struct_fields(std::uint32_t index, const PieceRecord& r,
                                     dftu_series& col) {
        const Node& node = nodes_[index];
        std::uint32_t child = index + 1;
        col.nested.reserve(node.child_count);
        for (std::uint32_t i = 0; i < node.child_count; ++i) {
            const Node& below = nodes_[child];
            if (pieces_[child - root_].record.values != r.values)
                return bad("a field has another number of rows");
            DFTRACER_UTILS_TRY(Series field, this->node(child));
            col.nested.push_back(
                {adopt_series(field.release()), dstd::String(below.name)});
            child = below.end;
        }
        return {};
    }

    dstd::Result<void> child_of(std::uint32_t index, std::uint64_t values,
                                dftu_series& col) {
        if (pieces_[index + 1 - root_].record.values != values)
            return bad("the values of a list have another number");
        DFTRACER_UTILS_TRY(Series child, node(index + 1));
        col.set_child(adopt_series(child.release()));
        return {};
    }

    /// Moves the @p count values at the front of @p values to their rows and
    /// zeroes the rows that are null.
    static void spread(const dftu_series& col, std::size_t rows,
                       std::size_t count, std::size_t width,
                       std::uint8_t* values) {
        std::size_t from = count;
        for (std::size_t i = rows; i-- > 0;) {
            if (is_valid(col, i)) {
                --from;
                if (from != i)
                    std::memmove(values + i * width, values + from * width,
                                 width);
            } else {
                std::memset(values + i * width, 0, width);
            }
        }
    }

    dstd::Result<void> fixed(const PieceRecord& r, Bytes rest,
                             const dataframe::DataType& type,
                             dftu_series& col) const {
        const std::size_t width = width_of(type);
        const std::uint64_t total = dstd::bits::mul_sat<std::uint64_t>(
            r.values, static_cast<std::uint64_t>(width));
        DFTRACER_UTILS_TRY(col.data, room(total));
        DFTRACER_UTILS_TRY(const bool is_empty, is_all_null(r, rest));
        if (is_empty) {
            if (total != 0) std::memset(writable(col.data), 0, col.data.size());
            return {};
        }
        if (width == 0) return no_values(r, rest);
        const auto rows = static_cast<std::size_t>(r.values);
        const auto count = static_cast<std::size_t>(r.values - r.nulls);
        std::uint8_t* out = writable(col.data);
        const PieceEncoding encoding = encoding_of(r);
        if (encoding == PieceEncoding::Constant) {
            if (rest.size() != width) return bad("a constant has a bad size");
            for (std::size_t i = 0; i < count; ++i)
                std::memcpy(out + i * width, rest.data(), width);
        } else {
            if (rest.size() != count * width)
                return bad("the values have a bad size");
            if (encoding == PieceEncoding::Plain)
                std::memcpy(out, rest.data(), rest.size());
            else if (encoding == PieceEncoding::Split)
                join_bytes(rest.data(), count, width, out);
            else if (encoding == PieceEncoding::DeltaSplit &&
                     has_deltas(type.id))
                join_deltas(rest.data(), count, width, out);
            else
                return bad("the type does not have this encoding");
        }
        if (r.nulls != 0) spread(col, rows, count, width, out);
        return {};
    }

    dstd::Result<void> bools(const PieceRecord& r, Bytes rest,
                             dftu_series& col) const {
        const std::uint64_t bytes = r.values / 8 + (r.values % 8 != 0 ? 1 : 0);
        DFTRACER_UTILS_TRY(col.data, room(bytes));
        if (bytes != 0) std::memset(writable(col.data), 0, col.data.size());
        DFTRACER_UTILS_TRY(const bool is_empty, is_all_null(r, rest));
        if (is_empty) return {};
        const auto rows = static_cast<std::size_t>(r.values);
        const auto count = static_cast<std::size_t>(r.values - r.nulls);
        std::uint8_t* out = writable(col.data);
        const auto set = [&](std::size_t i) {
            out[i / 8] |= static_cast<std::uint8_t>(1U << (i % 8));
        };
        if (encoding_of(r) == PieceEncoding::Constant) {
            if (rest.size() != 1 || rest[0] > 1)
                return bad("a constant has a bad size");
            if (rest[0] == 0) return {};
            for (std::size_t i = 0; i < rows; ++i)
                if (r.nulls == 0 || is_valid(col, i)) set(i);
            return {};
        }
        if (encoding_of(r) != PieceEncoding::Plain)
            return bad("the type does not have this encoding");
        if (rest.size() != (count + 7) / 8)
            return bad("the values have a bad size");
        std::size_t at = 0;
        for (std::size_t i = 0; i < rows; ++i) {
            if (r.nulls != 0 && !is_valid(col, i)) continue;
            if (dataframe::bit_at(rest.data(), static_cast<std::int64_t>(at)))
                set(i);
            ++at;
        }
        return {};
    }

    /// Fills the offsets of @p col from the length of each value, `length(k)`,
    /// and gives their sum. A sum over @p most is an error.
    template <class Length>
    dstd::Result<std::uint64_t> offsets(const PieceRecord& r, dftu_series& col,
                                        std::uint64_t most,
                                        Length length) const {
        const bool wide = dataframe::is_wide_offset_type(col.type);
        const std::uint64_t limit = std::min<std::uint64_t>(
            most, wide ? std::numeric_limits<std::int64_t>::max()
                       : std::numeric_limits<std::int32_t>::max());
        const std::uint64_t width = wide ? 8 : 4;
        DFTRACER_UTILS_TRY(col.offsets, room(dstd::bits::mul_sat<std::uint64_t>(
                                            r.values + 1, width)));
        std::uint8_t* out = writable(col.offsets);
        const auto rows = static_cast<std::size_t>(r.values);
        std::uint64_t sum = 0;
        std::size_t k = 0;
        std::memset(out, 0, static_cast<std::size_t>(width));
        for (std::size_t i = 0; i < rows; ++i) {
            if (r.nulls == 0 || is_valid(col, i)) {
                const std::uint64_t next = length(k++);
                if (next > limit - sum) return bad("the lengths do not add up");
                sum += next;
            }
            std::memcpy(out + (i + 1) * width, &sum,
                        static_cast<std::size_t>(width));
        }
        return sum;
    }

    dstd::Result<std::uint64_t> list(const PieceRecord& r, Bytes rest,
                                     dftu_series& col) const {
        DFTRACER_UTILS_TRY(const bool is_empty, is_all_null(r, rest));
        if (is_empty) return offsets(r, col, 0, [](std::size_t) { return 0; });
        const std::uint64_t count = r.values - r.nulls;
        const std::uint64_t width =
            dataframe::is_wide_offset_type(col.type) ? 8 : 4;
        if (encoding_of(r) != PieceEncoding::Lengths)
            return bad("the type does not have this encoding");
        if (rest.size() != dstd::bits::mul_sat(count, width))
            return bad("the lengths have a bad size");
        DFTRACER_UTILS_TRY(const Numbers lengths,
                           Numbers::of(rest, static_cast<std::size_t>(count),
                                       static_cast<std::size_t>(width)));
        return offsets(r, col, std::numeric_limits<std::int64_t>::max(),
                       [&](std::size_t k) { return lengths[k]; });
    }

    dstd::Result<void> text(const PieceRecord& r, Bytes rest,
                            dftu_series& col) const {
        DFTRACER_UTILS_TRY(const bool is_empty, is_all_null(r, rest));
        if (is_empty) {
            DFTRACER_UTILS_TRY_VOID(
                offsets(r, col, 0, [](std::size_t) { return 0; }));
            DFTRACER_UTILS_TRY(col.data, room(0));
            return {};
        }
        const std::uint64_t width =
            dataframe::is_wide_offset_type(col.type) ? 8 : 4;
        switch (encoding_of(r)) {
            case PieceEncoding::Constant:
                return constant_text(r, rest, col);
            case PieceEncoding::Lengths:
                return plain_text(r, rest, width, col);
            case PieceEncoding::Dictionary:
                return dictionary_text(r, rest, width, col);
            default:
                return bad("the type does not have this encoding");
        }
    }

    dstd::Result<void> constant_text(const PieceRecord& r, Bytes rest,
                                     dftu_series& col) const {
        DFTRACER_UTILS_TRY(
            const std::uint64_t total,
            offsets(r, col, std::numeric_limits<std::int64_t>::max(),
                    [&](std::size_t) { return rest.size(); }));
        DFTRACER_UTILS_TRY(col.data, room(total));
        if (total == 0) return {};
        std::uint8_t* out = writable(col.data);
        for (std::uint64_t at = 0; at < total; at += rest.size())
            std::memcpy(out + at, rest.data(), rest.size());
        return {};
    }

    dstd::Result<void> plain_text(const PieceRecord& r, Bytes rest,
                                  std::uint64_t width, dftu_series& col) const {
        const std::uint64_t count = r.values - r.nulls;
        const std::uint64_t head = dstd::bits::mul_sat(count, width);
        if (rest.size() < head) return bad("the lengths have a bad size");
        DFTRACER_UTILS_TRY(
            const Numbers lengths,
            Numbers::of(rest.first(static_cast<std::size_t>(head)),
                        static_cast<std::size_t>(count),
                        static_cast<std::size_t>(width)));
        rest = rest.subspan(static_cast<std::size_t>(head));
        DFTRACER_UTILS_TRY(const std::uint64_t total,
                           offsets(r, col, rest.size(),
                                   [&](std::size_t k) { return lengths[k]; }));
        if (total != rest.size()) return bad("the lengths do not add up");
        DFTRACER_UTILS_TRY(col.data, room(total));
        if (total != 0)
            std::memcpy(writable(col.data), rest.data(), rest.size());
        return {};
    }

    dstd::Result<void> dictionary_text(const PieceRecord& r, Bytes rest,
                                       std::uint64_t width,
                                       dftu_series& col) const {
        const auto count = static_cast<std::size_t>(r.values - r.nulls);
        if (rest.size() < DICTIONARY_HEAD_BYTES)
            return bad("the dictionary is cut short");
        const std::uint32_t entries = dstd::read_u32_le(rest.data());
        const std::uint32_t code_width = dstd::read_u32_le(rest.data() + 4);
        rest = rest.subspan(DICTIONARY_HEAD_BYTES);
        if (code_width != 1 && code_width != 2 && code_width != 4)
            return bad("the dictionary has a bad code width");
        const std::uint64_t head = std::uint64_t{entries} * width;
        const std::uint64_t codes_size =
            dstd::bits::mul_sat<std::uint64_t>(count, code_width);
        if (rest.size() < head || rest.size() - head < codes_size)
            return bad("the dictionary is cut short");
        const auto head_size = static_cast<std::size_t>(head);
        DFTRACER_UTILS_TRY(const Numbers lengths,
                           Numbers::of(rest.first(head_size), entries,
                                       static_cast<std::size_t>(width)));
        const Bytes texts =
            rest.subspan(head_size, rest.size() - head_size -
                                        static_cast<std::size_t>(codes_size));
        DFTRACER_UTILS_TRY(
            const Numbers codes,
            Numbers::of(rest.last(static_cast<std::size_t>(codes_size)), count,
                        code_width));
        dstd::Vector<dstd::StringView> cells;
        DFTRACER_UTILS_TRY_VOID(check_room(
            std::uint64_t{entries} * sizeof(dstd::StringView), column_name()));
        DFTRACER_UTILS_TRY_VOID(dstd::try_reserve(cells, entries));
        std::uint64_t at = 0;
        for (std::uint32_t i = 0; i < entries; ++i) {
            const std::uint64_t size = lengths[i];
            if (size > texts.size() - at)
                return bad("the lengths do not add up");
            cells.emplace_back(reinterpret_cast<const char*>(texts.data()) + at,
                               static_cast<std::size_t>(size));
            at += size;
        }
        if (at != texts.size()) return bad("the lengths do not add up");
        for (std::size_t k = 0; k < count; ++k)
            if (codes[k] >= entries)
                return bad("a code is not in the dictionary");
        const auto cell = [&](std::size_t k) {
            return cells[static_cast<std::size_t>(codes[k])];
        };
        DFTRACER_UTILS_TRY(
            const std::uint64_t total,
            offsets(r, col, std::numeric_limits<std::int64_t>::max(),
                    [&](std::size_t k) { return cell(k).size(); }));
        DFTRACER_UTILS_TRY(col.data, room(total));
        if (total == 0) return {};
        std::uint8_t* out = writable(col.data);
        for (std::size_t k = 0; k < count; ++k) {
            const dstd::StringView c = cell(k);
            if (!c.empty()) std::memcpy(out, c.data(), c.size());
            out += c.size();
        }
        return {};
    }

    dstd::Span<const Node> nodes_;
    std::uint32_t root_;
    dstd::Span<const PieceBytes> pieces_;
};

}  // namespace

dstd::Result<Series> decode_column(dstd::Span<const Node> nodes,
                                   std::uint32_t root,
                                   dstd::Span<const PieceBytes> pieces) {
    return ColumnDecoder(nodes, root, pieces).node(root);
}

dstd::Vector<PieceBytes> null_pieces(dstd::Span<const Node> nodes,
                                     std::uint32_t root, std::uint64_t rows) {
    dstd::Vector<PieceBytes> out(nodes[root].end - root);
    out[0].record.values = rows;
    for (std::uint32_t n = root; n < nodes[root].end; ++n) {
        PieceRecord& r = out[n - root].record;
        r.nulls = r.values;
        const dataframe::DataType& type = nodes[n].type;
        // A null list has no values, and the other nested types keep theirs.
        std::uint64_t below = 0;
        if (type.id == TypeId::Struct) below = r.values;
        if (type.id == TypeId::FixedSizeList)
            below = dstd::bits::mul_sat(
                r.values, static_cast<std::uint64_t>(type.fixed_size()));
        std::uint32_t child = n + 1;
        for (std::uint32_t i = 0; i < nodes[n].child_count; ++i) {
            out[child - root].record.values = below;
            child = nodes[child].end;
        }
    }
    return out;
}

std::uint64_t memory_bytes(const dataframe::DataType& type,
                           const PieceRecord& record) {
    using dstd::bits::add_sat;
    using dstd::bits::mul_sat;
    const std::uint64_t values = record.values;
    const std::uint64_t bitmap =
        record.nulls != 0 ? values / 8 + (values % 8 != 0 ? 1 : 0) : 0;
    // The bytes of the values as they are stored. A piece of nulls has none.
    std::uint64_t stored = record.nulls == values
                               ? 0
                               : record.size - std::min(record.size, bitmap);
    // A constant is stored once and copied for each value.
    if (record.encoding == static_cast<std::uint16_t>(PieceEncoding::Constant))
        stored = mul_sat(stored, values - record.nulls);
    const bool has_lengths =
        record.encoding == static_cast<std::uint16_t>(PieceEncoding::Lengths);
    const auto text = [&](std::uint64_t width) {
        const std::uint64_t lengths =
            has_lengths ? mul_sat(values - record.nulls, width) : 0;
        return stored - std::min(stored, lengths);
    };
    const auto with_offsets = [&](std::uint64_t width, std::uint64_t data) {
        return add_sat(
            bitmap,
            add_sat(mul_sat(add_sat<std::uint64_t>(values, 1), width), data));
    };
    switch (type.id) {
        case TypeId::String:
        case TypeId::Binary:
            return with_offsets(4, text(4));
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            return with_offsets(8, text(8));
        case TypeId::List:
        case TypeId::Map:
            return with_offsets(4, 0);
        case TypeId::LargeList:
            return with_offsets(8, 0);
        case TypeId::Bool:
            return add_sat(bitmap, values / 8 + (values % 8 != 0 ? 1 : 0));
        default:
            return add_sat(bitmap,
                           mul_sat<std::uint64_t>(values, width_of(type)));
    }
}

}  // namespace dftracer::utils::artifact::detail
