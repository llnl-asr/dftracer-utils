// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/decimal_arith.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/little_endian.h>

#include <algorithm>
#include <array>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::DataType;
using dataframe::Field;
using dataframe::TimeUnit;
using dataframe::TypeId;

namespace {

/// The type of each @ref TypeNumber, from 1.
constexpr std::array TYPES = [] {
    using enum TypeId;
    return std::array{Bool,          Int8,        Int16,
                      Int32,         Int64,       Uint8,
                      Uint16,        Uint32,      Uint64,
                      Float16,       Float32,     Float64,
                      Date32,        Date64,      Time32,
                      Time64,        Timestamp,   Duration,
                      Decimal128,    Decimal256,  FixedSizeBinary,
                      String,        Binary,      List,
                      LargeString,   LargeBinary, LargeList,
                      FixedSizeList, Struct,      Map};
}();
static_assert(TYPES.size() == static_cast<std::size_t>(TypeNumber::Map));

template <dstd::FixedString S, class... A>
dstd::Unexpected<dstd::Error> bad(const A&... a) {
    return common::make_error<S>(ErrorCode::Parse, a...);
}

bool is_temporal(TypeId t) {
    return t == TypeId::Time32 || t == TypeId::Time64 ||
           t == TypeId::Timestamp || t == TypeId::Duration;
}

bool is_decimal(TypeId t) {
    return t == TypeId::Decimal128 || t == TypeId::Decimal256;
}

bool is_text(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString;
}

bool child_count_fits(TypeId t, std::uint32_t count) {
    switch (t) {
        case TypeId::Unknown:
        case TypeId::Struct:
            return true;
        case TypeId::List:
        case TypeId::LargeList:
        case TypeId::FixedSizeList:
        case TypeId::Map:
            return count == 1;
        default:
            return count == 0;
    }
}

dstd::StringView text_at(const std::uint8_t* text, std::uint32_t place,
                         std::uint32_t size) {
    return {reinterpret_cast<const char*>(text) + place, size};
}

/// Counts @p bytes in @p room, or gives OutOfMemory when the machine or the
/// hard limit does not have them.
dstd::Result<void> make_room(Room& room, std::uint64_t bytes) {
    DFTRACER_UTILS_TRY_VOID(check_room(bytes, "the directory"));
    return room.need(static_cast<std::size_t>(bytes), "the directory");
}

/// A set of the numbers below its size.
class NumberSet {
   public:
    static constexpr std::uint64_t WORD_BITS = 64;
    static std::uint64_t bytes(std::uint64_t size) {
        return dstd::bits::div_ceil(size, WORD_BITS) * sizeof(std::uint64_t);
    }

    explicit NumberSet(std::uint64_t size)
        : words_(
              static_cast<std::size_t>(dstd::bits::div_ceil(size, WORD_BITS))) {
    }

    /// False when @p number is there.
    bool insert(std::uint64_t number) {
        std::uint64_t& word = words_[number / WORD_BITS];
        const std::uint64_t bit = std::uint64_t{1} << (number % WORD_BITS);
        const bool is_new = (word & bit) == 0;
        word |= bit;
        return is_new;
    }

   private:
    dstd::Vector<std::uint64_t> words_;
};

}  // namespace

TypeId type_of(std::uint16_t number) {
    return number >= 1 && number <= TYPES.size() ? TYPES[number - 1]
                                                 : TypeId::Unknown;
}

std::uint16_t number_of(TypeId type) {
    const auto found = std::find(TYPES.begin(), TYPES.end(), type);
    if (found == TYPES.end()) return 0;
    return static_cast<std::uint16_t>(found - TYPES.begin() + 1);
}

bool has_good_parameters(const DataType& type) {
    const TimeUnit unit = type.time_unit();
    const bool is_coarse = unit == TimeUnit::Second || unit == TimeUnit::Milli;
    const auto fits = [&](std::int32_t most) {
        return type.decimal_precision() >= 1 &&
               type.decimal_precision() <= most &&
               type.decimal_scale() >= -most && type.decimal_scale() <= most;
    };
    switch (type.id) {
        case TypeId::Time32:
            return is_coarse;
        case TypeId::Time64:
            return !is_coarse;
        case TypeId::Decimal128:
            return fits(dataframe::DECIMAL128_MAX_PRECISION);
        case TypeId::Decimal256:
            return fits(dataframe::DECIMAL256_MAX_PRECISION);
        default:
            return type.fixed_size() >= 0;
    }
}

bool has_deltas(TypeId type) {
    switch (dataframe::physical_type(type)) {
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

dstd::Result<void> NodeTree::add(const NodeRecord& record) {
    Node node;
    node.type_number = record.type;
    node.flags = record.flags;
    node.child_count = record.child_count;
    node.name = record.name;
    const TypeId id = type_of(record.type);
    node.type.id = id;
    if (!child_count_fits(id, record.child_count))
        return bad<"the schema: a node of the type {} has {} children">(
            record.type, record.child_count);
    if (id == TypeId::Unknown) {
        nodes.push_back(std::move(node));
        return {};
    }
    const auto bad_parameter = [&] {
        return bad<"the schema: a node of the type {} has a bad parameter">(
            record.type);
    };
    if (is_temporal(id)) {
        if (record.unit < 1 || record.unit > 4) return bad_parameter();
        node.type.set_time_unit(static_cast<TimeUnit>(record.unit - 1));
    } else if (record.unit != 0) {
        return bad_parameter();
    }
    if (!record.zone.empty()) {
        if (id != TypeId::Timestamp || record.zone.size() > MAX_ZONE)
            return bad_parameter();
        node.type.set_timezone(record.zone);
    }
    // Each of them does nothing to a type that does not have it.
    node.type.set_decimal(record.size, record.scale);
    node.type.set_fixed_size(record.size);
    if (!has_good_parameters(node.type)) return bad_parameter();
    if ((node.flags & NODE_JSON) != 0) {
        if (!is_text(id)) return bad_parameter();
        node.type.set_json(true);
    }
    nodes.push_back(std::move(node));
    return {};
}

dstd::Result<void> NodeTree::finish() {
    struct Open {
        std::uint32_t node;
        std::uint32_t children_left;
    };
    const auto count = static_cast<std::uint32_t>(nodes.size());
    dstd::Vector<Open> open;
    for (std::uint32_t i = 0; i < count; ++i) {
        if (open.empty()) roots.push_back(i);
        if (!open.empty() && (nodes[i].flags & NODE_INDEX) != 0)
            return bad<"the schema: a nested node is a row index">();
        if (!open.empty()) --open.back().children_left;
        open.push_back({i, nodes[i].child_count});
        if (open.size() > MAX_DEPTH)
            return bad<"the schema: the types are nested too deep">();
        while (!open.empty() && open.back().children_left == 0) {
            nodes[open.back().node].end = i + 1;
            open.pop_back();
        }
    }
    if (!open.empty()) return bad<"the schema misses a node">();
    for (std::uint32_t i = 0; i < count; ++i) {
        if (nodes[i].type.id != TypeId::Map) continue;
        const Node& entry = nodes[i + 1];
        if (entry.type.id != TypeId::Struct || entry.child_count != 2)
            return bad<"the schema: a map has no key and value">();
    }
    for (const std::uint32_t root : roots) {
        DFTRACER_UTILS_TRY(Field field, field_of(root));
        schema.fields.push_back(std::move(field));
    }
    return {};
}

// The depth is at most MAX_DEPTH, so the recursion is safe.
dstd::Result<Field> NodeTree::field_of(std::uint32_t index) const {
    const Node& node = nodes[index];
    Field field{dstd::String(node.name), node.type,
                (node.flags & NODE_NEVER_NULL) == 0};
    std::uint32_t child = index + 1;
    for (std::uint32_t i = 0; i < node.child_count; ++i) {
        DFTRACER_UTILS_TRY(Field below, field_of(child));
        // A type with an unknown one below it is not one a column can have.
        if (below.type.id == TypeId::Unknown) field.type = DataType{};
        if (field.type.id != TypeId::Unknown)
            field.type.fields.push_back(std::move(below));
        child = nodes[child].end;
    }
    return field;
}

bool is_same_type(const NodeTree& one, std::uint32_t a, const NodeTree& other,
                  std::uint32_t b) {
    const Node& x = one.nodes[a];
    const Node& y = other.nodes[b];
    // The nodes hold their parameters and not what is below them.
    if (x.type_number != y.type_number || x.child_count != y.child_count ||
        x.type != y.type)
        return false;
    std::uint32_t p = a + 1;
    std::uint32_t q = b + 1;
    for (std::uint32_t i = 0; i < x.child_count; ++i) {
        if (x.type.id == TypeId::Struct &&
            one.nodes[p].name != other.nodes[q].name)
            return false;
        if (!is_same_type(one, p, other, q)) return false;
        p = one.nodes[p].end;
        q = other.nodes[q].end;
    }
    return true;
}

NodeRecord record_of(const Field& field, bool is_index) {
    const DataType& type = field.type;
    NodeRecord out;
    out.name = field.name;
    out.type = number_of(type.id);
    out.flags = static_cast<std::uint16_t>((is_index ? NODE_INDEX : 0) |
                                           (type.is_json() ? NODE_JSON : 0));
    out.child_count = static_cast<std::uint32_t>(type.fields.size());
    out.size =
        is_decimal(type.id) ? type.decimal_precision() : type.fixed_size();
    out.scale = type.decimal_scale();
    out.unit = is_temporal(type.id)
                   ? static_cast<std::uint32_t>(type.time_unit()) + 1
                   : 0;
    out.zone = type.timezone();
    return out;
}

std::uint64_t Directory::parsed_bytes(std::uint64_t node_count,
                                      std::uint64_t name_bytes,
                                      std::uint64_t part_count) {
    // A field and a timezone copy the text. A nested field is there twice while
    // the schema is made.
    return node_count * (sizeof(Node) + 2 * sizeof(Field)) + 3 * name_bytes +
           (part_count + 1) * sizeof(std::uint64_t);
}

dstd::Result<Directory> Directory::parse(memory::BufferView bytes,
                                         std::size_t size,
                                         std::uint64_t item_size) {
    Directory out;
    out.bytes_ = std::move(bytes);
    out.item_size_ = item_size;
    DFTRACER_UTILS_TRY_VOID(out.read_sections(size));
    DFTRACER_UTILS_TRY_VOID(out.count_names());
    DFTRACER_UTILS_TRY_VOID(
        make_room(out.room_, parsed_bytes(out.node_records_.count,
                                          out.name_bytes_, out.parts_.count)));
    DFTRACER_UTILS_TRY_VOID(out.read_nodes());
    DFTRACER_UTILS_TRY_VOID(out.check_records(item_size));
    out.first_rows_.reserve(out.parts_.count + 1);
    std::uint64_t rows = 0;
    out.first_rows_.push_back(0);
    for (std::size_t i = 0; i < out.parts_.count; ++i) {
        const std::uint64_t n = dstd::read_u64_le(out.parts_.at(i));
        rows = dstd::bits::add_sat(rows, n);
        if (n == 0 || rows > static_cast<std::uint64_t>(INT64_MAX))
            return bad<"the directory: the part {} has {} rows">(i, n);
        out.first_rows_.push_back(rows);
    }
    for (std::size_t p = 0; p < out.part_count(); ++p)
        for (const std::uint32_t root : out.tree_.roots)
            if (out.piece(p, root).values != out.part_rows(p))
                return bad<
                    "the directory: a column of the part {} has not the rows "
                    "of the part">(p);
    return out;
}

dstd::Result<void> Directory::read_sections(std::size_t size) {
    dstd::LeReader in(bytes_.data(), size);
    std::uint32_t count = 0;
    std::uint32_t zero = 0;
    if (!in.u32(count) || !in.u32(zero))
        return bad<"the directory is cut short">();
    struct Known {
        SectionTag tag;
        Section* section;
        std::size_t least;
        std::size_t most_records;
        bool is_seen = false;
    };
    std::array<Known, 7> known{{
        {SectionTag::Text, &text_, 1, MAX_DIRECTORY},
        {SectionTag::Nodes, &node_records_, NODE_BYTES, MAX_NODES},
        {SectionTag::Parts, &parts_, PART_BYTES, MAX_PARTS},
        {SectionTag::Blocks, &blocks_, BLOCK_BYTES, MAX_BLOCKS},
        {SectionTag::Pieces, &pieces_, PIECE_BYTES, MAX_DIRECTORY},
        {SectionTag::Statistics, &statistics_, STATISTIC_BYTES, MAX_DIRECTORY},
        {SectionTag::Filters, &filters_, GROUP_BYTES, MAX_DIRECTORY},
    }};
    // Only as many as the bytes can hold, whatever the head says.
    const std::size_t most =
        std::min<std::size_t>(count, size / SECTION_HEAD_BYTES);
    Room room;
    DFTRACER_UTILS_TRY_VOID(make_room(
        room, dstd::hash_map_bytes<std::uint32_t, std::uint32_t>(most)));
    dstd::HashSet<std::uint32_t> tags;
    tags.reserve(most);
    for (std::uint32_t i = 0; i < count; ++i) {
        std::uint32_t tag = 0;
        std::uint32_t flags = 0;
        std::uint32_t stride = 0;
        std::uint64_t records = 0;
        std::uint64_t bytes = 0;
        if (!in.u32(tag) || !in.u32(flags) || !in.u32(stride) ||
            !in.u32(zero) || !in.u64(records) || !in.u64(bytes))
            return bad<"the directory is cut short">();
        if (bytes > in.remaining())
            return bad<"the directory: the section {} is cut short">(tag);
        const std::uint8_t* at = in.take(static_cast<std::size_t>(bytes));
        const std::size_t padding = dstd::bits::align_up(bytes, 8) - bytes;
        if (at == nullptr || in.take(padding) == nullptr)
            return bad<"the directory: the section {} is cut short">(tag);
        if (!tags.insert(tag).second)
            return bad<"the directory has the section {} twice">(tag);
        const auto found =
            std::find_if(known.begin(), known.end(), [&](const Known& k) {
                return static_cast<std::uint32_t>(k.tag) == tag;
            });
        if (found == known.end()) {
            if ((flags & SECTION_REQUIRED) != 0)
                return common::make_error<
                    "the table needs the section {}, which this build does not "
                    "know">(dstd::Condition::Unsupported, tag);
            continue;
        }
        const bool has_rest = found->tag == SectionTag::Filters;
        const bool stride_fits =
            found->least == 1 ? stride == 1
                              : stride >= found->least && stride % 8 == 0;
        const std::uint64_t used =
            dstd::bits::mul_sat<std::uint64_t>(records, stride);
        if (!stride_fits || records > found->most_records ||
            (has_rest ? used > bytes : used != bytes))
            return bad<"the directory: the section {} has a bad size">(tag);
        *found->section = {at, stride, static_cast<std::size_t>(records),
                           static_cast<std::size_t>(bytes)};
        found->is_seen = true;
    }
    if (in.remaining() != 0)
        return bad<"the directory has bytes after its last section">();
    for (const Known& k : known)
        if (!k.is_seen && k.tag <= SectionTag::Pieces)
            return bad<"the directory has no section {}">(
                static_cast<std::uint32_t>(k.tag));
    return {};
}

dstd::Result<void> Directory::count_names() {
    const auto inside = [&](std::uint32_t place, std::uint32_t bytes) {
        return place <= text_.bytes && bytes <= text_.bytes - place;
    };
    for (std::size_t i = 0; i < node_records_.count; ++i) {
        const std::uint8_t* r = node_records_.at(i);
        const std::uint32_t name_size = dstd::read_u32_le(r + 12);
        const std::uint32_t zone_size = dstd::read_u32_le(r + 32);
        // Nodes may share a name in the text, so a small file could ask for a
        // large copy of it for each node.
        const std::uint64_t names = std::uint64_t{name_size} + zone_size;
        if (!inside(dstd::read_u32_le(r + 8), name_size) ||
            !inside(dstd::read_u32_le(r + 28), zone_size) ||
            names > MAX_DIRECTORY - name_bytes_)
            return bad<"the directory: a name lies outside the text">();
        name_bytes_ += names;
    }
    return {};
}

dstd::Result<void> Directory::read_nodes() {
    tree_.nodes.reserve(node_records_.count);
    for (std::size_t i = 0; i < node_records_.count; ++i) {
        const std::uint8_t* r = node_records_.at(i);
        NodeRecord record;
        record.name = text_at(text_.records, dstd::read_u32_le(r + 8),
                              dstd::read_u32_le(r + 12));
        record.type = dstd::read_u16_le(r);
        record.flags = dstd::read_u16_le(r + 2);
        record.child_count = dstd::read_u32_le(r + 4);
        record.size = static_cast<std::int32_t>(dstd::read_u32_le(r + 16));
        record.scale = static_cast<std::int32_t>(dstd::read_u32_le(r + 20));
        record.unit = dstd::read_u32_le(r + 24);
        record.zone = text_at(text_.records, dstd::read_u32_le(r + 28),
                              dstd::read_u32_le(r + 32));
        DFTRACER_UTILS_TRY_VOID(tree_.add(record));
    }
    return tree_.finish();
}

dstd::Result<void> Directory::check_records(std::uint64_t item_size) const {
    if (pieces_.count != dstd::bits::mul_sat(parts_.count, tree_.nodes.size()))
        return bad<"the directory has {} pieces for {} parts of {} nodes">(
            pieces_.count, parts_.count, tree_.nodes.size());
    // The decoded bytes before each block, so that a piece of many blocks costs
    // no more to check than one of a single block.
    Room room;
    DFTRACER_UTILS_TRY_VOID(
        make_room(room, (blocks_.count + 1) * sizeof(std::uint64_t)));
    dstd::Vector<std::uint64_t> decoded_before;
    decoded_before.reserve(blocks_.count + 1);
    decoded_before.push_back(0);
    for (std::uint32_t i = 0; i < blocks_.count; ++i) {
        const BlockRecord b = block(i);
        decoded_before.push_back(decoded_before.back() + b.decoded);
        if (b.offset > item_size || b.stored > item_size - b.offset ||
            b.decoded == 0 || b.decoded > MAX_BLOCK ||
            (b.codec == static_cast<std::uint32_t>(Codec::None) &&
             b.stored != b.decoded))
            return bad<"the directory: the block {} has a bad place or size">(
                i);
    }
    for (std::size_t p = 0; p < parts_.count; ++p) {
        for (std::uint32_t n = 0; n < tree_.nodes.size(); ++n) {
            const PieceRecord r = piece(p, n);
            bool ok = r.nulls <= r.values &&
                      r.values <= static_cast<std::uint64_t>(INT64_MAX);
            if (r.block_count == 0) {
                ok = ok && r.first_block == 0 && r.place == 0 && r.size == 0;
            } else {
                ok = ok && r.size != 0 && r.first_block < blocks_.count &&
                     r.block_count <= blocks_.count - r.first_block;
                const std::uint64_t decoded =
                    ok ? decoded_before[r.first_block + r.block_count] -
                             decoded_before[r.first_block]
                       : 0;
                ok = ok &&
                     (r.block_count == 1
                          ? r.place <= decoded && r.size <= decoded - r.place
                          : r.place == 0 && r.size == decoded);
            }
            if (ok && (tree_.nodes[n].flags & NODE_NEVER_NULL) != 0)
                ok = r.nulls == 0;
            if (!ok)
                return bad<
                    "the directory: the piece of the node {} in the part {} "
                    "has a bad place or size">(n, p);
        }
    }
    return {};
}

PieceRecord Directory::piece(std::size_t part, std::uint32_t node) const {
    const std::uint8_t* r = pieces_.at(part * tree_.nodes.size() + node);
    return {dstd::read_u64_le(r),      dstd::read_u64_le(r + 8),
            dstd::read_u16_le(r + 16), dstd::read_u32_le(r + 20),
            dstd::read_u32_le(r + 24), dstd::read_u32_le(r + 28),
            dstd::read_u64_le(r + 32)};
}

BlockRecord Directory::block(std::uint32_t index) const {
    const std::uint8_t* r = blocks_.at(index);
    return {dstd::read_u64_le(r), dstd::read_u32_le(r + 8),
            dstd::read_u32_le(r + 12), dstd::read_u32_le(r + 16),
            dstd::read_u32_le(r + 20)};
}

dstd::Result<dstd::Vector<StatisticRecord>> Directory::statistics() const {
    Room room;
    DFTRACER_UTILS_TRY_VOID(
        make_room(room, statistics_.count * sizeof(StatisticRecord) +
                            NumberSet::bytes(pieces_.count)));
    dstd::Vector<StatisticRecord> out;
    out.reserve(statistics_.count);
    NumberSet seen(pieces_.count);
    for (std::size_t i = 0; i < statistics_.count; ++i) {
        const std::uint8_t* r = statistics_.at(i);
        const std::uint64_t piece = dstd::read_u64_le(r);
        const std::uint32_t form = dstd::read_u32_le(r + 8);
        if (piece >= pieces_.count)
            return bad<"the statistics name the piece {}">(piece);
        if (!seen.insert(piece))
            return bad<"the piece {} has its statistics twice">(piece);
        if (form < 1 || form > 3) continue;
        out.push_back({piece, static_cast<StatisticForm>(form),
                       dstd::read_u64_le(r + 16), dstd::read_u64_le(r + 24)});
    }
    return out;
}

dstd::Result<dstd::Vector<FilterGroup>> Directory::filter_groups() const {
    Room room;
    DFTRACER_UTILS_TRY_VOID(
        make_room(room, filters_.count * sizeof(FilterGroup) +
                            NumberSet::bytes(pieces_.count)));
    dstd::Vector<FilterGroup> out;
    out.reserve(filters_.count);
    const std::size_t head = filters_.count * filters_.stride;
    const std::size_t numbers = filters_.bytes - head;
    NumberSet seen(pieces_.count);
    for (std::size_t i = 0; i < filters_.count; ++i) {
        const std::uint8_t* r = filters_.at(i);
        FilterGroup g{dstd::read_u32_le(r),      dstd::read_u32_le(r + 4),
                      dstd::read_u32_le(r + 8),  dstd::read_u32_le(r + 12),
                      dstd::read_u64_le(r + 16), dstd::read_u64_le(r + 24)};
        const std::uint64_t bytes =
            dstd::bits::mul_sat<std::uint64_t>(g.row_bytes(), g.block_count);
        if (g.node >= tree_.nodes.size() || g.block_count == 0 ||
            g.block_count > MAX_FILTER_BLOCKS || g.part_count == 0 ||
            g.part_count > MAX_GROUP_PARTS || g.offset > item_size_ ||
            bytes > item_size_ - g.offset || g.first_part % 4 != 0 ||
            g.first_part > numbers ||
            std::uint64_t{g.part_count} * 4 > numbers - g.first_part)
            return bad<"the filter group {} has a bad place or size">(i);
        g.first_part /= 4;
        std::uint32_t before = 0;
        for (std::uint32_t k = 0; k < g.part_count; ++k) {
            const std::uint32_t part = group_part(g, k);
            if (part >= part_count() || (k != 0 && part <= before) ||
                !seen.insert(std::uint64_t{part} * tree_.nodes.size() + g.node))
                return bad<"the filter group {} has a bad part">(i);
            before = part;
        }
        out.push_back(g);
    }
    return out;
}

std::uint32_t Directory::group_part(const FilterGroup& group,
                                    std::uint32_t i) const {
    return dstd::read_u32_le(filters_.at(filters_.count) +
                             (group.first_part + i) * 4);
}

void DirectoryBuilder::add_node(const Field& field, bool is_index) {
    const NodeRecord record = record_of(field, is_index);
    const auto place = [&](dstd::StringView s) {
        const auto at = static_cast<std::uint32_t>(text.size());
        text.insert(text.end(), s.begin(), s.end());
        return at;
    };
    const std::uint32_t name_at = place(record.name);
    const std::uint32_t zone_at = record.zone.empty() ? 0 : place(record.zone);
    dstd::append_u16_le(nodes, record.type);
    dstd::append_u16_le(nodes, record.flags);
    dstd::append_u32_le(nodes, record.child_count);
    dstd::append_u32_le(nodes, name_at);
    dstd::append_u32_le(nodes, static_cast<std::uint32_t>(record.name.size()));
    dstd::append_u32_le(nodes, static_cast<std::uint32_t>(record.size));
    dstd::append_u32_le(nodes, static_cast<std::uint32_t>(record.scale));
    dstd::append_u32_le(nodes, record.unit);
    dstd::append_u32_le(nodes, zone_at);
    dstd::append_u32_le(nodes, static_cast<std::uint32_t>(record.zone.size()));
    dstd::append_u32_le(nodes, 0);
    for (const Field& below : field.type.fields) add_node(below, false);
}

void DirectoryBuilder::mark(std::size_t node, std::uint16_t flag) {
    std::uint8_t* flags = nodes.data() + node * NODE_BYTES + 2;
    dstd::write_u16_le(
        flags, static_cast<std::uint16_t>(dstd::read_u16_le(flags) | flag));
}

std::uint64_t DirectoryBuilder::encoded_size() const {
    return DIRECTORY_HEAD_BYTES + 7 * SECTION_HEAD_BYTES + 16 + text.size() +
           nodes.size() + parts.size() * PART_BYTES +
           blocks.size() * BLOCK_BYTES + pieces.size() * PIECE_BYTES +
           statistics.size() * STATISTIC_BYTES + groups.size() * GROUP_BYTES +
           group_parts.size() * 4;
}

dstd::Vector<std::uint8_t> DirectoryBuilder::encode() const {
    dstd::Vector<std::uint8_t> out;
    const bool has_statistics = !statistics.empty();
    const bool has_groups = !groups.empty();
    out.reserve(static_cast<std::size_t>(encoded_size()));
    dstd::append_u32_le(
        out, 5U + (has_statistics ? 1U : 0U) + (has_groups ? 1U : 0U));
    dstd::append_u32_le(out, 0);
    const auto head = [&](SectionTag tag, std::size_t stride, std::size_t count,
                          std::size_t bytes) {
        dstd::append_u32_le(out, static_cast<std::uint32_t>(tag));
        dstd::append_u32_le(out,
                            tag <= SectionTag::Pieces ? SECTION_REQUIRED : 0);
        dstd::append_u32_le(out, static_cast<std::uint32_t>(stride));
        dstd::append_u32_le(out, 0);
        dstd::append_u64_le(out, count);
        dstd::append_u64_le(out, bytes);
    };
    const auto pad = [&] {
        out.resize(dstd::bits::align_up(out.size(), std::size_t{8}));
    };
    head(SectionTag::Text, 1, text.size(), text.size());
    out.insert(out.end(), text.begin(), text.end());
    pad();
    head(SectionTag::Nodes, NODE_BYTES, node_count(), nodes.size());
    out.insert(out.end(), nodes.begin(), nodes.end());
    head(SectionTag::Parts, PART_BYTES, parts.size(),
         parts.size() * PART_BYTES);
    for (const std::uint64_t rows : parts) dstd::append_u64_le(out, rows);
    head(SectionTag::Blocks, BLOCK_BYTES, blocks.size(),
         blocks.size() * BLOCK_BYTES);
    for (const BlockRecord& b : blocks) {
        dstd::append_u64_le(out, b.offset);
        dstd::append_u32_le(out, b.stored);
        dstd::append_u32_le(out, b.decoded);
        dstd::append_u32_le(out, b.crc);
        dstd::append_u32_le(out, b.codec);
    }
    head(SectionTag::Pieces, PIECE_BYTES, pieces.size(),
         pieces.size() * PIECE_BYTES);
    for (const PieceRecord& p : pieces) {
        dstd::append_u64_le(out, p.values);
        dstd::append_u64_le(out, p.nulls);
        dstd::append_u16_le(out, p.encoding);
        dstd::append_u16_le(out, 0);
        dstd::append_u32_le(out, p.first_block);
        dstd::append_u32_le(out, p.block_count);
        dstd::append_u32_le(out, p.place);
        dstd::append_u64_le(out, p.size);
    }
    if (has_statistics) {
        head(SectionTag::Statistics, STATISTIC_BYTES, statistics.size(),
             statistics.size() * STATISTIC_BYTES);
        for (const StatisticRecord& s : statistics) {
            dstd::append_u64_le(out, s.piece);
            dstd::append_u32_le(out, static_cast<std::uint32_t>(s.form));
            dstd::append_u32_le(out, 0);
            dstd::append_u64_le(out, s.min);
            dstd::append_u64_le(out, s.max);
        }
    }
    if (has_groups) {
        head(SectionTag::Filters, GROUP_BYTES, groups.size(),
             groups.size() * GROUP_BYTES + group_parts.size() * 4);
        for (const FilterGroup& g : groups) {
            dstd::append_u32_le(out, g.node);
            dstd::append_u32_le(out, g.hash_version);
            dstd::append_u32_le(out, g.block_count);
            dstd::append_u32_le(out, g.part_count);
            dstd::append_u64_le(out, g.offset);
            dstd::append_u64_le(out, g.first_part * 4);
        }
        for (const std::uint32_t part : group_parts)
            dstd::append_u32_le(out, part);
        pad();
    }
    return out;
}

}  // namespace dftracer::utils::artifact::detail
