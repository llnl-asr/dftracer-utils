// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/item_reader.h>
#include <dftracer/utils/artifact/part_file.h>
#include <dftracer/utils/artifact/table_writer.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/try_reserve.h>

#include <algorithm>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::Series;

namespace {

/// A block that columns share is small, so it is kept for the whole part.
constexpr std::uint64_t KEPT_BLOCK = std::uint64_t{1} << 20;

bool has_only_nulls(const Directory& directory, std::uint32_t root) {
    for (std::size_t p = 0; p < directory.part_count(); ++p) {
        const PieceRecord r = directory.piece(p, root);
        if (r.nulls != r.values) return false;
    }
    return true;
}

}  // namespace

dstd::Result<dstd::Vector<std::uint8_t>> read_content(const dstd::File& file,
                                                      const Entry& entry) {
    const Extent& extent = *entry.content;
    const dstd::StringView name = entry.item.name;
    DFTRACER_UTILS_TRY(memory::BufferView stored,
                       room_for(extent.stored, name));
    const dstd::Span<std::uint8_t> stored_bytes(dataframe::writable(stored),
                                                extent.stored);
    DFTRACER_UTILS_TRY_VOID(read_exact(file, entry.offset, stored_bytes));
    DFTRACER_UTILS_TRY_VOID(check_room(extent.decoded, name));
    dstd::Vector<std::uint8_t> out;
    DFTRACER_UTILS_TRY_VOID(
        dstd::try_reserve(out, static_cast<std::size_t>(extent.decoded)));
    out.resize(static_cast<std::size_t>(extent.decoded));
    DFTRACER_UTILS_TRY_VOID(
        unpack(extent, dstd::ByteView(stored_bytes.data(), stored_bytes.size()),
               out, name));
    return out;
}

dstd::Result<Table> open_table(TablePlace place, dstd::StringView name) {
    const Extent& extent = place.directory;
    if (extent.decoded > MAX_DIRECTORY)
        return common::make_error<
            "the directory of the table '{}' is larger than its limit">(
            ErrorCode::Parse, name);
    DFTRACER_UTILS_TRY(memory::BufferView stored,
                       room_for(extent.stored, "the directory"));
    const dstd::Span<std::uint8_t> bytes(
        dataframe::writable(stored), static_cast<std::size_t>(extent.stored));
    DFTRACER_UTILS_TRY_VOID(
        read_exact(*place.file, place.base + extent.offset, bytes));
    DFTRACER_UTILS_TRY(memory::BufferView decoded,
                       room_for(extent.decoded, "the directory"));
    const auto decoded_size = static_cast<std::size_t>(extent.decoded);
    DFTRACER_UTILS_TRY_VOID(
        unpack(extent, dstd::ByteView(bytes.data(), bytes.size()),
               {dataframe::writable(decoded), decoded_size}, "the directory"));
    Table table;
    DFTRACER_UTILS_TRY(
        table.directory,
        Directory::parse(std::move(decoded), decoded_size, place.size));
    table.file = std::move(place.file);
    table.base = place.base;
    return table;
}

dstd::Result<void> check_counts(const Entry& entry,
                                const Directory& directory) {
    if (directory.rows() == entry.item.rows &&
        directory.roots().size() == entry.item.columns)
        return {};
    return common::make_error<
        "the table '{}' has not the rows and columns of the list">(
        ErrorCode::Parse, entry.item.name);
}

dstd::Result<void> check_counts(const PartitionSet& set, std::size_t index,
                                const Directory& directory) {
    const Partition& partition = set.list.partitions[index];
    if (directory.rows() == partition.rows &&
        directory.roots().size() == set.tree.roots.size())
        return {};
    return common::make_error<
        "the partition {} of the table '{}' has not the rows and columns of "
        "the list">(ErrorCode::Parse, partition.number, set.name);
}

dstd::Result<bool> has_table_type(const PartitionSet& set, std::size_t index,
                                  const Directory& directory,
                                  std::size_t column) {
    const NodeTree& own = directory.tree();
    const std::uint32_t root = own.roots[column];
    const std::uint32_t declared = set.tree.roots[column];
    const dstd::StringView name = set.tree.nodes[declared].name;
    if (own.nodes[root].name == name) {
        if (is_same_type(set.tree, declared, own, root)) return true;
        if (has_only_nulls(directory, root)) return false;
    }
    return common::make_error<
        "the partition {} of the table '{}' has not the column '{}' of the "
        "list">(ErrorCode::Parse, set.list.partitions[index].number, set.name,
                name);
}

dstd::Result<void> check_complete(const Item& item,
                                  dstd::Span<const Partition> partitions) {
    if (!item.num_partitions || partitions.size() == *item.num_partitions)
        return {};
    constexpr std::size_t MOST_NAMED = 10;
    const std::uint64_t missing = *item.num_partitions - partitions.size();
    dstd::String names;
    std::uint64_t named = 0;
    std::size_t next = 0;
    for (std::uint64_t n = 0;
         named < std::min<std::uint64_t>(missing, MOST_NAMED); ++n) {
        if (next < partitions.size() && partitions[next].number == n) {
            ++next;
            continue;
        }
        dstd::fmt_append<"{}{}">(names, named == 0 ? "" : ", ", n);
        ++named;
    }
    return common::make_error<
        "the table '{}' misses {} of its {} partitions: {}{}">(
        ErrorCode::NotFound, item.name, missing, *item.num_partitions, names,
        missing > named ? ", ..." : "");
}

dstd::Result<dstd::SharedPtr<const PartitionSet>> partition_set(
    dstd::SharedPtr<const dstd::File> file, dstd::PathView beside,
    const Entry& entry) {
    auto set = dstd::make_shared<PartitionSet>();
    set->file = std::move(file);
    set->name = entry.item.name;
    set->beside = dstd::Path(beside);
    for (const ListNode& node : entry.table->schema)
        set->text_bytes += node.name.size() + node.zone.size();
    DFTRACER_UTILS_TRY_VOID(set->room.need(
        set->name.size() + table_size(*entry.table) +
            Directory::parsed_bytes(entry.table->schema.size(), set->text_bytes,
                                    entry.table->partitions.size()),
        "the partitions of a table"));
    set->list = *entry.table;
    DFTRACER_UTILS_TRY(set->tree, tree_of(set->list.schema));
    std::uint64_t rows = 0;
    for (const Partition& p : set->list.partitions) {
        set->first_rows.push_back(rows);
        rows += p.rows;
    }
    return dstd::SharedPtr<const PartitionSet>(std::move(set));
}

dstd::Result<TablePlace> find_partition(const PartitionSet& set,
                                        std::size_t index) {
    const Partition& partition = set.list.partitions[index];
    if (partition.file.empty())
        return TablePlace{set.file, partition.offset, partition.size,
                          partition.directory};
    DFTRACER_UTILS_TRY(OpenPart part,
                       open_part(set.beside, partition, set.name));
    return TablePlace{dstd::make_shared<const dstd::File>(std::move(part.file)),
                      part.entry.offset, part.entry.item.size,
                      *part.entry.content};
}

std::uint64_t open_bytes(std::uint64_t stored, std::uint64_t decoded,
                         std::uint64_t nodes, std::uint64_t text_bytes,
                         std::uint64_t rows) {
    decoded = std::min(MAX_DIRECTORY, decoded);
    // The stored form is never the larger one.
    stored = std::min(decoded, stored);
    const std::uint64_t parts =
        std::min(rows, decoded / (PART_BYTES + nodes * PIECE_BYTES));
    return stored + decoded + Directory::parsed_bytes(nodes, text_bytes, parts);
}

std::uint64_t open_bytes(const PartitionSet& set, std::size_t index) {
    const Partition& p = set.list.partitions[index];
    const bool is_inside = p.file.empty();
    const std::uint64_t decoded =
        is_inside ? p.directory.decoded : p.directory_size;
    return open_bytes(is_inside ? p.directory.stored : decoded, decoded,
                      set.tree.nodes.size(), set.text_bytes, p.rows);
}

dstd::Vector<std::uint32_t> blocks_of(const Directory& directory,
                                      std::uint32_t part,
                                      dstd::Span<const std::uint32_t> roots) {
    struct Run {
        std::uint32_t first;
        std::uint32_t end;
    };
    dstd::Vector<Run> runs;
    for (const std::uint32_t root : roots) {
        for (std::uint32_t n = root; n < directory.nodes()[root].end; ++n) {
            const PieceRecord r = directory.piece(part, n);
            if (r.block_count > 0)
                runs.push_back({r.first_block, r.first_block + r.block_count});
        }
    }
    std::sort(runs.begin(), runs.end(),
              [](const Run& a, const Run& b) { return a.first < b.first; });
    dstd::Vector<std::uint32_t> out;
    std::uint32_t next = 0;
    // The runs of a damaged file can overlap a million times.
    for (const Run& run : runs) {
        for (next = std::max(next, run.first); next < run.end; ++next)
            out.push_back(next);
    }
    return out;
}

void add_ranges(const Directory& directory,
                dstd::Span<const std::uint32_t> blocks,
                dstd::Vector<ByteRange>& out) {
    for (const std::uint32_t b : blocks) {
        const BlockRecord r = directory.block(b);
        out.push_back({r.offset, r.stored});
    }
}

std::uint64_t decoded_bytes(const Directory& directory, std::uint32_t part,
                            dstd::Span<const std::uint32_t> roots,
                            dstd::Span<const std::uint32_t> blocks) {
    std::uint64_t decoded = 0;
    for (const std::uint32_t b : blocks) decoded += directory.block(b).decoded;
    std::uint64_t columns = 0;
    bool has_dictionary = false;
    for (const std::uint32_t root : roots) {
        for (std::uint32_t n = root; n < directory.nodes()[root].end; ++n) {
            const PieceRecord r = directory.piece(part, n);
            has_dictionary |= r.encoding == static_cast<std::uint16_t>(
                                                PieceEncoding::Dictionary);
            columns = dstd::bits::add_sat(
                columns, memory_bytes(directory.nodes()[n].type, r));
        }
    }
    // The record of a dictionary does not tell the size of its cells. The
    // writer keeps all columns of a part below this limit.
    if (has_dictionary)
        columns = std::max(columns, TableWriter::PART_BYTES_LIMIT);
    return dstd::bits::add_sat(decoded, columns);
}

dstd::Result<Series> PartBlocks::column(std::uint32_t part,
                                        std::uint32_t root) {
    dstd::Vector<PieceBytes> pieces;
    for (std::uint32_t n = root; n < directory_.nodes()[root].end; ++n) {
        dstd::Result<PieceBytes> one = piece(part, n);
        if (!one)
            return common::make_error<"the column '{}': {}">(
                one.error().condition(), directory_.nodes()[root].name,
                one.error().message());
        pieces.push_back(*one);
    }
    DFTRACER_UTILS_TRY(Series column,
                       decode_column(directory_.nodes(), root, pieces));
    end_column();
    return column;
}

dstd::Result<PieceBytes> PartBlocks::piece(std::uint32_t part,
                                           std::uint32_t node) {
    PieceBytes out{directory_.piece(part, node), {}};
    const PieceRecord& r = out.record;
    if (r.block_count == 0) return out;
    const auto held = held_.find(r.first_block);
    if (held != held_.end() && r.block_count == 1) {
        out.bytes = {held->second.data() + r.place,
                     static_cast<std::size_t>(r.size)};
        return out;
    }
    std::uint64_t decoded = 0;
    for (std::uint32_t b = 0; b < r.block_count; ++b)
        decoded += directory_.block(r.first_block + b).decoded;
    DFTRACER_UTILS_TRY(memory::BufferView bytes, room_for(decoded, "a block"));
    std::uint8_t* to = dataframe::writable(bytes);
    for (std::uint32_t b = 0; b < r.block_count; ++b) {
        const BlockRecord block = directory_.block(r.first_block + b);
        const Extent extent{block.offset, block.stored, block.decoded,
                            block.codec, block.crc};
        DFTRACER_UTILS_TRY_VOID(unpack(extent,
                                       reads_.at({block.offset, block.stored}),
                                       {to, block.decoded}, "a block"));
        to += block.decoded;
    }
    out.bytes = {bytes.data() + r.place, static_cast<std::size_t>(r.size)};
    // Only a piece of one block can share it.
    if (r.block_count == 1)
        held_.emplace(r.first_block, std::move(bytes));
    else
        whole_.push_back(std::move(bytes));
    return out;
}

void PartBlocks::end_column() {
    whole_.clear();
    for (auto it = held_.begin(); it != held_.end();)
        it = it->second.size() > KEPT_BLOCK ? held_.erase(it) : std::next(it);
}

}  // namespace dftracer::utils::artifact::detail
