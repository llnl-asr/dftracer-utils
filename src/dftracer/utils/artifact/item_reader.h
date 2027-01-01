// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_ITEM_READER_H
#define DFTRACER_UTILS_ARTIFACT_ITEM_READER_H

#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/piece_decoder.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <cstddef>
#include <cstdint>

/// The reads of single items, for a scan and for a check of the whole file.
namespace dftracer::utils::artifact::detail {

/// The bytes of @p entry of @p file, which is no table and has a `content`,
/// checked and decoded.
dstd::Result<dstd::Vector<std::uint8_t>> read_content(const dstd::File& file,
                                                      const Entry& entry);

/// Where the item of a table, or of one partition of it, lies.
struct TablePlace {
    dstd::SharedPtr<const dstd::File> file;
    /// Of the item in the file.
    std::uint64_t base = 0;
    std::uint64_t size = 0;
    Extent directory;
};

struct Table {
    dstd::SharedPtr<const dstd::File> file;
    /// As in @ref TablePlace.
    std::uint64_t base = 0;
    Directory directory;
};

/// Reads the directory of the table @p name at @p place.
dstd::Result<Table> open_table(TablePlace place, dstd::StringView name);

/// A Parse error unless @p directory has the rows and columns that @p entry
/// tells of a whole table.
dstd::Result<void> check_counts(const Entry& entry, const Directory& directory);

/// A table with partitions, as the list has it.
struct PartitionSet {
    dstd::SharedPtr<const dstd::File> file;
    dstd::String name;
    /// The folder of the artifact, which holds those of the part files.
    dstd::Path beside;
    PartitionedTable list;
    /// Of `list.schema`.
    NodeTree tree;
    /// The bytes of the names and zones in it.
    std::uint64_t text_bytes = 0;
    /// The rows before each partition.
    dstd::Vector<std::uint64_t> first_rows;
    /// Of all of them.
    Room room;
};

dstd::Result<dstd::SharedPtr<const PartitionSet>> partition_set(
    dstd::SharedPtr<const dstd::File> file, dstd::PathView beside,
    const Entry& entry);

/// An error with the first partitions that @p item misses, if it tells how many
/// make the whole table.
dstd::Result<void> check_complete(const Item& item,
                                  dstd::Span<const Partition> partitions);

/// Finds the partition at @p index of the list, and opens its part file.
dstd::Result<TablePlace> find_partition(const PartitionSet& set,
                                        std::size_t index);

/// As @ref check_counts, for the partition at @p index.
dstd::Result<void> check_counts(const PartitionSet& set, std::size_t index,
                                const Directory& directory);

/// Whether the column @p column, a place among the columns of both, has the
/// type that the table has. False when it has another one and only nulls, which
/// is no matter, and a Parse error for another name or values of another type.
dstd::Result<bool> has_table_type(const PartitionSet& set, std::size_t index,
                                  const Directory& directory,
                                  std::size_t column);

/// About what a table takes while it is opened: its directory as it is stored
/// and decoded, and the records made of it. @p nodes and @p text_bytes are
/// those of the schema and @p rows those of the table.
std::uint64_t open_bytes(std::uint64_t stored, std::uint64_t decoded,
                         std::uint64_t nodes, std::uint64_t text_bytes,
                         std::uint64_t rows);
/// Of the partition at @p index.
std::uint64_t open_bytes(const PartitionSet& set, std::size_t index);

/// The blocks of @p part that hold the columns @p roots, each once.
dstd::Vector<std::uint32_t> blocks_of(const Directory& directory,
                                      std::uint32_t part,
                                      dstd::Span<const std::uint32_t> roots);

/// Adds what a read of @p blocks brings.
void add_ranges(const Directory& directory,
                dstd::Span<const std::uint32_t> blocks,
                dstd::Vector<ByteRange>& out);

/// The memory for the decoded @p blocks of the part and the columns @p roots
/// made of them.
std::uint64_t decoded_bytes(const Directory& directory, std::uint32_t part,
                            dstd::Span<const std::uint32_t> roots,
                            dstd::Span<const std::uint32_t> blocks);

/// The decoded blocks of one part. The directory and the reads outlive it.
class PartBlocks {
   public:
    PartBlocks(const Directory& directory, const RangeReads& reads)
        : directory_(directory), reads_(reads) {}

    /// The column @p root of @p part. An error of its blocks names it.
    dstd::Result<dataframe::Series> column(std::uint32_t part,
                                           std::uint32_t root);

   private:
    dstd::Result<PieceBytes> piece(std::uint32_t part, std::uint32_t node);
    /// Lets the large blocks go, when the column made from them is done.
    void end_column();

    const Directory& directory_;
    const RangeReads& reads_;
    dstd::HashMap<std::uint32_t, memory::BufferView> held_;
    dstd::Vector<memory::BufferView> whole_;
};

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_ITEM_READER_H
