// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_DIRECTORY_H
#define DFTRACER_UTILS_ARTIFACT_DIRECTORY_H

#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// The TypeId of a type number, Unknown for one that this build does not know.
dataframe::TypeId type_of(std::uint16_t number);
std::uint16_t number_of(dataframe::TypeId type);

/// Whether the file can hold the parameters of @p type: the unit of a time, the
/// precision and scale of a decimal and a fixed size.
bool has_good_parameters(const dataframe::DataType& type);

/// Whether a piece of @p type can be written as deltas.
bool has_deltas(dataframe::TypeId type);

struct BlockRecord {
    /// From the start of the item.
    std::uint64_t offset = 0;
    std::uint32_t stored = 0;
    std::uint32_t decoded = 0;
    std::uint32_t crc = 0;
    std::uint32_t codec = 0;
};

struct PieceRecord {
    std::uint64_t values = 0;
    std::uint64_t nulls = 0;
    std::uint16_t encoding = 0;
    std::uint32_t first_block = 0;
    std::uint32_t block_count = 0;
    std::uint32_t place = 0;
    std::uint64_t size = 0;
};

struct StatisticRecord {
    std::uint64_t piece = 0;
    StatisticForm form = StatisticForm::Int64;
    /// The bits of an int64, a uint64 or a double, as `form` says.
    std::uint64_t min = 0;
    std::uint64_t max = 0;
};

/// The filters of some parts of one column, stored so that one read holds the
/// block of a value in the filter of each part.
struct FilterGroup {
    std::uint32_t node = 0;
    std::uint32_t hash_version = 0;
    /// The filter blocks of each part.
    std::uint32_t block_count = 0;
    std::uint32_t part_count = 0;
    std::uint64_t offset = 0;
    /// Of the first part number in the list of them, in numbers.
    std::uint64_t first_part = 0;

    std::uint64_t row_bytes() const {
        return std::uint64_t{part_count} * FILTER_BLOCK_BYTES + 4;
    }
};

/// A schema node as a file holds it, with the numbers of the format.
struct NodeRecord {
    dstd::StringView name;
    std::uint16_t type = 0;
    std::uint16_t flags = 0;
    std::uint32_t child_count = 0;
    /// The fixed size, or the precision of a decimal.
    std::int32_t size = 0;
    std::int32_t scale = 0;
    /// 0 for none, else one more than the TimeUnit.
    std::uint32_t unit = 0;
    dstd::StringView zone;
};

/// The record of @p field, which owns the texts. Not of the nodes below it.
NodeRecord record_of(const dataframe::Field& field, bool is_index);

struct Node {
    /// Unknown for a type number that this build does not know.
    dataframe::DataType type;
    dstd::StringView name;
    std::uint16_t type_number = 0;
    std::uint16_t flags = 0;
    std::uint32_t child_count = 0;
    /// One past the last node below this one.
    std::uint32_t end = 0;
};

/// The columns of a table as nodes in pre-order.
struct NodeTree {
    dstd::Vector<Node> nodes;
    /// The nodes that are columns, in order.
    dstd::Vector<std::uint32_t> roots;
    dataframe::Schema schema;

    /// Adds the next node. The texts of @p record must outlive this.
    dstd::Result<void> add(const NodeRecord& record);
    /// Finds the ends, the roots and the schema when all nodes are there.
    dstd::Result<void> finish();

   private:
    dstd::Result<dataframe::Field> field_of(std::uint32_t index) const;
};

/// Whether the column @p a of @p one has the type of the column @p b of
/// @p other, with the names of struct fields and not those of list elements.
bool is_same_type(const NodeTree& one, std::uint32_t a, const NodeTree& other,
                  std::uint32_t b);

/// The directory of a table, checked against section 5 of the format. It keeps
/// the decoded bytes and reads a record when it is asked for one.
class Directory {
   public:
    /// @p item_size is the size of the item that the offsets must stay in.
    static dstd::Result<Directory> parse(memory::BufferView bytes,
                                         std::size_t size,
                                         std::uint64_t item_size);

    const NodeTree& tree() const { return tree_; }
    /// Every node in pre-order.
    dstd::Span<const Node> nodes() const { return tree_.nodes; }
    /// The nodes that are columns, in order.
    dstd::Span<const std::uint32_t> roots() const { return tree_.roots; }

    /// The memory of the records and of what is made of them.
    std::uint64_t bytes() const {
        return bytes_.size() + parsed_bytes(tree_.nodes.size(), name_bytes_,
                                            first_rows_.size());
    }
    /// About the memory that @ref parse takes beside the records.
    /// @p name_bytes counts the name and the zone of each node, also when
    /// nodes share them.
    static std::uint64_t parsed_bytes(std::uint64_t node_count,
                                      std::uint64_t name_bytes,
                                      std::uint64_t part_count);

    std::size_t part_count() const { return first_rows_.size() - 1; }
    std::uint64_t rows() const { return first_rows_.back(); }
    std::uint64_t first_row(std::size_t part) const {
        return first_rows_[part];
    }
    std::uint64_t part_rows(std::size_t part) const {
        return first_rows_[part + 1] - first_rows_[part];
    }

    PieceRecord piece(std::size_t part, std::uint32_t node) const;
    BlockRecord block(std::uint32_t index) const;
    std::size_t block_count() const { return blocks_.count; }

    /// The statistics and the filter groups. They are read, and a bad one is
    /// an error, only for a file whose bounds are believed.
    dstd::Result<dstd::Vector<StatisticRecord>> statistics() const;
    dstd::Result<dstd::Vector<FilterGroup>> filter_groups() const;
    std::uint32_t group_part(const FilterGroup& group, std::uint32_t i) const;

   private:
    struct Section {
        const std::uint8_t* records = nullptr;
        std::size_t stride = 0;
        std::size_t count = 0;
        std::size_t bytes = 0;

        const std::uint8_t* at(std::size_t i) const {
            return records + i * stride;
        }
    };

    dstd::Result<void> read_sections(std::size_t size);
    /// Fills `name_bytes_` and checks that all names lie in the text.
    dstd::Result<void> count_names();
    dstd::Result<void> read_nodes();
    dstd::Result<void> check_records(std::uint64_t item_size) const;

    /// For what lies beside `bytes_`.
    Room room_;
    memory::BufferView bytes_;
    std::uint64_t item_size_ = 0;
    std::uint64_t name_bytes_ = 0;
    Section text_, node_records_, parts_, blocks_, pieces_, statistics_,
        filters_;
    NodeTree tree_;
    dstd::Vector<std::uint64_t> first_rows_;
};

/// Collects the records of a table and writes its directory.
struct DirectoryBuilder {
    dstd::Vector<std::uint8_t> text;
    dstd::Vector<std::uint8_t> nodes;
    dstd::Vector<std::uint64_t> parts;
    dstd::Vector<BlockRecord> blocks;
    dstd::Vector<PieceRecord> pieces;
    dstd::Vector<StatisticRecord> statistics;
    dstd::Vector<FilterGroup> groups;
    dstd::Vector<std::uint32_t> group_parts;

    /// Adds @p field and the nodes below it. A `never_null` flag is set later,
    /// by @ref mark, when the rows are known.
    void add_node(const dataframe::Field& field, bool is_index);
    std::size_t node_count() const { return nodes.size() / NODE_BYTES; }
    void mark(std::size_t node, std::uint16_t flag);

    /// The size of what @ref encode gives, or a little more.
    std::uint64_t encoded_size() const;
    dstd::Vector<std::uint8_t> encode() const;
};

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_DIRECTORY_H
