// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_TABLE_WRITER_H
#define DFTRACER_UTILS_ARTIFACT_TABLE_WRITER_H

#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/item_list.h>
#include <dftracer/utils/artifact/piece_encoder.h>
#include <dftracer/utils/artifact/room.h>
#include <dftracer/utils/artifact/staging.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// What the list says about a table.
struct TableSummary {
    /// From the start of the item.
    Extent directory;
    std::uint64_t rows = 0;
    /// Every node in pre-order.
    dstd::Vector<ListNode> schema;
    std::uint64_t columns = 0;
};

/// Writes the bytes of one table item from the frames of @ref add, which it
/// cuts into parts of its own size. Holds a few parts for each thread, packs
/// them on all of them and writes them in order.
class TableWriter {
   public:
    static constexpr std::int64_t PART_ROWS = 16384;
    /// Decoded. A part with one row can pass it.
    static constexpr std::uint64_t PART_BYTES_LIMIT = std::uint64_t{4} << 20;

    /// The item starts at the position of @p out. @p declared, which can be
    /// empty, tells which columns are never null and what the elements of lists
    /// are called.
    TableWriter(Staging& out, dataframe::Schema declared,
                dstd::Span<const dstd::SharedString> index_names);

    /// Adds the @p rows rows of @p frame, which tells them itself when it has a
    /// column. Every frame has the columns and types of the first one.
    dstd::Result<void> add(const dataframe::DataFrame& frame,
                           std::int64_t rows);

    /// Writes what is left and the directory. At least one frame came before,
    /// which can have no rows.
    dstd::Result<TableSummary> finish();

   private:
    /// Rows of every column, FLAT.
    struct Chunk {
        dstd::Vector<dataframe::Series> columns;
        std::int64_t rows = 0;
        std::uint64_t bytes = 0;
    };
    /// The rows of one part as chunks in order.
    struct Part {
        dstd::Vector<Chunk> chunks;
        std::int64_t rows = 0;
        std::uint64_t bytes = 0;
    };
    struct PackedPart {
        dstd::Vector<PackedBlock> blocks;
        /// `first_block` counts from the first of `blocks`.
        dstd::Vector<PieceRecord> pieces;
        /// The packed bytes of each column, before pieces share blocks.
        dstd::Vector<std::uint64_t> column_bytes;
    };
    /// Rows of a frame that become one chunk.
    struct Cut {
        std::int64_t offset = 0;
        std::int64_t rows = 0;
        std::uint64_t bytes = 0;
    };
    struct PartFilter {
        std::uint32_t part = 0;
        dstd::Vector<std::uint8_t> blocks;
    };
    /// What a column has collected since its last filter groups.
    struct ColumnState {
        std::uint64_t packed_bytes = 0;
        dstd::Vector<PartFilter> filters;
        dstd::Vector<Bounds> bounds;
    };

    dstd::Result<void> start(const dataframe::DataFrame& frame);
    dstd::Result<void> check_frame(const dataframe::DataFrame& frame,
                                   std::int64_t rows) const;
    /// The next cuts of @p frame from row @p at on, as many as one round of
    /// packing takes. Moves @p at behind them.
    dstd::Vector<Cut> next_cuts(const dataframe::DataFrame& frame,
                                std::int64_t rows, std::int64_t& at) const;
    dstd::Result<void> take_chunk(Chunk chunk);
    void close_part();
    dstd::Result<void> write_parts();
    /// Encodes, packs and writes @p parts, all at once.
    dstd::Result<void> write_batch(dstd::Span<const Part> parts);
    /// Encodes the column @p c of @p part.
    dstd::Result<void> encode_chunks(const Part& part, std::size_t c,
                                     EncodedColumn& out) const;
    /// Moves the blocks out of @p columns.
    static PackedPart pack_part(dstd::Span<EncodedColumn> columns);
    dstd::Result<void> write_part(std::int64_t rows, PackedPart part,
                                  dstd::Span<EncodedColumn> columns);
    dstd::Result<void> write_filters();
    dstd::Result<void> write_group(std::uint32_t node,
                                   dstd::Span<const PartFilter* const> filters);
    std::uint64_t offset() const { return out_.position() - base_; }
    dstd::Vector<ListNode> list_schema() const;
    /// Makes room for @p count more records, counted before it is taken.
    template <class T>
    dstd::Result<void> grow(dstd::Vector<T>& records, std::size_t count);

    Staging& out_;
    std::uint64_t base_ = 0;
    dataframe::Schema declared_;
    dstd::Vector<dstd::SharedString> index_names_;
    bool is_started_ = false;
    dataframe::Schema schema_;
    /// The first node of each column.
    dstd::Vector<std::uint32_t> roots_;
    /// Whether a node was declared never null and has had no null.
    dstd::Vector<std::uint8_t> never_null_;
    /// Whether a column has had a value.
    dstd::Vector<std::uint8_t> has_values_;
    Room directory_room_;
    DirectoryBuilder directory_;
    std::uint64_t rows_ = 0;
    Part filling_;
    dstd::Vector<Part> ready_;
    std::uint64_t ready_bytes_ = 0;
    std::size_t max_ready_ = 1;
    dstd::Vector<ColumnState> states_;
    /// Of the filters in `states_`.
    Room filter_room_;
    std::uint64_t filter_bytes_ = 0;
    std::size_t filter_parts_ = 0;
};

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_TABLE_WRITER_H
