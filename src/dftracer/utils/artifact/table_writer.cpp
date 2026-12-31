// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/table_writer.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/internal/child_range.h>
#include <dftracer/utils/dstd/hash/value_hash.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/utf8.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/store/crc.h>

#include <algorithm>
#include <bit>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::DataFrame;
using dataframe::Field;
using dataframe::Series;
using dataframe::TypeId;

namespace {

/// The decoded size of a block that small pieces share.
constexpr std::size_t SHARED_BLOCK = 64 * 1024;
/// A group row of this many parts has 32 KiB, and more parts would make the
/// writer hold their filters for longer.
constexpr std::size_t GROUP_PARTS = 1024;
constexpr std::uint64_t HELD_FILTER_BYTES = std::uint64_t{64} << 20;
/// The filters of a column take at most this share of its packed bytes.
constexpr std::uint64_t FILTER_SHARE = 5;
/// A value that lies in the bounds of so few parts needs no filter.
constexpr double SEPARATE_PARTS = 2.0;
/// Memory for each decoded byte of a part while it is packed.
constexpr std::uint64_t PACK_FACTOR = 4;
/// The part of it that the encoded and the packed form take.
constexpr std::uint64_t PACKED_FACTOR = 2;

void collect_never_null(const Field& field, dstd::Vector<std::uint8_t>& out) {
    out.push_back(field.nullable ? 0 : 1);
    for (const Field& below : field.type.fields) collect_never_null(below, out);
}

/// Takes from @p declared what the rows do not tell: which nodes are never
/// null, and the name of the element of a list.
void adopt_declared(Field& field, const Field& declared) {
    if (field.type.id != declared.type.id ||
        field.type.fields.size() != declared.type.fields.size())
        return;
    field.nullable = declared.nullable;
    for (std::size_t i = 0; i < field.type.fields.size(); ++i) {
        if (field.type.id != TypeId::Struct)
            field.type.fields[i].name = declared.type.fields[i].name;
        adopt_declared(field.type.fields[i], declared.type.fields[i]);
    }
}

dstd::Result<void> check_types(const Field& field, std::size_t depth) {
    if (number_of(field.type.id) == 0)
        return common::make_error<"the column '{}' has no known type">(
            ErrorCode::InvalidArgument, field.name);
    if (!has_good_parameters(field.type))
        return common::make_error<
            "the column '{}' has a unit, a precision, a scale or a size that "
            "its type cannot have">(ErrorCode::InvalidArgument, field.name);
    // The list of items is JSON and has the schema of a table with partitions.
    const dstd::StringView zone = field.type.timezone();
    if (!dstd::is_utf8(field.name) || !dstd::is_utf8(zone))
        return common::make_error<
            "the column '{}' has a name or a timezone that is not UTF-8">(
            ErrorCode::InvalidArgument, field.name);
    if (zone.size() > MAX_ZONE)
        return common::make_error<
            "the timezone of the column '{}' has {} bytes and can have {}">(
            ErrorCode::InvalidArgument, field.name, zone.size(), MAX_ZONE);
    if (depth > MAX_DEPTH)
        return common::make_error<"the column '{}' is nested too deep">(
            ErrorCode::InvalidArgument, field.name);
    for (const Field& below : field.type.fields)
        DFTRACER_UTILS_TRY_VOID(check_types(below, depth + 1));
    return {};
}

struct FieldSize {
    std::size_t nodes = 0;
    std::size_t text = 0;
};

void add_size(const Field& field, FieldSize& to) {
    ++to.nodes;
    to.text += field.name.size() + field.type.timezone().size();
    for (const Field& below : field.type.fields) add_size(below, to);
}

/// How many parts the value of a part lies in, on average, as the bounds tell.
double parts_for_each_value(dstd::Span<const Bounds> bounds) {
    const auto less = [&](std::uint64_t a, std::uint64_t b) {
        if (bounds.front().form == StatisticForm::Int64)
            return std::bit_cast<std::int64_t>(a) <
                   std::bit_cast<std::int64_t>(b);
        return a < b;
    };
    dstd::Vector<std::uint64_t> lows;
    dstd::Vector<std::uint64_t> highs;
    for (const Bounds& b : bounds) {
        lows.push_back(b.min);
        highs.push_back(b.max);
    }
    std::sort(lows.begin(), lows.end(), less);
    std::sort(highs.begin(), highs.end(), less);
    std::uint64_t sum = 0;
    for (const Bounds& b : bounds) {
        const auto starts =
            std::upper_bound(lows.begin(), lows.end(), b.max, less) -
            lows.begin();
        const auto ended =
            std::lower_bound(highs.begin(), highs.end(), b.min, less) -
            highs.begin();
        sum += static_cast<std::uint64_t>(starts - ended);
    }
    return static_cast<double>(sum) / static_cast<double>(bounds.size());
}

/// Rows [@p offset, @p offset + @p count) of @p column as FLAT in @p out.
dstd::Result<void> cut_column(const Series& column, std::int64_t offset,
                              std::int64_t count, Series& out) {
    DFTRACER_UTILS_TRY(
        const Series rows,
        (dataframe::child_range<true, "the rows of a {} column cannot be read">(
            column.share(), offset, count)));
    DFTRACER_UTILS_TRY(out, flatten(rows));
    return {};
}

/// Runs `body(i)`, which gives a `Result<void>`, for each `i` below @p count on
/// all threads, and gives the error of the first `i` that has one.
template <class Body>
dstd::Result<void> for_each_parallel(std::size_t count, Body body) {
    dstd::Vector<dstd::Result<void>> done(count);
    auto run = default_runtime().parallel_for(
        static_cast<std::int64_t>(count), 1,
        [&](std::int64_t begin, std::int64_t end) {
            for (std::int64_t i = begin; i < end; ++i)
                done[static_cast<std::size_t>(i)] =
                    body(static_cast<std::size_t>(i));
        });
    dstd::Result<void> first = std::move(run);
    for (dstd::Result<void>& d : done) {
        if (first.has_value() && !d.has_value())
            first = std::move(d);
        else
            d.discard();
    }
    return first;
}

}  // namespace

TableWriter::TableWriter(Staging& out, dataframe::Schema declared,
                         dstd::Span<const dstd::SharedString> index_names)
    : out_(out),
      base_(out.position()),
      declared_(std::move(declared)),
      index_names_(index_names.begin(), index_names.end()) {
    const std::uint64_t held =
        common::compute_memory_budget() / (PART_BYTES_LIMIT * PACK_FACTOR);
    max_ready_ = std::clamp<std::size_t>(static_cast<std::size_t>(held), 1,
                                         2 * default_runtime_threads());
}

dstd::Result<void> TableWriter::start(const DataFrame& frame) {
    is_started_ = true;
    std::size_t next_index = 0;
    for (std::size_t c = 0; c < frame.columns.size(); ++c) {
        Field field{dstd::String(frame.names[c]), frame.columns[c].data_type(),
                    true};
        if (c < declared_.fields.size() &&
            declared_.fields[c].name == field.name)
            adopt_declared(field, declared_.fields[c]);
        DFTRACER_UTILS_TRY_VOID(check_types(field, 1));
        const bool is_index =
            next_index < index_names_.size() &&
            dstd::StringView(index_names_[next_index]) == field.name;
        if (is_index) ++next_index;
        FieldSize size;
        add_size(field, size);
        DFTRACER_UTILS_TRY_VOID(
            grow(directory_.nodes, size.nodes * NODE_BYTES));
        DFTRACER_UTILS_TRY_VOID(grow(directory_.text, size.text));
        // The schema here, the one for the list and the state of the column.
        DFTRACER_UTILS_TRY_VOID(directory_room_.need(
            size.nodes * (sizeof(Field) + sizeof(ListNode) + 1) +
                2 * size.text + sizeof(ColumnState) + sizeof(std::uint32_t) + 1,
            "the directory"));
        roots_.push_back(static_cast<std::uint32_t>(directory_.node_count()));
        directory_.add_node(field, is_index);
        collect_never_null(field, never_null_);
        schema_.fields.push_back(std::move(field));
    }
    if (next_index != index_names_.size())
        return common::make_error<
            "the columns of the index do not stand in the order of the index, "
            "which the file cannot keep">(ErrorCode::InvalidArgument);
    if (directory_.node_count() > MAX_NODES)
        return common::make_error<"the table has more than {} columns">(
            ErrorCode::InvalidArgument, MAX_NODES);
    states_.resize(roots_.size());
    has_values_.resize(roots_.size());
    return {};
}

dstd::Result<void> TableWriter::check_frame(const DataFrame& frame,
                                            std::int64_t rows) const {
    if (frame.names.size() != frame.columns.size())
        return common::make_error<"a table has {} columns and {} names">(
            ErrorCode::InvalidArgument, frame.columns.size(),
            frame.names.size());
    for (std::size_t c = 0; c < frame.columns.size(); ++c)
        if (!frame.columns[c].valid() || frame.columns[c].length() != rows)
            return common::make_error<
                "the column '{}' does not have a value for each row">(
                ErrorCode::InvalidArgument, frame.names[c]);
    if (!is_started_) return {};
    bool is_same = frame.columns.size() == schema_.fields.size();
    for (std::size_t c = 0; is_same && c < frame.columns.size(); ++c)
        is_same = dstd::StringView(frame.names[c]) == schema_.fields[c].name;
    if (!is_same)
        return common::make_error<"the table changes its columns">(
            ErrorCode::InvalidArgument);
    return {};
}

dstd::Vector<TableWriter::Cut> TableWriter::next_cuts(const DataFrame& frame,
                                                      std::int64_t rows,
                                                      std::int64_t& at) const {
    const auto bytes_of = [&](std::int64_t count) {
        std::uint64_t sum = 0;
        for (const Series& column : frame.columns)
            sum += plain_bytes(column, at, count);
        return sum;
    };
    dstd::Vector<Cut> cuts;
    std::uint64_t round_bytes = 0;
    // The part that is open when a cut is added to it.
    std::int64_t part_rows = filling_.rows;
    std::uint64_t part_bytes = filling_.bytes;
    while (at < rows && cuts.size() < max_ready_ &&
           round_bytes < max_ready_ * PART_BYTES_LIMIT) {
        std::int64_t count = std::min(PART_ROWS - part_rows, rows - at);
        std::uint64_t bytes = bytes_of(count);
        while (bytes > PART_BYTES_LIMIT && count > 1) {
            count /= 2;
            bytes = bytes_of(count);
        }
        if (part_bytes + bytes > PART_BYTES_LIMIT) part_rows = part_bytes = 0;
        part_rows = (part_rows + count) % PART_ROWS;
        part_bytes = part_rows == 0 ? 0 : part_bytes + bytes;
        cuts.push_back({at, count, bytes});
        round_bytes += bytes;
        at += count;
    }
    return cuts;
}

dstd::Result<void> TableWriter::add(const DataFrame& frame, std::int64_t rows) {
    DFTRACER_UTILS_TRY_VOID(check_frame(frame, rows));
    if (!is_started_) DFTRACER_UTILS_TRY_VOID(start(frame));
    const std::size_t width = frame.columns.size();
    for (std::int64_t at = 0; at < rows;) {
        const dstd::Vector<Cut> cuts = next_cuts(frame, rows, at);
        dstd::Vector<Chunk> chunks(cuts.size());
        for (std::size_t i = 0; i < cuts.size(); ++i) {
            chunks[i].columns.resize(width);
            chunks[i].rows = cuts[i].rows;
            chunks[i].bytes = cuts[i].bytes;
        }
        DFTRACER_UTILS_TRY_VOID(
            for_each_parallel(cuts.size() * width, [&](std::size_t i) {
                const Cut& cut = cuts[i / width];
                return cut_column(frame.columns[i % width], cut.offset,
                                  cut.rows,
                                  chunks[i / width].columns[i % width]);
            }));
        for (Chunk& chunk : chunks)
            DFTRACER_UTILS_TRY_VOID(take_chunk(std::move(chunk)));
    }
    return {};
}

dstd::Result<void> TableWriter::take_chunk(Chunk chunk) {
    if (filling_.rows + chunk.rows > PART_ROWS ||
        filling_.bytes + chunk.bytes > PART_BYTES_LIMIT)
        close_part();
    filling_.rows += chunk.rows;
    filling_.bytes += chunk.bytes;
    filling_.chunks.push_back(std::move(chunk));
    if (filling_.rows == PART_ROWS) close_part();
    if (ready_.size() >= max_ready_ ||
        ready_bytes_ >= max_ready_ * PART_BYTES_LIMIT)
        return write_parts();
    return {};
}

void TableWriter::close_part() {
    if (filling_.rows == 0) return;
    ready_bytes_ += filling_.bytes;
    ready_.push_back(std::move(filling_));
    filling_ = Part{};
}

dstd::Result<void> TableWriter::write_parts() {
    dstd::Vector<Part> parts = std::move(ready_);
    ready_.clear();
    const std::uint64_t bytes = std::exchange(ready_bytes_, 0);
    Room room;
    if (room.try_count(PACKED_FACTOR * bytes)) return write_batch(parts);
    for (Part& part : parts) {
        DFTRACER_UTILS_TRY_VOID(
            room.need(PACKED_FACTOR * part.bytes, "a part of a table"));
        DFTRACER_UTILS_TRY_VOID(write_batch({&part, 1}));
        room.give_back(PACKED_FACTOR * part.bytes);
        part = Part{};
    }
    return {};
}

dstd::Result<void> TableWriter::write_batch(dstd::Span<const Part> parts) {
    const std::size_t width = schema_.fields.size();
    dstd::Vector<EncodedColumn> encoded(parts.size() * width);
    DFTRACER_UTILS_TRY_VOID(
        for_each_parallel(encoded.size(), [&](std::size_t i) {
            return encode_chunks(parts[i / width], i % width, encoded[i]);
        }));
    dstd::Vector<PackedPart> packed(parts.size());
    DFTRACER_UTILS_TRY_VOID(for_each_parallel(parts.size(), [&](std::size_t p) {
        packed[p] = pack_part({encoded.data() + p * width, width});
        return dstd::Result<void>{};
    }));
    for (std::size_t p = 0; p < parts.size(); ++p)
        DFTRACER_UTILS_TRY_VOID(
            write_part(parts[p].rows, std::move(packed[p]),
                       {encoded.data() + p * width, width}));
    return {};
}

dstd::Result<void> TableWriter::encode_chunks(const Part& part, std::size_t c,
                                              EncodedColumn& out) const {
    const Field& field = schema_.fields[c];
    if (part.chunks.size() == 1) {
        DFTRACER_UTILS_TRY(out,
                           encode_column(field, part.chunks[0].columns[c]));
        return {};
    }
    dstd::Vector<const Series*> rows;
    for (const Chunk& chunk : part.chunks) rows.push_back(&chunk.columns[c]);
    DFTRACER_UTILS_TRY(const Series joined, dataframe::concat_columns(rows));
    DFTRACER_UTILS_TRY(const Series flat, flatten(joined));
    DFTRACER_UTILS_TRY(out, encode_column(field, flat));
    return {};
}

TableWriter::PackedPart TableWriter::pack_part(
    dstd::Span<EncodedColumn> columns) {
    PackedPart out;
    dstd::Vector<EncodedPiece*> sources;
    for (EncodedColumn& column : columns) {
        out.column_bytes.push_back(0);
        for (EncodedPiece& piece : column.pieces) {
            out.column_bytes.back() += piece.stored_bytes();
            out.pieces.push_back({piece.values, piece.nulls,
                                  static_cast<std::uint16_t>(piece.encoding), 0,
                                  0, 0, piece.size});
            sources.push_back(&piece);
        }
    }
    dstd::Vector<std::size_t> shared;
    dstd::Vector<std::uint8_t> joined;
    const auto alone = [&](std::size_t i) {
        out.pieces[i].first_block =
            static_cast<std::uint32_t>(out.blocks.size());
        out.pieces[i].block_count =
            static_cast<std::uint32_t>(sources[i]->blocks.size());
        for (PackedBlock& b : sources[i]->blocks)
            out.blocks.push_back(std::move(b));
    };
    const auto close = [&] {
        std::uint64_t apart = 0;
        for (const std::size_t i : shared)
            apart += sources[i]->stored_bytes() + BLOCK_BYTES;
        PackedBlock block;
        if (shared.size() > 1) block = pack_block(dstd::ByteView(joined));
        if (shared.size() > 1 && block.stored.size() + BLOCK_BYTES < apart) {
            std::uint32_t place = 0;
            for (const std::size_t i : shared) {
                out.pieces[i].first_block =
                    static_cast<std::uint32_t>(out.blocks.size());
                out.pieces[i].block_count = 1;
                out.pieces[i].place = place;
                place += static_cast<std::uint32_t>(sources[i]->size);
            }
            out.blocks.push_back(std::move(block));
        } else {
            for (const std::size_t i : shared) alone(i);
        }
        shared.clear();
        joined.clear();
    };
    for (std::size_t i = 0; i < sources.size(); ++i) {
        const EncodedPiece& piece = *sources[i];
        if (piece.size == 0) continue;
        if (piece.size >= SMALL_PIECE) {
            alone(i);
            continue;
        }
        if (joined.size() + piece.size > SHARED_BLOCK) close();
        shared.push_back(i);
        joined.insert(joined.end(), piece.small.begin(), piece.small.end());
    }
    close();
    return out;
}

dstd::Result<void> TableWriter::write_part(std::int64_t rows, PackedPart part,
                                           dstd::Span<EncodedColumn> columns) {
    std::size_t filter_bytes = 0;
    for (const EncodedColumn& column : columns)
        filter_bytes += column.filter.size();
    bool has_room = filter_room_.try_count(filter_bytes);
    if (!has_room) {
        DFTRACER_UTILS_TRY_VOID(write_filters());
        has_room = filter_room_.try_count(filter_bytes);
    }
    // Those of one part must fit, and they are written with it.
    if (!has_room)
        DFTRACER_UTILS_TRY_VOID(
            filter_room_.need(filter_bytes, "the value filters"));
    const std::size_t number = directory_.parts.size();
    const std::size_t first_block = directory_.blocks.size();
    const std::size_t first_piece = directory_.pieces.size();
    if (number >= MAX_PARTS || part.blocks.size() > MAX_BLOCKS - first_block ||
        (first_piece + part.pieces.size()) * PIECE_BYTES > MAX_DIRECTORY)
        return common::make_error<
            "the table is too large for one item: {} parts of {} columns">(
            ErrorCode::InvalidArgument, number + 1, columns.size());
    DFTRACER_UTILS_TRY_VOID(grow(directory_.blocks, part.blocks.size()));
    DFTRACER_UTILS_TRY_VOID(grow(directory_.pieces, part.pieces.size()));
    DFTRACER_UTILS_TRY_VOID(grow(directory_.statistics, columns.size()));
    DFTRACER_UTILS_TRY_VOID(grow(directory_.parts, 1));
    for (const PackedBlock& b : part.blocks) {
        directory_.blocks.push_back(
            {offset(), static_cast<std::uint32_t>(b.extent.stored),
             static_cast<std::uint32_t>(b.extent.decoded), b.extent.crc,
             b.extent.codec});
        DFTRACER_UTILS_TRY_VOID(out_.append(dstd::ByteView(b.stored)));
    }
    for (std::size_t n = 0; n < part.pieces.size(); ++n) {
        PieceRecord r = part.pieces[n];
        if (r.block_count != 0)
            r.first_block += static_cast<std::uint32_t>(first_block);
        if (r.nulls != 0) never_null_[n] = 0;
        directory_.pieces.push_back(r);
    }
    directory_.parts.push_back(static_cast<std::uint64_t>(rows));
    rows_ += static_cast<std::uint64_t>(rows);
    for (std::size_t c = 0; c < columns.size(); ++c) {
        EncodedColumn& column = columns[c];
        ColumnState& state = states_[c];
        state.packed_bytes += part.column_bytes[c];
        const PieceRecord& top = part.pieces[roots_[c]];
        if (top.nulls != top.values) has_values_[c] = 1;
        if (column.bounds) {
            directory_.statistics.push_back(
                {first_piece + roots_[c], column.bounds->form,
                 column.bounds->min, column.bounds->max});
        }
        if (column.filter.empty()) continue;
        if (column.bounds) {
            DFTRACER_UTILS_TRY_VOID(grow(state.bounds, 1));
            state.bounds.push_back(*column.bounds);
        }
        filter_bytes_ += column.filter.size();
        state.filters.push_back(
            {static_cast<std::uint32_t>(number), std::move(column.filter)});
    }
    ++filter_parts_;
    if (!has_room || filter_parts_ >= GROUP_PARTS ||
        filter_bytes_ >= HELD_FILTER_BYTES)
        return write_filters();
    return {};
}

template <class T>
dstd::Result<void> TableWriter::grow(dstd::Vector<T>& records,
                                     std::size_t count) {
    const std::size_t size = records.size() + count;
    if (size <= records.capacity()) return {};
    const std::size_t capacity = std::max(size, 2 * records.capacity());
    DFTRACER_UTILS_TRY_VOID(directory_room_.need(
        (capacity - records.capacity()) * sizeof(T), "the directory"));
    records.reserve(capacity);
    return {};
}

dstd::Result<void> TableWriter::write_filters() {
    for (std::size_t c = 0; c < states_.size(); ++c) {
        ColumnState& state = states_[c];
        const dstd::Vector<PartFilter> held = std::exchange(state.filters, {});
        const std::uint64_t packed_bytes = std::exchange(state.packed_bytes, 0);
        if (held.empty()) continue;
        const bool is_separate =
            !state.bounds.empty() &&
            parts_for_each_value(state.bounds) <= SEPARATE_PARTS;
        // A short budget closes groups of a part or two, whose own bounds do
        // not tell whether the bounds separate the parts.
        if (state.bounds.size() >= GROUP_PARTS) state.bounds.clear();
        // The parts of one block count, in the order of their numbers.
        dstd::Map<std::size_t, dstd::Vector<const PartFilter*>> groups;
        std::uint64_t bytes = 0;
        for (const PartFilter& f : held) {
            groups[f.blocks.size()].push_back(&f);
            bytes += f.blocks.size();
        }
        for (const auto& [size, filters] : groups)
            bytes += size / FILTER_BLOCK_BYTES * 4;
        if (bytes * FILTER_SHARE > packed_bytes || is_separate) continue;
        for (const auto& [size, filters] : groups)
            DFTRACER_UTILS_TRY_VOID(write_group(roots_[c], filters));
    }
    filter_room_.give_back(filter_room_.bytes());
    filter_bytes_ = 0;
    filter_parts_ = 0;
    return {};
}

dstd::Result<void> TableWriter::write_group(
    std::uint32_t node, dstd::Span<const PartFilter* const> filters) {
    FilterGroup group;
    group.node = node;
    group.hash_version = dstd::hash::VALUE_HASH_VERSION;
    group.block_count = static_cast<std::uint32_t>(
        filters.front()->blocks.size() / FILTER_BLOCK_BYTES);
    group.part_count = static_cast<std::uint32_t>(filters.size());
    group.offset = offset();
    group.first_part = directory_.group_parts.size();
    DFTRACER_UTILS_TRY_VOID(grow(directory_.groups, 1));
    DFTRACER_UTILS_TRY_VOID(grow(directory_.group_parts, filters.size()));
    for (const PartFilter* f : filters)
        directory_.group_parts.push_back(f->part);
    dstd::Vector<std::uint8_t> row;
    row.reserve(static_cast<std::size_t>(group.row_bytes()));
    for (std::uint32_t b = 0; b < group.block_count; ++b) {
        row.clear();
        for (const PartFilter* f : filters) {
            const std::uint8_t* block =
                f->blocks.data() + b * FILTER_BLOCK_BYTES;
            row.insert(row.end(), block, block + FILTER_BLOCK_BYTES);
        }
        dstd::append_u32_le(row,
                            store::engine::crc32(0, row.data(), row.size()));
        DFTRACER_UTILS_TRY_VOID(out_.append(dstd::ByteView(row)));
    }
    directory_.groups.push_back(group);
    return {};
}

dstd::Vector<ListNode> TableWriter::list_schema() const {
    dstd::Vector<ListNode> out;
    const auto add = [&](auto& self, const Field& field,
                         bool is_index) -> void {
        ListNode node = ListNode::of(record_of(field, is_index));
        if (never_null_[out.size()] != 0) node.flags |= NODE_NEVER_NULL;
        out.push_back(std::move(node));
        for (const Field& below : field.type.fields) self(self, below, false);
    };
    std::size_t next_index = 0;
    for (std::size_t c = 0; c < schema_.fields.size(); ++c) {
        const Field& field = schema_.fields[c];
        const bool is_index =
            next_index < index_names_.size() &&
            dstd::StringView(index_names_[next_index]) == field.name;
        if (is_index) ++next_index;
        const std::size_t root = out.size();
        add(add, field, is_index);
        out[root].is_empty = has_values_[c] == 0;
    }
    return out;
}

dstd::Result<TableSummary> TableWriter::finish() {
    if (!is_started_)
        return common::make_error<"the plan gave no columns">(
            ErrorCode::InvalidArgument);
    close_part();
    DFTRACER_UTILS_TRY_VOID(write_parts());
    DFTRACER_UTILS_TRY_VOID(write_filters());
    for (std::size_t n = 0; n < never_null_.size(); ++n)
        if (never_null_[n] != 0) directory_.mark(n, NODE_NEVER_NULL);
    // The encoded records and a packed copy, which zstd can make a little
    // larger.
    const std::uint64_t encoded = directory_.encoded_size();
    DFTRACER_UTILS_TRY_VOID(directory_room_.need(
        2 * encoded + encoded / 128 + 1024, "the directory"));
    const dstd::Vector<std::uint8_t> bytes = directory_.encode();
    if (bytes.size() > MAX_DIRECTORY)
        return common::make_error<"the directory of the table is too large">(
            ErrorCode::InvalidArgument);
    dstd::Vector<std::uint8_t> scratch;
    const Packed packed = pack(dstd::ByteView(bytes), scratch);
    TableSummary summary;
    summary.directory = extent_of(packed, offset(), bytes.size());
    summary.rows = rows_;
    summary.columns = schema_.fields.size();
    summary.schema = list_schema();
    DFTRACER_UTILS_TRY_VOID(out_.append(packed.bytes));
    return summary;
}

}  // namespace dftracer::utils::artifact::detail
