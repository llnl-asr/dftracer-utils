// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/artifact/file_io.h>
#include <dftracer/utils/artifact/item_reader.h>
#include <dftracer/utils/artifact/piece_decoder.h>
#include <dftracer/utils/artifact/prune.h>
#include <dftracer/utils/artifact/table_source.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/runtime/spawn_detached.h>

#include <algorithm>
#include <atomic>
#include <numeric>
#include <utility>

namespace dftracer::utils::artifact::detail {

using common::ErrorCode;
using dataframe::Morsel;
using dataframe::MorselResult;
using dataframe::Pushed;
using dataframe::Series;

namespace {

/// The bytes that one task reads for more than one part.
constexpr std::uint64_t RUN_BYTES = std::uint64_t{4} << 20;
/// The parts in flight for each thread, so that no thread waits for the reads.
constexpr std::size_t PARTS_PER_THREAD = 4;
/// The partitions that are open or on their way.
constexpr std::size_t SEGMENTS_AHEAD = 8;

std::atomic<std::uint64_t> g_peak_bytes{0};
std::atomic<std::uint64_t> g_peak_partitions{0};
std::atomic<dstd::Function<void(ScanStep, std::size_t)>*> g_on_step{nullptr};

void note_step(ScanStep step, std::size_t partition) {
    auto* hook = g_on_step.load(std::memory_order_acquire);
    if (hook == nullptr) return;
    coro::BlockingRegion blocking;
    (*hook)(step, partition);
}

void note_peak(std::atomic<std::uint64_t>& to, std::uint64_t now) {
    std::uint64_t peak = to.load(std::memory_order_relaxed);
    while (now > peak &&
           !to.compare_exchange_weak(peak, now, std::memory_order_relaxed)) {
    }
}

/// One table item of a scan: the whole table or a partition.
struct Segment {
    dstd::SharedPtr<const Table> table;
    /// The nodes of the columns to give, in order.
    dstd::Vector<std::uint32_t> columns;
    /// For each of them that has only nulls here and another type in the table,
    /// its node in the schema of the table.
    dstd::Vector<dstd::Optional<std::uint32_t>> null_nodes;
    /// The others, which are read.
    dstd::Vector<std::uint32_t> stored;
    /// The numbers of the parts to give, in order.
    dstd::Vector<std::uint32_t> parts;
    /// The row of the whole table that comes first.
    std::uint64_t first_row = 0;
};

/// What a task of a scan sends: a part, or the segment that it opened.
struct ScanItem {
    ScanItem() = default;
    ScanItem(ScanItem&&) = default;
    ScanItem& operator=(ScanItem&&) = default;
    // One that the scan does not take, as when another part failed first, is
    // dropped on purpose.
    ~ScanItem() { columns.discard(); }

    std::size_t segment = 0;
    /// Its place among the parts of the segment.
    std::size_t place = 0;
    dstd::SharedPtr<const Segment> opened;
    /// Of a part, or the error that ends the scan.
    dstd::Result<dstd::Vector<Series>> columns;
};

using ScanChannel = coro::UnboundedChannel<ScanItem>;
using ScanProducer = decltype(std::declval<ScanChannel&>().producer());

/// What the tasks of one scan share.
struct Scan {
    /// Null for a whole table.
    dstd::SharedPtr<const PartitionSet> partitions;
    /// The columns to give, as places among the columns of the table.
    dstd::Vector<std::uint32_t> columns;
    /// Those that a partition is asked when it is opened.
    dstd::Vector<dataframe::Expr> filters;
    dstd::SharedPtr<ScanChannel> channel =
        coro::make_unbounded_channel<ScanItem>();
    std::atomic<bool> is_stopped{false};
};

/// The memory of the column @p root of @p tree with @p rows nulls.
std::uint64_t null_bytes(const NodeTree& tree, std::uint32_t root,
                         std::uint64_t rows) {
    std::uint64_t sum = 0;
    std::uint32_t n = root;
    for (const PieceBytes& piece : null_pieces(tree.nodes, root, rows))
        sum = dstd::bits::add_sat(
            sum, memory_bytes(tree.nodes[n++].type, piece.record));
    return sum;
}

/// The memory for the decoded @p blocks of the part and the columns of the
/// scan.
std::uint64_t part_bytes(const Scan& scan, const Segment& segment,
                         std::uint32_t part,
                         dstd::Span<const std::uint32_t> blocks) {
    const Directory& d = segment.table->directory;
    std::uint64_t sum = decoded_bytes(d, part, segment.stored, blocks);
    for (const auto& node : segment.null_nodes)
        if (node)
            sum = dstd::bits::add_sat(
                sum,
                null_bytes(scan.partitions->tree, *node, d.part_rows(part)));
    return sum;
}

std::uint64_t size_of(dstd::Span<const ByteRange> ranges) {
    std::uint64_t sum = 0;
    for (const ByteRange& r : ranges) sum += r.size;
    return sum;
}

/// The column @p root of @p tree with @p rows rows that are all null.
dstd::Result<Series> null_column(const NodeTree& tree, std::uint32_t root,
                                 std::uint64_t rows) {
    return decode_column(tree.nodes, root, null_pieces(tree.nodes, root, rows));
}

dstd::Result<dstd::Vector<Series>> decode_part(const Scan& scan,
                                               const Segment& segment,
                                               const RangeReads& reads,
                                               std::uint32_t part) {
    const Directory& d = segment.table->directory;
    PartBlocks blocks(d, reads);
    dstd::Vector<Series> out;
    out.reserve(segment.columns.size());
    for (std::size_t c = 0; c < segment.columns.size(); ++c) {
        if (segment.null_nodes[c]) {
            DFTRACER_UTILS_TRY(Series nulls, null_column(scan.partitions->tree,
                                                         *segment.null_nodes[c],
                                                         d.part_rows(part)));
            out.push_back(std::move(nulls));
            continue;
        }
        DFTRACER_UTILS_TRY(Series column,
                           blocks.column(part, segment.columns[c]));
        out.push_back(std::move(column));
    }
    return out;
}

/// Notes in @p segment the parts whose flag in @p keep is set.
void keep_parts(Segment& segment, dstd::Span<const std::uint8_t> keep) {
    for (std::size_t p = 0; p < keep.size(); ++p)
        if (keep[p] != 0)
            segment.parts.push_back(static_cast<std::uint32_t>(p));
}

/// Finds the columns of @p scan in @p segment, which is the partition at
/// @p index of the list.
dstd::Result<void> match_columns(const Scan& scan, std::size_t index,
                                 Segment& segment) {
    const PartitionSet& set = *scan.partitions;
    const Directory& directory = segment.table->directory;
    DFTRACER_UTILS_TRY_VOID(check_counts(set, index, directory));
    for (const std::uint32_t column : scan.columns) {
        DFTRACER_UTILS_TRY(const bool is_same,
                           has_table_type(set, index, directory, column));
        const std::uint32_t root = directory.roots()[column];
        segment.columns.push_back(root);
        if (is_same) {
            segment.stored.push_back(root);
            segment.null_nodes.push_back(dstd::nullopt);
        } else {
            segment.null_nodes.push_back(set.tree.roots[column]);
        }
    }
    return {};
}

/// Opens the partition at @p index of the list and leaves out the parts that
/// the filters of @p scan rule out.
dstd::Result<Segment> open_segment(const Scan& scan, std::size_t index) {
    const PartitionSet& set = *scan.partitions;
    DFTRACER_UTILS_TRY(TablePlace place, find_partition(set, index));
    DFTRACER_UTILS_TRY(Table table, open_table(std::move(place), set.name));
    Segment out;
    out.table = dstd::make_shared<const Table>(std::move(table));
    out.first_row = set.first_rows[index];
    DFTRACER_UTILS_TRY_VOID(match_columns(scan, index, out));
    const Directory& directory = out.table->directory;
    dstd::Vector<std::uint8_t> keep(directory.part_count(), 1);
    const bool has_other_type =
        std::any_of(out.null_nodes.begin(), out.null_nodes.end(),
                    [](const auto& node) { return node.has_value(); });
    // The bounds of a column with another type do not fit the filters.
    if (!scan.filters.empty() && !has_other_type)
        DFTRACER_UTILS_TRY_VOID(prune_parts(directory, *out.table->file,
                                            out.table->base, out.columns,
                                            scan.filters, keep));
    keep_parts(out, keep);
    return out;
}

/// Runs @p task on the pulling executor, so a read-ahead shares whatever pool
/// is draining the cursor. A runtime that stops runs no task, and then the
/// channel of @p scan closes, which ends the scan.
void spawn_here(Scan& scan, coro::CoroTask<void> task) {
    coro::Executor* exec = coro::Executor::current();
    if (exec == nullptr) exec = dftracer::utils::default_runtime().executor();
    if (!spawn_detached(exec, std::move(task))) scan.channel->close();
}

coro::CoroTask<void> open_task(dstd::SharedPtr<Scan> scan, std::size_t index,
                               ScanProducer producer) {
    auto guard = producer.guard();
    if (scan->is_stopped.load(std::memory_order_relaxed)) co_return;
    ScanItem item;
    item.segment = index;
    note_step(ScanStep::Open, index);
    auto opened = open_segment(*scan, index);
    if (opened)
        item.opened = dstd::make_shared<const Segment>(std::move(*opened));
    else
        item.columns = opened.error();
    co_await producer.send(std::move(item));
}

/// Where a part is in a scan.
struct PartPlace {
    dstd::SharedPtr<const Segment> segment;
    std::size_t segment_index = 0;
    std::size_t place = 0;
};

coro::CoroTask<void> decode_task(dstd::SharedPtr<Scan> scan,
                                 dstd::SharedPtr<const RangeReads> reads,
                                 PartPlace part, ScanProducer producer) {
    auto guard = producer.guard();
    if (scan->is_stopped.load(std::memory_order_relaxed)) co_return;
    ScanItem item;
    item.segment = part.segment_index;
    item.place = part.place;
    item.columns = decode_part(*scan, *part.segment, *reads,
                               part.segment->parts[part.place]);
    reads.reset();
    co_await producer.send(std::move(item));
}

/// Reads @p ranges, which hold the parts of the segment from @p first up to and
/// without @p last, and starts a task for each part. When that fails, each part
/// is read alone, so that only those that cannot be read have an error.
coro::CoroTask<void> read_task(dstd::SharedPtr<Scan> scan, PartPlace first,
                               std::size_t last, dstd::Vector<ByteRange> ranges,
                               ScanProducer producer) {
    auto guard = producer.guard();
    if (scan->is_stopped.load(std::memory_order_relaxed)) co_return;
    const Segment& segment = *first.segment;
    const Table& table = *segment.table;
    auto reads = RangeReads::read(*table.file, table.base, std::move(ranges));
    if (!reads && last - first.place > 1) {
        for (PartPlace part = first; part.place < last; ++part.place) {
            dstd::Vector<ByteRange> own;
            add_ranges(table.directory,
                       blocks_of(table.directory, segment.parts[part.place],
                                 segment.stored),
                       own);
            spawn_here(*scan,
                       read_task(scan, part, part.place + 1, std::move(own),
                                 scan->channel->producer()));
        }
        co_return;
    }
    if (!reads) {
        ScanItem failed;
        failed.segment = first.segment_index;
        failed.place = first.place;
        failed.columns = reads.error();
        co_await producer.send(std::move(failed));
        co_return;
    }
    const auto shared = dstd::make_shared<const RangeReads>(std::move(*reads));
    for (PartPlace part = first; part.place < last; ++part.place)
        spawn_here(*scan,
                   decode_task(scan, shared, part, scan->channel->producer()));
}

/// The parts of a table, one morsel each, in the order of the partitions and of
/// the file. A read-ahead on the pulling executor reads and decodes the next
/// parts while what they take in memory stays inside the budget, and the next
/// part always, so a part larger than the budget still makes progress. The
/// partitions are opened a few ahead of the reads, under the same rule. An
/// error is given in its turn, after all rows before it.
class TableCursor final : public dataframe::Cursor {
   public:
    /// @p whole is the segment of a whole table, null for one with partitions.
    /// @p empties are the columns with no rows.
    TableCursor(dstd::SharedPtr<Scan> scan,
                dstd::SharedPtr<const Segment> whole,
                dstd::Vector<Series> empties, std::int64_t limit,
                std::uint64_t budget)
        : scan_(std::move(scan)),
          empties_(std::move(empties)),
          budget_(budget),
          max_parts_(dftracer::utils::default_runtime_threads() *
                     PARTS_PER_THREAD),
          rows_left_(limit < 0 ? INT64_MAX : limit),
          rows_to_open_(rows_left_) {
        if (scan_->partitions != nullptr) {
            segments_.resize(scan_->partitions->list.partitions.size());
        } else {
            segments_.push_back(std::move(whole));
            next_open_ = 1;
        }
    }

    TableCursor(const TableCursor&) = delete;
    TableCursor& operator=(const TableCursor&) = delete;

    ~TableCursor() override { stop(); }

    coro::CoroTask<MorselResult> next(std::int64_t) override;

   private:
    void stop() {
        is_done_ = true;
        scan_->is_stopped.store(true, std::memory_order_relaxed);
        scan_->channel->close();
    }

    /// Starts to open the next partitions.
    void open_next() {
        while (next_open_ < segments_.size() && rows_to_open_ > 0 &&
               next_open_ - head_segment_ < SEGMENTS_AHEAD) {
            const std::uint64_t after = dstd::bits::add_sat(
                in_flight_, open_bytes(*scan_->partitions, next_open_));
            if (next_open_ != head_segment_ && after > budget_) return;
            in_flight_ = after;
            note_peak(g_peak_bytes, in_flight_);
            note_peak(g_peak_partitions, next_open_ - head_segment_ + 1);
            const Partition& p = scan_->partitions->list.partitions[next_open_];
            rows_to_open_ -=
                std::min(rows_to_open_, static_cast<std::int64_t>(p.rows));
            spawn_here(*scan_, open_task(scan_, next_open_,
                                         scan_->channel->producer()));
            ++next_open_;
        }
    }

    /// Starts the next parts of the partitions that are open.
    void start_next() {
        open_next();
        while (next_segment_ < next_open_ && rows_left_ > 0) {
            const auto& segment = segments_[next_segment_];
            if (segment == nullptr) return;
            if (!start_parts(segment)) return;
            ++next_segment_;
            next_part_ = 0;
        }
    }

    /// Starts the next parts of @p segment, those that lie near each other with
    /// one task. False when there is no room for the rest of them.
    bool start_parts(const dstd::SharedPtr<const Segment>& segment) {
        const Directory& directory = segment->table->directory;
        const std::size_t count = segment->parts.size();
        while (next_part_ < count && rows_left_ > 0) {
            const std::size_t first = next_part_;
            dstd::Vector<ByteRange> reads;
            std::uint64_t read_size = 0;
            while (next_part_ < count && rows_left_ > 0) {
                const std::uint32_t part = segment->parts[next_part_];
                const auto blocks = blocks_of(directory, part, segment->stored);
                // The reads with this part too. They also bring what lies
                // between the blocks.
                dstd::Vector<ByteRange> ranges = reads;
                add_ranges(directory, blocks, ranges);
                ranges = RangeReads::join(std::move(ranges));
                const std::uint64_t size = size_of(ranges);
                const std::uint64_t cost = dstd::bits::add_sat(
                    size - std::min(size, read_size),
                    part_bytes(*scan_, *segment, part, blocks));
                // The next part to give always starts.
                if (!costs_.empty() &&
                    (costs_.size() >= max_parts_ ||
                     dstd::bits::add_sat(in_flight_, cost) > budget_))
                    break;
                if (next_part_ != first && size > RUN_BYTES) break;
                reads = std::move(ranges);
                read_size = size;
                in_flight_ = dstd::bits::add_sat(in_flight_, cost);
                costs_.push_back(cost);
                rows_left_ -= std::min(
                    rows_left_,
                    static_cast<std::int64_t>(directory.part_rows(part)));
                ++next_part_;
            }
            if (next_part_ == first) return false;
            note_peak(g_peak_bytes, in_flight_);
            spawn_here(
                *scan_,
                read_task(scan_, PartPlace{segment, next_segment_, first},
                          next_part_, std::move(reads),
                          scan_->channel->producer()));
        }
        return next_part_ == count;
    }

    Morsel give(dstd::Vector<Series> columns) {
        const Segment& segment = *segments_[head_segment_];
        const Directory& directory = segment.table->directory;
        const std::uint32_t part = segment.parts[head_part_];
        Morsel morsel;
        morsel.columns = std::move(columns);
        morsel.rows = static_cast<std::int64_t>(directory.part_rows(part));
        morsel.set_row_id(static_cast<std::int64_t>(segment.first_row +
                                                    directory.first_row(part)));
        in_flight_ -= costs_.front();
        costs_.pop_front();
        ++head_part_;
        has_given_ = true;
        // Later than the limit nothing is read, so a large read-ahead would
        // only wait for its first half.
        if (costs_.size() <= max_parts_ / 2) start_next();
        return morsel;
    }

    /// Lets the partitions go whose parts have all been given.
    void end_segments() {
        while (head_segment_ < next_segment_ &&
               head_part_ == segments_[head_segment_]->parts.size()) {
            give_back(held_bytes(*segments_[head_segment_]));
            segments_[head_segment_].reset();
            ++head_segment_;
            head_part_ = 0;
            start_next();
        }
    }

    void give_back(std::uint64_t bytes) {
        in_flight_ -= std::min(in_flight_, bytes);
    }

    /// Puts what a task sent in its place.
    void take(ScanItem item) {
        const std::size_t index = item.segment;
        note_step(ScanStep::Arrive, index);
        const bool is_open = segments_[index] != nullptr;
        if (!is_open) give_back(open_bytes(*scan_->partitions, index));
        if (item.opened != nullptr) {
            in_flight_ =
                dstd::bits::add_sat(in_flight_, held_bytes(*item.opened));
            note_peak(g_peak_bytes, in_flight_);
            segments_[index] = std::move(item.opened);
            start_next();
            return;
        }
        if (!item.columns) {
            // Nothing after an error is given. All parts before one of a part
            // are on their way already.
            rows_to_open_ = 0;
            if (is_open) rows_left_ = 0;
        }
        pending_.push_back(std::move(item));
    }

    /// The directory of a partition, which stays until its last part is given.
    std::uint64_t held_bytes(const Segment& segment) const {
        return scan_->partitions == nullptr ? 0
                                            : segment.table->directory.bytes();
    }

    /// Whether a task will still send something that this scan waits for.
    bool is_waiting() const {
        return !costs_.empty() || (head_segment_ < next_open_ &&
                                   segments_[head_segment_] == nullptr);
    }

    dstd::SharedPtr<Scan> scan_;
    /// Null for one that is not open yet, or not any more.
    dstd::Vector<dstd::SharedPtr<const Segment>> segments_;
    dstd::Vector<Series> empties_;
    std::uint64_t budget_ = 0;
    std::uint64_t in_flight_ = 0;
    std::size_t max_parts_ = 0;
    std::int64_t rows_left_ = 0;
    std::int64_t rows_to_open_ = 0;
    /// What each part takes that was started and not given.
    dstd::Deque<std::uint64_t> costs_;
    /// Parts and errors that arrived before their turn.
    dstd::Vector<ScanItem> pending_;
    /// The next part to give, and the next one to start.
    std::size_t head_segment_ = 0;
    std::size_t head_part_ = 0;
    std::size_t next_segment_ = 0;
    std::size_t next_part_ = 0;
    std::size_t next_open_ = 0;
    bool is_started_ = false;
    bool has_given_ = false;
    bool is_done_ = false;
};

coro::CoroTask<MorselResult> TableCursor::next(std::int64_t) {
    if (is_done_) co_return MorselResult{};
    if (!is_started_) {
        is_started_ = true;
        start_next();
    }
    while (true) {
        end_segments();
        if (!is_waiting()) break;
        for (std::size_t i = 0; i < pending_.size(); ++i) {
            if (pending_[i].segment != head_segment_ ||
                pending_[i].place != head_part_)
                continue;
            dstd::Result<dstd::Vector<Series>> columns =
                std::move(pending_[i].columns);
            if (!columns) {
                stop();
                co_return columns.error();
            }
            pending_[i] = std::move(pending_.back());
            pending_.pop_back();
            co_return MorselResult{give(std::move(*columns))};
        }
        auto received = co_await scan_->channel->receive();
        if (!received) {
            stop();
            co_return dstd::Error{dstd::Condition::Cancelled,
                                  "artifact scan: the read was stopped"};
        }
        take(std::move(*received));
    }
    stop();
    if (has_given_) co_return MorselResult{};
    // The one morsel that says the types.
    Morsel morsel;
    morsel.columns = std::move(empties_);
    co_return MorselResult{std::move(morsel)};
}

class TableSource final : public dataframe::Source {
   public:
    /// One of @p whole and @p partitions is null.
    TableSource(dstd::SharedPtr<const Table> whole,
                dstd::SharedPtr<const PartitionSet> partitions, bool is_trusted)
        : whole_(std::move(whole)),
          partitions_(std::move(partitions)),
          is_trusted_(is_trusted) {
        for (const std::uint32_t root : tree().roots) {
            const Node& node = tree().nodes[root];
            if ((node.flags & NODE_INDEX) != 0)
                index_names_.emplace_back(node.name);
        }
    }

    dataframe::Schema schema() const override { return tree().schema; }

    dstd::Span<const dstd::SharedString> index_names() const override {
        return index_names_;
    }

    dstd::Result<dataframe::ScanResult> scan(
        const dataframe::ScanRequest& req) const override {
        auto scan = dstd::make_shared<Scan>();
        scan->partitions = partitions_;
        if (req.projection.empty()) {
            scan->columns.resize(tree().roots.size());
            std::iota(scan->columns.begin(), scan->columns.end(), 0U);
        } else {
            DFTRACER_UTILS_TRY(scan->columns, columns_named(req.projection));
        }
        dstd::Vector<Series> empties;
        for (const std::uint32_t column : scan->columns) {
            DFTRACER_UTILS_TRY(Series empty,
                               null_column(tree(), tree().roots[column], 0));
            empties.push_back(std::move(empty));
        }

        dataframe::ScanResult result;
        result.filters.assign(req.filters.size(), Pushed::No);
        dstd::SharedPtr<const Segment> whole;
        if (whole_ != nullptr) {
            DFTRACER_UTILS_TRY(whole, whole_segment(*scan, req, result));
        } else if (is_trusted_) {
            // Which filters a partition can answer is known when it is open.
            scan->filters = req.filters;
            result.filters.assign(req.filters.size(), Pushed::Inexact);
        }
        const std::uint64_t budget = req.memory_budget != 0
                                         ? req.memory_budget
                                         : common::compute_memory_budget();
        result.cursor = dstd::make_unique<TableCursor>(
            std::move(scan), std::move(whole), std::move(empties),
            req.filters.empty() ? req.limit : -1, budget);
        return result;
    }

   private:
    const NodeTree& tree() const {
        return whole_ != nullptr ? whole_->directory.tree() : partitions_->tree;
    }

    /// The whole table with the parts that @p req needs. Sets the votes of
    /// @p result.
    dstd::Result<dstd::SharedPtr<const Segment>> whole_segment(
        const Scan& scan, const dataframe::ScanRequest& req,
        dataframe::ScanResult& result) const {
        const Directory& d = whole_->directory;
        auto out = dstd::make_shared<Segment>();
        out->table = whole_;
        for (const std::uint32_t column : scan.columns)
            out->columns.push_back(d.roots()[column]);
        out->null_nodes.resize(out->columns.size());
        out->stored = out->columns;
        dstd::Vector<std::uint8_t> keep(d.part_count(), 1);
        if (is_trusted_) {
            DFTRACER_UTILS_TRY(result.filters,
                               prune_parts(d, *whole_->file, whole_->base,
                                           out->columns, req.filters, keep));
        }
        keep_parts(*out, keep);
        return dstd::SharedPtr<const Segment>(std::move(out));
    }

    /// The places of the columns @p names. Columns may share a name, so its
    /// second use means the second of them.
    dstd::Result<dstd::Vector<std::uint32_t>> columns_named(
        dstd::Span<const dstd::String> names) const {
        dstd::HashMap<dstd::StringView, dstd::Vector<std::uint32_t>> places;
        const NodeTree& columns = tree();
        for (std::uint32_t c = 0; c < columns.roots.size(); ++c)
            places[columns.nodes[columns.roots[c]].name].push_back(c);
        dstd::HashMap<dstd::StringView, std::size_t> uses;
        dstd::Vector<std::uint32_t> out;
        for (const dstd::String& name : names) {
            const auto found = places.find(dstd::StringView(name));
            if (found == places.end())
                return common::make_error<"the table has no column '{}'">(
                    ErrorCode::InvalidArgument, name);
            const std::size_t use = uses[dstd::StringView(name)]++;
            out.push_back(
                found->second[std::min(use, found->second.size() - 1)]);
        }
        return out;
    }

    dstd::SharedPtr<const Table> whole_;
    dstd::SharedPtr<const PartitionSet> partitions_;
    bool is_trusted_ = false;
    dstd::Vector<dstd::SharedString> index_names_;
};

}  // namespace

dstd::Result<dataframe::LazyFrame> scan_table(
    dstd::SharedPtr<const dstd::File> file, dstd::PathView beside,
    const Entry& entry, bool is_trusted) {
    dstd::SharedPtr<const Table> whole;
    dstd::SharedPtr<const PartitionSet> partitions;
    if (entry.table) {
        DFTRACER_UTILS_TRY_VOID(
            check_complete(entry.item, entry.table->partitions));
        DFTRACER_UTILS_TRY(partitions,
                           partition_set(std::move(file), beside, entry));
    } else {
        DFTRACER_UTILS_TRY(Table table,
                           open_table({std::move(file), entry.offset,
                                       entry.item.size, *entry.content},
                                      entry.item.name));
        DFTRACER_UTILS_TRY_VOID(check_counts(entry, table.directory));
        whole = dstd::make_shared<const Table>(std::move(table));
    }
    return dataframe::LazyFrame::scan(dstd::make_shared<const TableSource>(
        std::move(whole), std::move(partitions), is_trusted));
}

std::uint64_t peak_scan_bytes_for_test() {
    return g_peak_bytes.load(std::memory_order_relaxed);
}

std::uint64_t peak_open_partitions_for_test() {
    return g_peak_partitions.load(std::memory_order_relaxed);
}

void watch_scans_for_test(dstd::Function<void(ScanStep, std::size_t)>* hook) {
    g_on_step.store(hook, std::memory_order_release);
}

void reset_scan_bytes_for_test() {
    g_peak_partitions.store(0, std::memory_order_relaxed);
    g_peak_bytes.store(0, std::memory_order_relaxed);
}

}  // namespace dftracer::utils::artifact::detail
