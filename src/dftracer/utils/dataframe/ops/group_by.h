// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H
#define DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H

#include <dftracer/utils/common/external_sort.h>
#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/agg/computed.h>
#include <dftracer/utils/dataframe/agg/detail.h>
#include <dftracer/utils/dataframe/agg/group_sample.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

#if DFTRACER_UTILS_TEST_PROBES
#include <atomic>
#endif

namespace dftracer::utils::dataframe::ops {

/// For work on the states of `pool`, whose room the group-by has asked for.
struct StateScope {
    explicit StateScope(memory::Pool& pool) : in_pool(pool) {}
    const memory::detail::Scope in_pool;
    const memory::detail::GrantedScope granted;
};

/// The values of the one Int64 key of a group-by that wants its groups in key
/// order. They are `step` apart.
struct KeyRange {
    /// 0 for a group-by that asks no order.
    std::int64_t step = 0;
    /// The least distance from the first key on disk to
    /// @ref GroupByOp::last_key.
    std::int64_t width = 0;
};

/// What a group-by computes over the columns `columns` of its input.
struct GroupBySpec {
    dstd::Vector<dstd::String> columns;
    dstd::Vector<dstd::String> keys;
    dstd::Vector<GroupAgg> aggs;
    /// Aggregates of each column, and each field of the rest column, whose name
    /// starts with `dyn_prefix`.
    dstd::Vector<AggDynSpec> dyn;
    dstd::String dyn_prefix;
    /// The types of `columns` for a group-by that reads no morsel, or none.
    dstd::Vector<Field> typed;
    /// With a range the pieces of @ref GroupByOp::finish_next come in the order
    /// of the key: each key of a piece is above those of the piece before.
    KeyRange range{};
};

/// The groups that a thread takes at a time in a merge or a write.
inline constexpr std::int64_t MERGE_GRAIN = 1024;

/// The heap pages that a worker takes besides what it allocates.
inline constexpr std::size_t WORKER_BYTES = std::size_t{1} << 20;

class GroupByOp;

/// A value that an exact quantile keeps. `key` is its sortable_key(), NaN last.
struct KeptValue {
    std::uint32_t group;
    std::uint32_t slot;
    std::uint64_t key;
};
struct KeptOrder {
    bool operator()(const KeptValue& x, const KeptValue& y) const {
        if (x.group != y.group) return x.group < y.group;
        if (x.slot != y.slot) return x.slot < y.slot;
        return x.key < y.key;
    }
};

using KeptSorter = common::ExternalSorter<KeptValue, KeptOrder>;

/// How the depth of the intervals of a group changes at a time. `slot` is the
/// number that @ref agg_each_growing has for the points.
struct KeptPoint {
    std::uint32_t slot;
    std::uint32_t group;
    std::uint64_t time;
    std::int64_t change;
};
struct PointOrder {
    bool operator()(const KeptPoint& x, const KeptPoint& y) const {
        if (x.slot != y.slot) return x.slot < y.slot;
        if (x.group != y.group) return x.group < y.group;
        return x.time < y.time;
    }
};
struct AddChanges {
    void operator()(KeptPoint& into, const KeptPoint& next) const {
        into.change += next.change;
    }
};

using PointSorter = common::ExternalSorter<KeptPoint, PointOrder, AddChanges>;

/// An item of a list or a set that a group keeps, with its text behind it.
/// `slot` is the number that @ref agg_each_growing has, and SET for a set.
struct KeptItem {
    static constexpr std::uint32_t SET = std::uint32_t{1} << 31;

    std::uint32_t slot;
    std::uint32_t group;
    std::uint64_t first;
    std::uint64_t second;
    std::uint64_t text_bytes;
};
struct ItemOrder {
    using Item = common::Texted<KeptItem>;

    bool operator()(const Item& a, const Item& b) const {
        const KeptItem& x = a.record;
        const KeptItem& y = b.record;
        if (x.slot != y.slot) return x.slot < y.slot;
        if (x.group != y.group) return x.group < y.group;
        if (x.first != y.first) return x.first < y.first;
        if (x.second != y.second) return x.second < y.second;
        return a.text() < b.text();
    }
};
/// A set has each text one time, and a list has them all.
struct DropSame {
    bool operator()(const ItemOrder::Item&, const ItemOrder::Item& next) const {
        return (next.record.slot & KeptItem::SET) != 0;
    }
};

using ItemSorter = common::ExternalSorter<KeptItem, ItemOrder, DropSame>;

/// The bytes that the rows of `m` take. A column that gives a few rows of
/// values it shares counts those rows, as the others stay without it.
std::uint64_t rows_bytes(const Morsel& m);

/// The next thing that a group-by does with the rows it was given.
struct GroupWork {
    enum class Kind : std::uint8_t {
        Copy,
        Fold,
        Merge,
        Close,
        Read,
        Meet,
        Ready,
        Output
    };

    /// The bytes without which it cannot go on, and those of all the work in
    /// hand.
    std::uint64_t least = 0;
    std::uint64_t want = 0;
    /// For the error when there is no room.
    dstd::StringView what;
    Kind kind = Kind::Copy;
    /// What the promise of a write has for it besides `least` and `want`.
    std::uint64_t has = 0;
};

/// What a group-by holds in memory, or the two of a dynamic one together, as
/// one operation that asks for it. For one thread at a time.
class GroupMemory final : private Offer {
   public:
    /// As for @ref StepLoop.
    GroupMemory(std::uint64_t budget, bool can_wait,
                Holder::CanSpill can_spill = common::detail::has_spill_disk)
        : loop_("group_by", budget, *this, can_wait, can_spill) {}

    /// Raises the budget to what the group-bys need together at least.
    void add(GroupByOp& op);
    void remove(const GroupByOp& op);

    StepLoop& loop() noexcept { return loop_; }
    /// What to ask for before `work`.
    StepLoop::Ask ask_for(const GroupWork& work);

    /// Says how many bytes of rows the caller holds, beside those that it gave
    /// a group-by. What @ref StepLoop::room gave for them is then theirs, or
    /// free.
    void keep(std::uint64_t bytes) noexcept {
        kept_ = bytes;
        hold();
    }
    /// Whether a batch that holds `rows` bytes of rows and makes partials of
    /// `partials` bytes takes one more morsel of `next` bytes. A holder that
    /// waits for these states ends the batch.
    bool has_room(std::uint64_t rows, std::uint64_t partials,
                  std::uint64_t next) noexcept;
    /// The part of the promise that is for the write of `op` alone.
    std::uint64_t write_room(const GroupByOp& op) const noexcept;
    dstd::Result<void> check_stop() const {
        return loop_.check_stop("group by");
    }

    // As in the loop.
    void hold() noexcept { loop_.hold(); }
    const memory::Reservation& promise() noexcept { return loop_.promise(); }
    bool pays_writes() const noexcept { return loop_.pays_writes(); }
    std::uint64_t bound() const noexcept { return loop_.bound(); }
    std::uint64_t bytes() const noexcept { return loop_.bytes(); }
    std::uint64_t waiting() const noexcept { return loop_.waiting(); }

#if DFTRACER_UTILS_TEST_PROBES
    /// Call it after a fold: whether a test wants the states on disk then.
    bool ends_fold_with_spill();
#endif

   private:
    GroupByOp* largest_on_offer() const noexcept;
    Holder::Room held() const noexcept override;
    bool is_settled() const noexcept override;
    std::uint64_t next_spill() const noexcept override;
    dstd::Result<void> spill() override;
#if DFTRACER_UTILS_TEST_PROBES
    std::uint64_t folds_ = 0;
    std::uint64_t asks_ = 0;
#endif

    StepLoop loop_;
    dstd::Vector<GroupByOp*> ops_;
    std::uint64_t kept_ = 0;
};

/// The group-by of a morsel stream. With nothing on disk the groups come in the
/// order the rows first show them. Past the budget the states are cut by a hash
/// of the group key into parts, so every write of a key lands in the same part,
/// and all parts of one split share one file. Each part is then merged in
/// memory on its own and given as one piece. When it does not fit, the states
/// merged so far go to a new split by another hash, and so does the rest of it.
/// A part that no split makes small enough, such as one group with more values
/// of an exact quantile than the budget, sorts those values on disk, and so the
/// points in time of its intervals and the items of its lists and sets. The
/// lists that it then gives are in files too.
class GroupByOp final {
    struct Bound {};

   public:
    /// A name that is no column is the error of the group-by. With no `memory`
    /// it has one of its own, and never waits.
    static dstd::Result<dstd::UniquePtr<GroupByOp>> bind(
        GroupBySpec spec, std::uint64_t budget,
        dstd::SharedPtr<GroupMemory> memory = nullptr);

    /// The same for rows that hold `keys.size()` key columns and then `values`
    /// value columns, which the specs name by index.
    static dstd::Result<dstd::UniquePtr<GroupByOp>> bind(
        dstd::Span<const dstd::String> keys, std::size_t values,
        dstd::Vector<AggSpec> specs, std::uint64_t budget,
        dstd::SharedPtr<GroupMemory> memory);

    /// Only bind() makes one.
    GroupByOp(Bound, GroupBySpec spec, std::uint64_t budget,
              dstd::SharedPtr<GroupMemory> memory);
    GroupByOp(const GroupByOp&) = delete;
    GroupByOp& operator=(const GroupByOp&) = delete;
    ~GroupByOp();

    /// Gives it the next rows of the input. False when the batch ends with
    /// them: then call @ref advance until all is folded.
    bool take(Morsel m);
    /// Folds the rows in hand, writes the state to disk when it must, and then
    /// closes groups for @ref close_through. False when it waits for other
    /// queries: call it as StepLoop::run() does.
    dstd::Result<bool> advance(bool has_waited);
    bool has_rows() const { return !rows_.empty(); }

    /// The most bytes that a fold of `batch` takes. A column longer than its
    /// morsel holds the rows from `first` on.
    std::size_t need(dstd::Span<const Morsel> batch,
                     std::int64_t first = 0) const;
    /// Writes the state to disk and empties it. False when it holds no group.
    dstd::Result<bool> spill();
    /// Once all rows are folded: makes the next pieces of the result for
    /// @ref take_piece. With nothing on disk and room for all groups there is
    /// one. For a reader of `rows` groups no more are made once there are as
    /// many. False when it waits for other queries: call it as
    /// StepLoop::run() does.
    dstd::Result<bool> make_piece(std::int64_t rows, bool has_waited);
    /// The next piece, nullopt after the last one.
    dstd::Result<dstd::Optional<DataFrame>> take_piece();
    /// Both, for a memory that never waits.
    dstd::Result<dstd::Optional<DataFrame>> finish_next(
        std::int64_t rows = std::numeric_limits<std::int64_t>::max());

    /// Before the end of the input: the next @ref advance finalizes the groups
    /// whose key is at most `key` and lets go of them; the others stay in
    /// place. Needs one Int64 key that no row has null. Rows that show new keys
    /// in ascending order save it a sort of the groups.
    void close_through(std::int64_t key) { close_to_ = key; }
    /// The groups that it closed. None when there was no such group, or the
    /// state is on disk: also when there was no room to close them.
    dstd::Optional<DataFrame> take_closed() {
        return std::exchange(closed_, dstd::nullopt);
    }
    /// Whether the state went to disk at least once.
    bool spilled() const { return spilled_; }
    /// With a KeyRange, the key the parts on disk reach to. A key above it goes
    /// to the last part, which no split makes smaller.
    std::int64_t last_key() const { return range_.last; }
    /// Raises last_key() to `key`, until the state goes to disk.
    void reach(std::int64_t key) {
        if (!spilled_) range_.last = std::max(range_.last, key);
    }
    /// Whether it has nothing to give: no group in memory or on disk, and no
    /// piece or error for @ref take_piece.
    bool empty() const {
        return !spilled_ && ready_.empty() && small_.empty() &&
               output_.empty() && (!base_ || agg_group_count(*base_) == 0);
    }

    /// What the states held when they were last counted.
    std::uint64_t held_bytes() const { return bytes_.held + sort_held_bytes(); }
    /// Whether a write frees them.
    bool can_write() const {
        // A sort knows a group by its number, which a meet can change.
        return can_write_ && bytes_.held != 0 &&
               (pass_.share == 0 || base_ || pass_.is_met);
    }
    /// With a smaller budget most writes would have a few groups, and it could
    /// not keep to that budget either.
    std::uint64_t least_budget() const;
    /// The bytes of a batch that is read at a time.
    std::uint64_t batch_bytes() const;
    /// The rows in hand.
    std::uint64_t row_bytes() const { return rows_in_hand_; }
    /// What a write of any of the states takes besides them, or the sort of
    /// their values that has begun.
    std::uint64_t write_work() const {
        return can_write() || pass_.sort ? write_work(Added{}) : 0;
    }
    /// Whether its groups leave memory now, so that no state grows.
    bool is_leaving() const { return given_ != 0; }

   private:
    // The least and the greatest key of some groups.
    struct KeySpan {
        std::int64_t first = std::numeric_limits<std::int64_t>::max();
        std::int64_t last = std::numeric_limits<std::int64_t>::min();
    };
    // Some groups of a part, in one piece of its file. Read back they are a
    // state with `cells` bytes a group.
    struct Blob {
        std::uint64_t at = 0;
        std::uint64_t bytes = 0;
        std::uint64_t groups = 0;
        std::uint64_t cells = 0;
    };
    struct Part {
        // It holds all parts of one split.
        dstd::SharedPtr<common::SpillFile> file;
        // Where the file holds the lists of its first blobs, and the last ones.
        dstd::Vector<std::uint64_t> lists;
        dstd::Vector<Blob> blobs;
        // Of the blobs. Two of them can have the same group.
        std::uint64_t bytes = 0;
        std::uint64_t groups = 0;
        // The splits before this one, or -1 for the rows of the input.
        int depth = -1;
        // With a KeyRange, of the groups in the part.
        KeySpan span;
        // Else the hash of its first key, and whether another one came. No
        // split parts two keys of one hash.
        dstd::Optional<std::uint64_t> hash;
        bool has_more = false;
    };
    // A split while it is written. It has a file once a state went to disk.
    struct Split {
        dstd::SharedPtr<common::SpillFile> file;
        dstd::Vector<Part> parts;
    };
    // What the groups of a state keep, sorted on disk: the values for exact
    // quantiles, the points of intervals and the items of lists and sets. Each
    // sort holds `each` bytes at most.
    struct KeptSort {
        KeptSort(std::uint64_t each, const GroupMemory& memory)
            : values({}, each, [&memory] { return memory.check_stop(); }),
              points({}, each, [&memory] { return memory.check_stop(); }),
              items({}, each, [&memory] { return memory.check_stop(); }) {}

        std::uint64_t held_bytes() const {
            return values.held_bytes() + points.held_bytes() +
                   items.held_bytes() + counts.capacity() * sizeof(std::size_t);
        }
        // The lists of the runs, which come on top of `each`.
        std::uint64_t list_bytes() const {
            return values.list_bytes() + points.list_bytes() +
                   items.list_bytes();
        }

        KeptSorter values;
        // How many values each group has in each slot.
        dstd::Vector<std::size_t> counts;
        PointSorter points;
        ItemSorter items;
    };
    // One walk over the rows of the input, or over the blobs of a part, into
    // the base.
    struct Pass {
        Part part;
        dstd::Optional<common::SpillFile::Reader> in;
        // Some entries of the blob list, the next one to read, and how many
        // lists of the part were read.
        dstd::Vector<Blob> blobs;
        std::size_t next = 0;
        std::size_t lists = 0;
        // Of the last blob of these entries in the file.
        std::uint64_t end = 0;
        // Whether the states have the form of all parts.
        bool is_met = false;
        // Where the states go when they do not fit: to a split, or what their
        // groups keep to a sort. `share` is the least that this sort holds, or
        // what it got, and 0 for a pass with no sort.
        Split split;
        std::uint64_t share = 0;
        dstd::UniquePtr<KeptSort> sort;
    };

    // What rows or states bring to the states in memory.
    struct Added {
        std::uint64_t groups = 0;
        std::uint64_t bytes = 0;
        // The most that one group gets outside its cells.
        std::uint64_t gain = 0;
        // Whether light cells can become full ones.
        bool settles = false;

        void add(const Added& more);
    };

    // What a write of a state takes, and the room for it.
    struct WriteRoom {
        std::size_t bytes() const { return room.bytes() + promise->bytes(); }

        std::size_t need(std::size_t groups, std::uint64_t held,
                         std::uint64_t inner, std::uint64_t widest) const;

        const memory::Reservation* promise;
        // What that lacks.
        memory::Reservation room;
        // The most bytes of a piece of two groups, and of the items in a slice
        // that has two.
        std::uint64_t limit = 0;
        // The most that all the groups take, or no limit when that is not
        // known.
        std::uint64_t total = std::numeric_limits<std::uint64_t>::max();
        // How many times a piece is in memory, its blob included.
        std::size_t copies = 2;
        // The bytes of a piece with no group, and of a group with empty cells.
        std::size_t empty = 0;
        std::size_t group = 0;
        // What the UDAF states of all live groups allocated, and the mean of a
        // group.
        std::size_t loose = 0;
        std::size_t loose_each = 0;
        // The most that a group takes on top in a blob.
        std::uint64_t spread = 0;
    };

    // The last step of bind(), once the specs are known.
    dstd::Result<void> open();
    // A state of the specs with no row, in states_.
    AggStatePtr new_state() const;
    // The bytes of the live states. No other thread may change one.
    std::size_t state_bytes() const;
    // Calls `fn` with the base and the partials.
    template <class F>
    auto with_states(F&& fn) {
        // Null when there is no base.
        partials_.push_back(std::move(base_));
        auto out = fn(StateBytes::States(partials_));
        base_ = std::move(partials_.back());
        partials_.pop_back();
        return out;
    }
    // Counts them. `gain` is as for StateBytes::read().
    void read_states(std::uint64_t gain = 0);
    // Lets go of the base, and the memory no longer counts it.
    void drop_base();
    std::uint64_t piece_limit() const;
    // The same for a write of `held` bytes.
    static std::uint64_t cut_at(std::uint64_t limit, std::uint64_t held);
    bool reads_by_ref(int at) const;
    bool reads_as_is(int at, const Series& c) const;
    // The columns of `m` that the fold cannot read as they are, such as the
    // selections of a filter: the bytes of their flat copies, and the copies.
    // The price of a column that is there whole has its copy.
    std::size_t flat_need(const Morsel& m) const;
    dstd::Result<void> make_flat(Morsel& m) const;
    template <class F>
    void each_input(F&& fn) const;
    dstd::Vector<const Series*> pick(const Morsel& m,
                                     dstd::Span<const int> at) const;
    dstd::Vector<AggDynInput> dyn_inputs(const Morsel& m,
                                         DataFrame& rest) const;
    // The most groups that rows are in, and those of them that the base lacks,
    // with the bytes of the table that finds them by their place.
    struct RowGroups {
        std::int64_t all = 0;
        std::int64_t fresh = 0;
        std::size_t table = 0;
    };
    // `first` is as for need() in all of these.
    RowGroups most_groups(const Morsel& m, std::int64_t first = 0) const;
    // `more` gets the groups that it opens, and what the sketches of one group
    // gain.
    std::size_t need(dstd::Span<const Morsel> batch, std::int64_t first,
                     Added& more) const;
    // `has_cells`: the price of the base has the cells of the groups. The bins
    // of the sketches in the state that takes the rows are not in it: `rows`
    // gets what `m` brings to them.
    std::size_t fold_need(const Morsel& m, const RowGroups& groups,
                          std::int64_t first = 0, bool has_cells = false) const;
    std::size_t fresh_need(const Morsel& m, const RowGroups& groups,
                           double& bound, AggSketches& rows,
                           std::int64_t first = 0,
                           bool has_cells = false) const;
    AggSketches sketches_of(const Morsel& m, const RowGroups& groups,
                            std::int64_t first = 0) const;
    // The sketches of the base, or none.
    const AggSketches& base_sketches() const;
    std::size_t dyn_name_count(const Morsel& m) const;
    dstd::Vector<dstd::Pair<dstd::StringView, TypeId>> dyn_types(
        const Morsel& m) const;
    // The most that a fold of `m` adds to one group outside its cells and the
    // bins of its sketches.
    // With `of_all`, what all groups of a fresh state get together.
    std::size_t fold_gain(const Morsel& m, std::int64_t first = 0,
                          bool of_all = false) const;
    // How much a fold of `m` can add to a float sum, and the bytes of one part
    // of its float columns.
    dstd::Pair<double, std::size_t> float_sums(const Morsel& m) const;
    dstd::Result<void> fold(AggState& st, const Morsel& m,
                            std::int64_t row_base) const;
    bool partials_pay(std::int64_t rows) const;
    bool partials_pay() const;
    memory::Reservation partials_room(std::size_t& count,
                                      std::uint64_t bytes) const;
    bool merges_pay() const;
    void count_new();
    dstd::Result<void> bind_udafs(const Morsel& first);
    template <class F>
    dstd::Result<void> fold_in_turn(dstd::Span<const Morsel> batch,
                                    dstd::Span<const std::int64_t> row_base,
                                    F&& after);
    dstd::Result<void> fold_partials(dstd::Span<const Morsel> batch,
                                     dstd::Span<const std::int64_t> row_base);
    dstd::Error drop_partials(dstd::Error why);
    // Whether partials may merge with each other before the base.
    bool can_pair() const {
        return !serial_ && pass_.part.depth < 0 && partials_.size() > 2;
    }
    dstd::Result<void> merge_partials();
    dstd::Result<void> merge_first();
    void take_first();
    dstd::Result<void> count_merge();

    dstd::Result<dstd::Optional<GroupWork>> next_work();
    dstd::Result<void> do_work(const GroupWork& work, std::uint64_t bytes);
    GroupWork merge_work() const;
    dstd::Result<GroupWork> fold_work();
    // None when no group closes.
    dstd::Optional<GroupWork> close_work();
    dstd::Result<void> close_groups();
    dstd::Result<void> fold_rows(const GroupWork& work, std::uint64_t bytes);
    std::uint64_t write_work(const Added& more) const;
    // The bytes of a step that brings `more`, with those that a write then
    // takes on top.
    std::uint64_t price(const Added& more) const;
    // What a batch, and the next `rows` rows of the first morsel, bring at
    // most. `most_gain` is the gain of more rows with the same ones, which
    // saves a look at the text of many.
    Added worst(dstd::Span<const Morsel> batch,
                std::uint64_t most_gain = UINT64_MAX,
                std::int64_t first = 0) const;
    dstd::Result<Added> worst_front(std::int64_t rows,
                                    std::uint64_t most_gain = UINT64_MAX) const;
    dstd::Result<void> fold_front(std::int64_t rows);
    void drop_front(std::size_t count);
    // What `m` brings in a state of its own that takes `made` and the bins for
    // `rows`.
    Added alone(const Morsel& m, std::uint64_t made,
                const AggSketches& rows) const;
    // What a partial of `m` takes, as the last ones did, or with `groups`
    // groups when those are more.
    Added expected(const Morsel& m, std::uint64_t groups = 0) const;
    std::uint64_t borrowed_rows() const;
    // How many of the first `count` morsels, which take `all` as the last ones
    // did, the grant of `bytes` and the free budget hold when their own rows
    // show more groups.
    std::size_t within_budget(std::size_t count, const Added& all,
                              std::uint64_t bytes) const;
    // Whether `batch` fits `room` with each row a group of its own.
    bool fits_any_keys(dstd::Span<const Morsel> batch, const Added& all,
                       std::uint64_t room) const;
    // Whether it fits with the groups of the base and the few new ones that
    // some of its rows allow.
    bool fits_known_keys(dstd::Span<const Morsel> batch,
                         std::uint64_t room) const;
    // How many of its first morsels fit with the groups that samples of their
    // rows show.
    std::size_t sampled_count(dstd::Span<const Morsel> batch,
                              std::uint64_t room, std::uint64_t bytes) const;
    // Samples the morsels `which` of `batch` into `seen` with `picks` rows
    // each. False when a sample has no room beside the grant of `bytes`, or
    // when a key cannot be read.
    bool sample_round(dstd::Span<const Morsel> batch,
                      dstd::Span<const std::size_t> which, std::size_t picks,
                      std::uint64_t bytes,
                      dstd::Span<dstd::Optional<GroupSample>> seen) const;
    // The first morsels in hand whose partials fit `bytes`, and what they
    // bring.
    dstd::Pair<std::size_t, Added> side_by_side(std::uint64_t bytes) const;
    std::size_t in_look() const;
    dstd::Result<std::int64_t> rows_that_fit(std::uint64_t bytes) const;
    std::uint64_t merge_need(std::size_t states) const;
    // Notes what the states of `rows` rows took, and what the base did.
    void measure(const Added& of, std::int64_t rows);
    void measure_base();
    dstd::Result<void> cut(std::size_t at, std::int64_t rows);
    dstd::Result<void> cut_for_partials();
    bool empty_input(Morsel& out) const;
    dstd::Result<void> bind_no_rows();
    // What the UDAF states of the base allocated.
    std::size_t loose_bytes() const;
    // Whether the groups leave in the order of their keys. A sort of values
    // knows them by their numbers.
    bool leaves_in_order() const {
        return (in_.range.step != 0 || close_to_) && !pass_.sort;
    }
    // What the groups need before the first one leaves: that order, or the dyn
    // columns of them all.
    dstd::Optional<GroupWork> ready_work() const;
    dstd::Result<void> make_ready();
    // What a copy of some groups of the base takes: with none, and for each one
    // that holds `inner` bytes outside its cells.
    std::uint64_t empty_copy() const;
    std::uint64_t copy_bytes(std::uint64_t inner) const;
    // The most of a slice of two groups, which have the larger part of it.
    std::uint64_t slice_limit() const;
    // The groups of the base from `first` on whose output takes `most` bytes,
    // and one at least: the end of them, and what that and a copy of them take.
    dstd::Pair<std::size_t, std::uint64_t> slice_from(std::size_t first,
                                                      std::uint64_t most) const;
    GroupWork output_work() const;
    dstd::Result<void> give_groups(const GroupWork& work, std::uint64_t bytes);
    dstd::Result<DataFrame> finalize(const AggState& st) const;
    static dstd::Result<void> flatten(DataFrame& f);

    dstd::Result<void> spill_base();
    dstd::Result<void> open_split();
    // Writes `blobs` side by side, each for the part and with the groups of its
    // entry in `to`.
    dstd::Result<void> append_blobs(
        dstd::Span<const dstd::String> blobs,
        dstd::Span<const dstd::Pair<std::size_t, Blob>> to);
    dstd::Result<void> close_split();
    // The most that a group takes with empty cells, its keys included.
    std::size_t cells_of_group(bool is_light) const;
    WriteRoom write_shape(const AggState& state) const;
    dstd::Result<WriteRoom> ask_write(const AggState& state,
                                      StateBytes::States live) const;
    dstd::Result<void> write_state(const AggState& state,
                                   const WriteRoom& room);

    dstd::Result<void> open_pass();
    dstd::Result<void> load_list();
    // The blobs of the batch that is read next, none at the end of the part.
    std::size_t blobs_ahead() const;
    // What the next `count` blobs bring.
    Added read_back(std::size_t count) const;
    // None when all blobs are read.
    dstd::Optional<GroupWork> read_work() const;
    dstd::Result<void> read_blobs(std::uint64_t bytes);
    // Gives the states the form that those of all parts have in one state.
    // None when they have that or go to disk.
    dstd::Optional<GroupWork> meet_work() const;
    dstd::Result<void> meet_states();
    // Counts new partials, for which the pool held `before` bytes less, and
    // gives the place of the one with the most cells.
    std::size_t count_partials(std::uint64_t before);
    // The bytes of the sort, and the most that one of `share` bytes takes for
    // the values of `groups` groups.
    std::uint64_t sort_held_bytes() const;
    std::uint64_t sort_work(std::uint64_t share, std::uint64_t groups) const;
    // Whether groups keep sets or lists with no bound.
    bool has_items() const;
    // Whether the sort takes them. The result needs files that can be mapped.
    bool sorts_items() const;
    // How many sorts there are, and the least share of them, 0 with none.
    std::uint64_t sort_count() const {
        return (shape_->has_qv ? 1U : 0U) + (shape_->n_occ != 0 ? 1U : 0U) +
               (sorts_items() ? 1U : 0U);
    }
    std::uint64_t least_sort_bytes() const;
    // Sorts what the groups of the base keep on disk from here on.
    dstd::Result<void> open_sort();
    dstd::Result<void> sort_values();
    // What the output of a sort takes beside the columns.
    std::uint64_t sorted_read_bytes() const;
    // The same for the columns of lists and sets, and all that helps them.
    struct ItemsWork {
        std::uint64_t least = 0;
        std::uint64_t want = 0;
    };
    ItemsWork items_work() const;
    struct SortedColumn;
    using Batches = dstd::Vector<Series>;
    // `spare` bytes are there beside the least of items_work(). The rows come
    // in more than one frame when a list column needs that.
    dstd::Result<dstd::Deque<DataFrame>> finalize_sorted(std::uint64_t spare);
    dstd::Result<void> read_quantiles(dstd::Span<SortedColumn> columns);
    dstd::Result<void> sweep_points(dstd::Span<SortedColumn> columns);
    // Reads the items into the columns of `out`, which has the keys. A column
    // has its rows in the batches of its spec.
    dstd::Result<dstd::Vector<Batches>> read_items(const DataFrame& out,
                                                   std::uint64_t spare);
    // `out` in ranges of rows that have one batch of each column in `columns`.
    dstd::Result<dstd::Deque<DataFrame>> in_ranges(
        DataFrame out, dstd::Vector<Batches> columns) const;
    dstd::Result<bool> next_groups(dstd::Optional<DataFrame>& out,
                                   bool has_waited);
    void queue_small();

    GroupBySpec in_;
    std::uint64_t budget_;
    dstd::Vector<int> key_idx_;
    dstd::Vector<int> value_idx_;
    // The input columns that a UDAF reads.
    dstd::Vector<int> udaf_idx_;
    dstd::Vector<AggSpec> specs_;
    // The input columns that feed a dyn aggregate, with their names less the
    // prefix.
    dstd::Vector<dstd::Pair<int, dstd::String>> dyn_columns_;
    bool rest_dyn_ = false;
    dstd::Vector<std::int32_t> sum_cols_;
    // The sum of the magnitudes of the integers in them, at most.
    double int_magnitude_ = 0.0;
    bool dyn_sums_ = false;

    // Every state is made in it, and nothing else that lives on. It stays above
    // the states, so that they go first.
    memory::PoolHandle states_;
    // A state of the specs that folds no row. It has the bindings of the UDAFs
    // from the first morsel on.
    AggStatePtr shape_;
    AggSpecBytes spec_bytes_;
    // How many times its bytes the values of a blob take when they are read.
    std::size_t blob_growth_ = 0;
    // The rows folded since the last spill, with their groups in row order;
    // null when there are none.
    AggStatePtr base_;
    // The states of the rows after those of base_, in row order.
    dstd::Vector<AggStatePtr> partials_;
    // What they took outside their cells when they were made.
    std::uint64_t partial_inner_ = 0;
    // The rows folded into base_ or on their way there, and those of the last
    // partials.
    std::int64_t base_rows_ = 0;
    std::int64_t partial_rows_ = 0;
    // Whether more than half of the rows of base_ made a group. A write leaves
    // it as it was.
    bool are_most_new_ = false;
    // The base has the rows of the first morsel and no other.
    bool is_one_morsel_ = false;
    StateBytes bytes_;  // of both, or of the states of a merge
    bool can_write_ = true;
    // Two threads must not feed the specs.
    bool serial_ = false;
    // The partial with the most cells of the last batch that made some, with an
    // equal share of what they hold outside the cells, and its rows; 0 rows
    // until then.
    Added measured_;
    std::int64_t measured_rows_ = 0;
    // The rows that are not folded, each morsel with the number of its first
    // row and its bytes when it came.
    dstd::Vector<Morsel> rows_;
    dstd::Vector<std::int64_t> row_base_;
    dstd::Vector<std::uint64_t> morsel_bytes_;
    std::uint64_t rows_in_hand_ = 0;  // their bytes
    // The rows of the first morsel that are folded, when a part of it is a
    // copy.
    std::int64_t done_ = 0;
    // The most rows that the next price reads, and what fold_work() found that
    // they bring.
    std::int64_t look_ = std::numeric_limits<std::int64_t>::max();
    Added front_;
    // The fewest rows that the step does, with their price.
    dstd::Pair<std::int64_t, std::uint64_t> least_front_;
    std::uint64_t foreseen_ = 0;  // the bytes of their partials
    std::int64_t rows_seen_ = 0;
    // An input of no row says its types with it.
    dstd::Optional<Morsel> typed_;
    // The last key of the groups to close, and those that are closed.
    dstd::Optional<std::int64_t> close_to_;
    dstd::Optional<DataFrame> closed_;

    bool any_morsel_ = false;
    bool finished_ = false;
    bool spilled_ = false;
    // With a KeyRange, what the first split divides.
    KeySpan range_;
    AggDynLayout layout_;
    bool has_layout_ = false;
    // How many groups of the base left, and the frames of the last step.
    std::size_t given_ = 0;
    dstd::Deque<DataFrame> output_;
    // Of the states on disk.
    PartForms forms_{PartForms::Meet::Hash};
    // Before the pass, whose sort asks it whether to stop.
    dstd::SharedPtr<GroupMemory> memory_;
    Pass pass_;
    dstd::Vector<Part> todo_;
    // Pieces of few groups, which leave together, and their bytes and rows.
    dstd::Vector<DataFrame> small_;
    std::size_t small_bytes_ = 0;
    std::int64_t small_rows_ = 0;
    // The pieces that leave next, in order.
    dstd::Deque<dstd::Result<DataFrame>> ready_;
};

/// The group-by of whole columns, run by a GroupByOp on this thread, which
/// writes its groups to disk when the hard cap has no room for them. The groups
/// then come in no set order. With a `budget` it writes them past that many
/// bytes, and they come in the order the rows first show them. Each key and
/// value is a column of the same rows, and a null value is one that `computed`
/// supplies, a window of rows at a time.
dstd::Result<DataFrame> group_columns(dstd::Span<const Series* const> keys,
                                      dstd::Span<const Series* const> values,
                                      dstd::Vector<AggSpec> specs,
                                      dstd::Span<const dstd::String> key_names,
                                      const AggComputed* computed = nullptr,
                                      std::uint64_t budget = 0);

/// How many times group_columns() ran since the process started. For tests: a
/// group-by that a hard cap refuses in memory raises it.
std::uint64_t group_columns_runs();

#if DFTRACER_UTILS_TEST_PROBES
/// What the group-by operators of the process did.
struct GroupByProbe {
    static constexpr std::int64_t NONE = -1;
    static constexpr std::int64_t EVERY = -2;
    static constexpr std::uint64_t ALWAYS = UINT64_MAX;
    using Count = std::atomic<std::uint64_t>;

    /// Folds of rows, counted from 0 in each run, their rows, the morsels that
    /// were cut for the room, and the times a fold sent states to disk.
    Count folds{0}, rows{0}, splits{0}, spills{0};
    /// The most times one fold asked for its room.
    Count most_asks{0};
    /// Set by a test: refuse the first `refusals` asks of this fold. The states
    /// go to disk, and with none it gets its least, or an error with ALWAYS.
    std::atomic<std::int64_t> refuse_at{NONE};
    Count refusals{0};
    /// Set by a test: send the states to disk after this fold.
    std::atomic<std::int64_t> spill_at{NONE};

    Count runs{0};
    /// Partial states folded, and the most bytes a batch held of them.
    Count partials{0}, most_partial_bytes{0};
    /// The most bytes that the states of an operator held after a batch, and
    /// the bytes that states left behind when their operator ended.
    Count most_held{0}, left_bytes{0};
    /// States written to disk, and the most that were in flight at once.
    Count states_written{0}, writing{0}, most_writing{0};
    /// The room the last write asked under a hard cap.
    Count split_room{0};
    /// Batches of two or more pieces of a state made at once, and the most
    /// bytes of pieces and blobs that one made.
    Count piece_batches{0}, most_piece_bytes{0};
    /// The room the last write asked for such a batch under a hard cap.
    Count batch_room{0};
    // The highest price of the pieces of one such batch.
    Count batch_price{0};
    /// Groups written in slices, their slices, and the longest blob read back.
    Count sliced_groups{0}, slices{0}, longest_blob{0};
    /// Blobs written and read back.
    Count blobs_written{0}, blobs_read{0};
    /// Reads whose states took more than their price.
    Count reads_past_price{0};
    /// Parts whose values or points went to a sort on disk, and the runs of the
    /// sorts that ended.
    Count sorted_parts{0}, sorted_runs{0};
    /// The splits a part may take, below 0 for the default, and the bytes of
    /// the sort and of a piece, 0 for the default.
    std::atomic<int> max_depth{-1};
    Count sort_bytes{0}, piece_limit{0};
    /// Set by a test: the next asks for the room of an output that get none.
    std::atomic<int> refused_outputs{0};
    /// Set by a test: the next asks for the room of a merge that send states to
    /// disk.
    std::atomic<int> refused_merges{0};
    /// Set by a test: the next asks for the room of a sample of keys that get
    /// none.
    std::atomic<int> refused_samples{0};
    /// Set by a test: the room that an output gets past its least, 0 for no
    /// limit.
    Count output_room{0};
    /// Set by a test: a refused eager group-by does not go to disk.
    std::atomic<bool> no_disk{false};
};
GroupByProbe& group_by_probe();
#endif

}  // namespace dftracer::utils::dataframe::ops

#endif  // DFTRACER_UTILS_DATAFRAME_OPS_GROUP_BY_H
