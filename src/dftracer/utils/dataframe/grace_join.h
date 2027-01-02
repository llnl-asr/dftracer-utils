// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H
#define DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H

#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/join.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/deque.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

namespace dftracer::utils::dataframe {

/// A frame, or nothing at the end, or an error.
using FrameResult = dstd::Result<dstd::Optional<DataFrame>>;

/// `parts` as one frame: vertically when they share names and types, else
/// diagonally.
dstd::Result<DataFrame> merge_morsels(dstd::Vector<DataFrame>& parts);

/// The right-side rows a cross join has spooled since the process started. For
/// tests: a cross join whose right side is over a quarter of its budget
/// raises it by the right side's row count, one that fits does not.
std::uint64_t cross_join_spooled_rows();

/// The right-side blocks GraceJoin has read block by block since the process
/// started (for a Nest join, the key groups it has joined one pass each). For
/// tests: a partition that one key fills raises it.
std::uint64_t grace_join_blocks();

#if DFTRACER_UTILS_TEST_PROBES
/// The spooled rows that a split or a nest has read back.
extern std::atomic<std::uint64_t> g_grace_rows_read;
/// The first partitions with a side on disk when their join starts.
extern std::atomic<std::uint64_t> g_grace_disk_part_count;
/// The partitions that were split again, and the indexes made of right rows.
extern std::atomic<std::uint64_t> g_grace_split_count;
extern std::atomic<std::uint64_t> g_grace_index_count;
/// Stands for the bytes of a page of left marks when it is not 0, and the pages
/// that were written.
extern std::atomic<std::uint64_t> g_grace_mark_page_bytes;
extern std::atomic<std::uint64_t> g_grace_mark_writes;
#endif

/// A join whose right side does not fit the memory budget. Both sides are split
/// by a hash of the value key into partitions on disk. Each one is joined in
/// memory, or block by block when no split cuts it. The rows and the columns
/// are those of the in-memory join, in the order of the partitions.
///
/// Call add_right() for every right morsel, add_left() for every left one,
/// start(), then next() until it gives nothing. Not thread-safe, and not for a
/// cross join, which has no key.
class GraceJoin final : public Offer {
   public:
    /// Gives an @ref ErrorCode::InvalidArgument error for an uneven or empty
    /// key list and an @ref ErrorCode::NotFound error for a key column that
    /// a side lacks. `right_bytes` is the size of the right side when that is
    /// known, else 0: the number of parts follows it. All that the join holds
    /// asks `loop`, whose offer has to add what this one holds and must outlive
    /// it. With none it has a loop of its own.
    static dstd::Result<dstd::UniquePtr<GraceJoin>> make(
        dstd::Vector<dstd::String> left_names,
        dstd::Vector<dstd::String> right_names,
        dstd::Vector<dstd::String> left_on, dstd::Vector<dstd::String> right_on,
        JoinHow how, dstd::String suffix, std::uint64_t budget,
        bool nulls_equal = false, std::uint64_t right_bytes = 0,
        StepLoop* loop = nullptr);

    /// Use @ref make; the key positions are those it resolved.
    GraceJoin(dstd::Vector<dstd::String> left_names,
              dstd::Vector<dstd::String> right_names,
              dstd::Vector<dstd::String> left_on,
              dstd::Vector<dstd::String> right_on, JoinHow how,
              dstd::String suffix, std::uint64_t budget, bool nulls_equal,
              std::uint64_t right_bytes, dstd::Vector<std::size_t> left_key,
              dstd::Vector<std::size_t> right_key, StepLoop* loop);

    /// Gives an @ref ErrorCode::InvalidArgument error when the column names
    /// differ from those of the first right morsel. After an error of an add
    /// each later call gives that error, as rows are missing.
    dstd::Result<void> add_right(const DataFrame& right);

    dstd::Result<void> add_left(const DataFrame& left);

    /// As the two above, for a caller that can wait for the room that other
    /// queries hold. The rows must outlive the task.
    coro::CoroTask<dstd::Result<void>> take_right(const DataFrame& right);
    coro::CoroTask<dstd::Result<void>> take_left(const DataFrame& left);

    /// The memory of the small pieces of both sides that wait for a write.
    std::uint64_t waiting_bytes() const noexcept;
    /// Writes them. After start() the first reader of a part does it.
    dstd::Result<void> write_waiting();
    /// What its loop counts, in memory and promised.
    std::uint64_t resident_bytes() const noexcept { return loop_.bytes(); }

    Holder::Room held() const noexcept override;
    bool is_settled() const noexcept override { return top_.empty(); }
    std::uint64_t next_spill() const noexcept override {
        return waiting_bytes();
    }
    dstd::Result<void> spill() override;

    /// `left_templates` gives one column per left name, read for its type,
    /// for the unmatched right rows of a right or outer join.
    void start(dstd::Vector<Series> left_templates);

    /// After an error each later call gives that error, as rows are missing.
    coro::CoroTask<FrameResult> next(std::int64_t max_rows);

   private:
    struct Part {
        explicit Part(const dstd::SharedPtr<spill::RunFiles>& run_files)
            : files(run_files), right(0, files), left(0, files) {}
        dstd::SharedPtr<spill::RunFiles> files;
        spill::Spool right;
        spill::Spool left;
        // Of the keys of its right rows, those with no key left out.
        std::uint64_t least_hash = std::numeric_limits<std::uint64_t>::max();
        std::uint64_t most_hash = 0;
    };
    struct Work {
        dstd::UniquePtr<Part> part;
        int level = 0;
        bool blocks = false;  // a split cannot cut it: join it block by block
    };
    /// Right rows of a nest: the right side of the partition, or some of its
    /// key groups.
    struct NestRun {
        // Null for the right side of the partition.
        dstd::UniquePtr<spill::Spool> rows;
        int level = 0;          // the seed that splits its keys
        bool is_group = false;  // one group: all its rows are joined at once
    };
    /// The key groups of a run, about a block each, by the hash of the key.
    struct NestGroups {
        static constexpr std::uint32_t NONE =
            std::numeric_limits<std::uint32_t>::max();
        // `votes` is the majority vote of Boyer and Moore, weighted by bytes:
        // the rows of `hash` hold at least `votes`, all others at most
        // `bytes - votes`. The algorithm only, no code is taken:
        // https://www.cs.utexas.edu/~moore/best-ideas/mjrty/
        struct Bucket {
            std::uint64_t bytes = 0;
            std::uint64_t hash = 0;
            std::uint64_t votes = 0;
            std::uint32_t group = NONE;  // of the rows of every other hash
            std::uint32_t alone = NONE;  // of the rows of `hash`
        };
        dstd::Vector<Bucket> buckets;
        // Per group: some keys that are over a block only together, to be
        // split again.
        dstd::Vector<std::uint8_t> mixed;
        // Per group: what its rows take at most.
        dstd::Vector<std::uint64_t> sizes;
        int level = 0;
        std::uint64_t rows = 0;
        std::uint64_t bytes = 0;

        void reset(int seed);
        void add(std::uint64_t hash, std::uint64_t row_bytes);
        void pack(std::uint64_t limit);
        // Whether each group is read out of the run, or is written to a file
        // first.
        bool is_reread() const;
        std::uint32_t count() const {
            return static_cast<std::uint32_t>(mixed.size());
        }
        std::uint32_t of(std::uint64_t hash) const;
    };
    // One bit for each left row of a partition joined block by block: whether a
    // block matched it. All are in memory, or one page is and the others are in
    // two files: a pass over the left rows reads the pages of the last pass
    // from one and writes its own to the other.
    class LeftMarks {
       public:
        static std::uint64_t page_bytes() noexcept;
        static std::uint64_t bytes_for(std::int64_t rows) noexcept;

        dstd::Result<void> start(std::int64_t rows, bool on_disk);
        std::uint64_t resident_bytes() const noexcept {
            return bits_.capacity();
        }
        // How many of the `n` rows from `row` on are in its page.
        std::int64_t in_page(std::int64_t row, std::int64_t n) const noexcept;
        // Goes to the page of `row`. The rows of a pass come in order.
        dstd::Result<void> turn_to(std::int64_t row);
        // Of rows in the page that turn_to() went to.
        void set(std::int64_t row, dstd::Span<const std::uint8_t> matched);
        bool is_set(std::int64_t row) const noexcept;
        // Goes back to the first row once all pages were turned.
        dstd::Result<void> end_pass();
        // From here on the passes only read.
        void stop_writing() noexcept { next_.reset(); }

       private:
        std::uint64_t held_bytes() const noexcept;
        dstd::Result<void> write_page();
        dstd::Result<void> read_page();

        dstd::RawBuffer<std::uint8_t> bits_;
        dstd::UniquePtr<common::SpillFile> last_;
        dstd::UniquePtr<common::SpillFile> next_;
        std::uint64_t bytes_ = 0;  // of all rows
        std::int64_t page_rows_ = 1;
        std::int64_t page_ = 0;
    };
    struct Current {
        dstd::UniquePtr<Part> part;
        dstd::Optional<HashJoin> join;
        std::uint64_t share = 0;  // the bytes that one output piece may gather
        dstd::UniquePtr<Cursor> left;
        dstd::Optional<DataFrame> left_rows;  // the left morsel being probed
        std::int64_t left_at = 0;             // its next row
        dstd::Optional<DataFrame> piece;      // its rows from there, probed
        ProbePlace place;                     // where the probe of them is
        std::int64_t left_base = 0;           // its first row in the partition
        FlushPlace flushed;                   // the unmatched right rows given
        double expansion = 1.0;               // output rows per left row seen
        std::uint64_t out_row_bytes = 0;      // bytes per output row seen
        // Block by block only.
        bool blocks = false;
        bool right_only = false;        // no left row: each block is unmatched
        dstd::UniquePtr<Cursor> right;  // the right spool, read in blocks
        dstd::Vector<DataFrame> block;  // the last rows read from it
        std::int64_t block_at = 0;      // the first of them not joined yet
        std::int64_t block_end = 0;
        // The most rows that found room at once.
        std::int64_t block_step = std::numeric_limits<std::int64_t>::max();
        LeftMarks marks;  // for defers_left()
        // Per row of `piece`: this block matched it.
        dstd::RawBuffer<std::uint8_t> matched;
        // Nest only: the right rows left to join, the last ones next, and the
        // run whose groups are joined now.
        dstd::Vector<NestRun> runs;
        NestRun run;
        NestGroups groups;
        std::uint32_t group = 0;  // its next group
        bool last_pass = false;   // probing done: the deferred left rows leave
    };
    // The first right row of each key, for a join that reads_heads().
    struct Heads;
    template <class PartOf, class SpoolOf>
    class Splitter;

    using Parts = dstd::Vector<dstd::UniquePtr<Part>>;

    // Keeps the first error and frees all else.
    void fail(const dstd::Error& error) noexcept;
    // Its own budget, or the less that the loop has.
    std::uint64_t bound() const noexcept {
        return std::min(loop_.bound(), budget_);
    }
    // What the holder gives to an operation alone, also past a tiny budget.
    std::uint64_t most_room() const noexcept;
    // What all steps hold from here on: `in_hand` bytes of rows and indexes,
    // and a promise of `work` bytes.
    void keep(std::uint64_t in_hand, std::uint64_t work = 0) noexcept;

    // The files of a new split, of so many spools.
    dstd::SharedPtr<spill::RunFiles> make_files(std::size_t spools);
    Parts make_parts(std::size_t n);
    dstd::Result<void> start_add(const DataFrame& rows, bool right_side);
    dstd::Result<void> end_add(dstd::Result<void> added);
    dstd::Result<void> add(const DataFrame& rows, bool right_side);
    coro::CoroTask<dstd::Result<void>> take(const DataFrame& rows,
                                            bool right_side);
    dstd::Result<void> prepare_right(const DataFrame& right);
    dstd::Result<void> check_left(const DataFrame& left);
    auto splitter(const DataFrame& rows, bool right_side, int level,
                  Parts& into);
    coro::CoroTask<dstd::Result<void>> split(const DataFrame& rows,
                                             bool right_side, int level,
                                             Parts& into);
    coro::CoroTask<dstd::Result<void>> split_side(Part& part, bool right_side,
                                                  int level, Parts& into,
                                                  std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> split_part(Work work,
                                                  std::int64_t max_rows);
    dstd::Result<std::size_t> part_count(const DataFrame& some,
                                         std::uint64_t rows,
                                         std::size_t least) const;
    std::size_t build_peak(dstd::Span<const DataFrame> parts,
                           std::uint64_t bytes, JoinIndex& index) const;
    coro::CoroTask<FrameResult> next_frame(
        Cursor& from, std::uint64_t largest,
        dstd::Span<const dstd::SharedString> names, std::int64_t max_rows);
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> read_right(
        spill::Spool& from, std::int64_t max_rows, std::uint64_t room);
    DataFrame empty_right() const;
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> right_block(
        std::int64_t max_rows);
    bool reads_heads() const;
    coro::CoroTask<dstd::Result<void>> add_heads(Heads& heads,
                                                 const DataFrame& rows);
    coro::CoroTask<dstd::Result<void>> start_heads(std::int64_t max_rows);
    spill::Spool& run_rows() const;
    coro::CoroTask<dstd::Result<void>> assign_groups(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> write_groups(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<dstd::Vector<DataFrame>>> read_group(
        std::uint32_t group, std::int64_t max_rows);
    coro::CoroTask<dstd::Result<bool>> next_group(dstd::Vector<DataFrame>& rows,
                                                  std::int64_t max_rows);
    coro::CoroTask<dstd::Result<bool>> next_right_block(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<bool>> next_unmatched(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<bool>> next_block(std::int64_t max_rows);
    std::uint64_t probe_share() const;
    void drop_join() noexcept;
    coro::CoroTask<dstd::Result<bool>> build(dstd::Vector<DataFrame> parts,
                                             bool can_cut);
    bool gives_rows(const Part& part) const;
    coro::CoroTask<dstd::Result<bool>> start_whole(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> start_part(Work work,
                                                  std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> start_deferred();
    void finish_part() noexcept;
    coro::CoroTask<FrameResult> next_rows(std::int64_t max_rows);
    bool has_left_rows() const;
    coro::CoroTask<dstd::Result<bool>> next_left_rows(std::int64_t max_rows);
    coro::CoroTask<dstd::Result<void>> start_marks();
    coro::CoroTask<dstd::Result<void>> start_matched(std::int64_t rows);
    coro::CoroTask<FrameResult> probe_left(std::int64_t max_rows);
    coro::CoroTask<FrameResult> deferred_left(std::int64_t max_rows);

    dstd::Vector<dstd::SharedString> left_names_;
    dstd::Vector<dstd::SharedString> right_names_;
    dstd::Vector<dstd::String> left_on_;
    dstd::Vector<dstd::String> right_on_;
    dstd::Vector<std::size_t> left_key_;
    dstd::Vector<std::size_t> right_key_;
    JoinHow how_;
    dstd::String suffix_;
    bool nulls_equal_ = false;
    std::uint64_t right_bytes_ = 0;
    std::uint64_t budget_;
    // Declared first, so it goes after all that counts against it.
    dstd::Optional<StepLoop> own_loop_;
    StepLoop& loop_;
    std::uint64_t in_hand_ = 0;
    std::uint64_t frame_bytes_ = 0;  // of the morsel that next_frame() gave
    std::uint64_t work_ = 0;
    // The files of the splits whose parts are not all joined, by level.
    dstd::Vector<dstd::SharedPtr<spill::RunFiles>> levels_;
    Parts top_;
    dstd::Deque<Work> queue_;
    dstd::Optional<Current> cur_;
    dstd::Optional<dstd::Error> failure_;
    dstd::Optional<DataFrame> right_template_;
    dstd::Vector<Series> left_templates_;
    dstd::Vector<Field> left_fields_;
    // The left keys whose types were checked last.
    dstd::Vector<DataType> checked_left_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_GRACE_JOIN_H
