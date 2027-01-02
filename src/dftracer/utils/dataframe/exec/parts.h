// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H

#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/common/spill_file.h>
#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/budget_share.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/spill.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe::exec {

#if defined(__EMSCRIPTEN__)
// mmap there reads the file into memory once and shows no later write.
inline constexpr bool CAN_MAP_FILES = false;
#else
inline constexpr bool CAN_MAP_FILES = true;
#endif

/// The first part that would exceed `budget` and all later parts share one
/// unlinked spill file, where files can be mapped. See spill::PartFile::append
/// for what stays in memory. Each part stays there when no spill can leave it.
class PartHolder {
   public:
    /// `can_spill` is as for @ref Holder.
    explicit PartHolder(
        std::uint64_t budget,
        Holder::CanSpill can_spill = common::detail::has_spill_disk)
        : budget_(CAN_MAP_FILES ? budget : memory::NO_SPILL_BUDGET),
          can_spill_(can_spill),
          counts_(budget_ != memory::NO_SPILL_BUDGET),
          piece_bytes_(counts_ ? std::min(budget_ / share::SMALL,
                                          spill::spool_write_bytes())
                               : 0) {}

    /// A part that goes to the file is made flat first. Small parts with no
    /// place wait, and are joined when they and their column headers, which can
    /// be the most of it, take much of the budget. An OutOfMemory error
    /// names the operation `who`, when it is not empty. `place` is that of the
    /// rows in the result (see Morsel::place), -1 for rows that come after
    /// those before them. A part of no rows needs none.
    dstd::Result<void> add(DataFrame&& df, dstd::StringView who = {},
                           std::int64_t place = -1);
    /// The parts by their places, or as they came when they have none.
    dstd::Vector<DataFrame> take();
    /// Whether the parts passed the budget, in the file or in memory.
    bool is_over_budget() const { return is_over_budget_; }
    /// The bytes of the parts in memory. None without a budget.
    std::uint64_t held_bytes() const { return held_ + small_bytes_; }
    std::size_t size() const { return parts_.size() + small_.size(); }

   private:
    struct Part {
        DataFrame df;
        std::int64_t place;
    };

    dstd::Result<void> keep(DataFrame&& df, dstd::StringView who,
                            std::int64_t place);
    /// Makes the first of `parts` all of them, `data` bytes. False, with the
    /// same rows in each part, when there is no room for that.
    static bool join_small(dstd::Span<DataFrame> parts, std::uint64_t data);
    /// Keeps the parts that wait, joined once they are many for the budget.
    dstd::Result<void> keep_small(dstd::StringView who);
    std::uint64_t small_most() const { return budget_ / share::CHUNK; }

    std::uint64_t budget_;
    Holder::CanSpill can_spill_;
    bool counts_;
    /// The data of a part that does not wait, and of some joined ones.
    std::uint64_t piece_bytes_;
    /// The data of those that wait and their column headers.
    std::uint64_t small_bytes_ = 0;
    dstd::Vector<DataFrame> small_;
    dstd::Vector<Part> parts_;
    dstd::UniquePtr<spill::PartFile> file_;
    std::uint64_t held_ = 0;
    bool is_over_budget_ = false;
    spill::BufferExtents seen_;
};

/// Adds `rows` rows to `to` in slices of at most `most` rows. `make(from, n)`
/// gives the frame of the `n` rows at `from` as a Result<Optional<DataFrame>>.
/// No frame asks for half the rows, which one row must not do. `who` is as for
/// @ref PartHolder::add.
template <class Make>
dstd::Result<void> add_slices(PartHolder& to, std::int64_t rows,
                              std::int64_t most, dstd::StringView who,
                              Make&& make) {
    for (std::int64_t from = 0; from < rows;) {
        std::int64_t n = std::min(most, rows - from);
        auto part = make(from, n);
        while (part && !*part) part = make(from, n /= 2);
        if (!part) return part.error();
        auto added = to.add(std::move(**part), who);
        if (!added) return added;
        from += n;
    }
    return {};
}

/// The join of the parts of one result, a chunk of each column for each part.
/// The parts reach ConcatPlan as they arrived and it aligns them to the output
/// schema, so a part that needs a type conversion or a null fill is copied back
/// in memory for that column only. Where text in a file has 32-bit offsets in
/// one part and 64-bit ones in another, only the offsets are written again (see
/// spill::PartFile::widen_offsets). Join each column one time, then finish.
class PartJoin {
   public:
    /// Safe to call on several threads at once.
    using StopCheck = common::SpillFile::StopCheck;

    /// At least two parts. Under a hard cap the join is admitted first, and the
    /// OutOfMemory error comes back when the room is not there. `stop` is asked
    /// once a block of the offsets that are written again, and its error is
    /// that of the join.
    static dstd::Result<PartJoin> make(dstd::Vector<DataFrame> parts,
                                       StopCheck stop = {});

    std::size_t num_columns() const { return out_.columns.size(); }
    /// Safe to call for different columns at once.
    void join(std::size_t c);
    dstd::Result<DataFrame> finish();

   private:
    PartJoin(dstd::Vector<DataFrame> parts, ConcatPlan plan,
             memory::Reservation room, StopCheck stop);

    memory::Reservation room_;
    dstd::Vector<DataFrame> parts_;
    ConcatPlan plan_;
    DataFrame out_;
    dstd::Vector<dstd::Optional<dstd::Error>> failed_;
    StopCheck stop_;
};

/// The parts as one frame, joined on this thread. No part gives an empty frame.
/// `stop` is as for @ref PartJoin::make.
dstd::Result<DataFrame> join_parts_now(dstd::Vector<DataFrame> parts,
                                       PartJoin::StopCheck stop = {});

/// The parts of `held` as the result of an op on a frame in memory: flat
/// columns while they fit its budget, else @ref join_parts_now. `who` is as for
/// @ref try_concat.
dstd::Result<DataFrame> join_held(PartHolder held, dstd::StringView who);

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
