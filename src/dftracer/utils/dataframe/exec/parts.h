// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H

#include <dftracer/utils/dataframe/batch_ops.h>
#include <dftracer/utils/dataframe/dataframe.h>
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
/// unlinked spill file, where files can be mapped. Nested columns stay in
/// memory.
class PartHolder {
   public:
    explicit PartHolder(std::uint64_t budget)
        : budget_(CAN_MAP_FILES ? budget : memory::NO_SPILL_BUDGET) {}

    /// A part that goes to the file is made flat first. An OutOfMemory error
    /// names the operation `who`, when it is not empty. `place` is that of the
    /// rows in the result (see Morsel::place), -1 for rows that come after
    /// those before them. A part of no rows needs none.
    dstd::Result<void> add(DataFrame&& df, dstd::StringView who = {},
                           std::int64_t place = -1);
    /// The parts by their places, or as they came when they have none.
    dstd::Vector<DataFrame> take();
    /// Whether a part went to the file.
    bool spilled() const { return file_ != nullptr; }

   private:
    struct Part {
        DataFrame df;
        std::int64_t place;
    };

    std::uint64_t budget_;
    dstd::Vector<Part> parts_;
    dstd::UniquePtr<spill::PartFile> file_;
    std::uint64_t held_ = 0;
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
/// in memory for that column only. Join each column one time, then finish.
class PartJoin {
   public:
    /// At least two parts. Under a hard cap the join is admitted first, and the
    /// OutOfMemory error comes back when the room is not there.
    static dstd::Result<PartJoin> make(dstd::Vector<DataFrame> parts);

    std::size_t num_columns() const { return out_.columns.size(); }
    /// Safe to call for different columns at once.
    void join(std::size_t c);
    dstd::Result<DataFrame> finish();

   private:
    PartJoin(dstd::Vector<DataFrame> parts, ConcatPlan plan,
             memory::Reservation room);

    memory::Reservation room_;
    dstd::Vector<DataFrame> parts_;
    ConcatPlan plan_;
    DataFrame out_;
    dstd::Vector<dstd::Optional<dstd::Error>> failed_;
};

/// The parts as one frame, joined on this thread. No part gives an empty frame.
dstd::Result<DataFrame> join_parts_now(dstd::Vector<DataFrame> parts);

/// The parts of `held` as the result of an op on a frame in memory: flat
/// columns while they fit its budget, else @ref join_parts_now. `who` is as for
/// @ref try_concat.
dstd::Result<DataFrame> join_held(PartHolder held, dstd::StringView who);

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_PARTS_H
