// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_EXEC_EAGER_H
#define DFTRACER_UTILS_DATAFRAME_EXEC_EAGER_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/exec/parts.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/step_loop.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <utility>

namespace dftracer::utils::dataframe::exec {

#if DFTRACER_UTILS_TEST_PROBES
/// The operations on tables in memory that ran as a stream.
extern std::atomic<std::uint64_t> g_eager_streams;
#endif

/// The memory that an operation on tables in memory makes: tables, lists and
/// output pieces, but not its operands. None of it can go to disk, so past the
/// budget there is no room, and @ref run_eager starts again as a stream. With
/// no budget or no disk only the hard limit refuses. It never waits. The first
/// bytes are free, so that a few rows do not pay for the account.
class EagerWork final : Offer {
   public:
    /// `name` must outlive it. `budget` is as for @ref Holder.
    EagerWork(dstd::StringView name, std::uint64_t budget);

    /// Counts from the first byte when the operation may make more than the
    /// free bytes. Without this the account starts once they are used.
    void expect(std::uint64_t most) noexcept;
    bool is_counted() const noexcept { return loop_.has_value(); }
    /// Asks for between `least` and `want` bytes more and gives what it got.
    dstd::Result<std::uint64_t> take(std::uint64_t least, std::uint64_t want,
                                     dstd::StringView what);
    dstd::Result<void> take(std::uint64_t bytes, dstd::StringView what);
    /// What was taken is made: `data` bytes are in memory now.
    void hold(std::uint64_t data) noexcept;
    std::uint64_t data() const noexcept { return data_; }
    /// What the budget still has, memory::NO_SPILL_BUDGET with none.
    std::uint64_t left() const noexcept;
    /// Whether the operation can run as a stream that writes to disk.
    bool can_stream() noexcept { return has_budget_ && loop().can_spill(); }
    /// Whether take() found no room and a stream can do with less.
    bool needs_stream() noexcept { return is_short_ && can_stream(); }
    /// The bytes of an output piece, for a result that is cut.
    std::uint64_t piece_bytes() const noexcept;
    /// For the code that does the work: it counts its memory against this. Null
    /// when nothing is counted yet.
    const memory::Reservation* promise() noexcept {
        return loop_ ? &loop_->promise() : nullptr;
    }

    /// Adds `value` to `to` and asks for the bytes of its growth. False when
    /// there is no room, with the error in `refused`.
    template <class T>
    bool push(TaskRefusals& refused, dstd::RawBuffer<T>& to, const T& value) {
        if (to.size() == to.capacity() &&
            !refused.granted(make_room(to, to.size() + 1)))
            return false;
        to.push_back(value);
        return true;
    }
    /// Asks for room for `n` values in `to`, and twice what it had at least.
    template <class T>
    dstd::Result<void> make_room(dstd::RawBuffer<T>& to, std::size_t n) {
        constexpr std::size_t FEWEST = 64;
        if (n <= to.capacity()) return {};
        const std::uint64_t had = to.capacity() * sizeof(T);
        n = std::max({n, 2 * to.capacity(), FEWEST});
        DFTRACER_UTILS_TRY_VOID(take(n * sizeof(T), "list its rows"));
        DFTRACER_UTILS_TRY_VOID(to.try_reserve(n));
        hold(data_ + n * sizeof(T) - had);
        return {};
    }

    /// `parts` as the result: flat columns while there is room for them beside
    /// the parts.
    dstd::Result<DataFrame> join(PartHolder parts);

   private:
    Holder::Room held() const noexcept override { return {data_, 0, 0}; }
    bool is_settled() const noexcept override { return false; }
    std::uint64_t next_spill() const noexcept override { return 0; }
    dstd::Result<void> spill() override { return {}; }
    StepLoop& loop() noexcept;
    std::uint64_t used() const noexcept { return data_ + given_; }

    dstd::StringView name_;
    std::uint64_t budget_;
    std::uint64_t free_;
    std::uint64_t data_ = 0;
    // What take() gave since the last hold(). The account sees the part of the
    // free bytes at the next one.
    std::uint64_t given_ = 0;
    bool has_budget_;
    bool is_short_ = false;
    dstd::Optional<StepLoop> loop_;
};

/// The rows of `plan` in the order that the operation in memory gives, run on
/// this thread. Its budget is set, and it reads `batch` rows at a time.
dstd::Result<DataFrame> run_streamed(const LazyFrame& plan, std::int64_t batch);

/// The plan over `frame`, without its index, under `budget`.
LazyFrame streamed(const DataFrame& frame, std::uint64_t budget);

/// The rows of `frame` in a batch of a stream under `budget`.
std::int64_t batch_rows(const DataFrame& frame, std::uint64_t budget);

/// Joins `left` and `right` by `in_memory(EagerWork&)`, a Result<DataFrame>.
/// When an ask of that finds no room, by the stream of `compose(LazyFrame,
/// LazyFrame)`, a LazyFrame that gives the same rows. Check the arguments
/// before, so both ways refuse them in the same words.
template <class InMemory, class Compose>
dstd::Result<DataFrame> run_eager(dstd::StringView name, const DataFrame& left,
                                  const DataFrame& right, std::uint64_t budget,
                                  InMemory&& in_memory, Compose&& compose) {
    {
        EagerWork work(name, budget);
        auto out = in_memory(work);
        if (out || !work.needs_stream()) return out;
    }
    const LazyFrame plan =
        compose(streamed(left, budget), streamed(right, budget));
    return named(name, run_streamed(plan, std::min(batch_rows(left, budget),
                                                   batch_rows(right, budget))));
}

}  // namespace dftracer::utils::dataframe::exec

#endif  // DFTRACER_UTILS_DATAFRAME_EXEC_EAGER_H
