// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_STEP_LOOP_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_STEP_LOOP_H

#include <dftracer/utils/common/test_probes.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/function_ref.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <cstdint>

namespace dftracer::utils::dataframe {

#if DFTRACER_UTILS_TEST_PROBES
/// Refuses the ask of this number from now on, and is 0 once it came.
extern std::atomic<std::int64_t> g_refused_ask;
#endif

/// What an operation holds in memory and can write to disk for a @ref StepLoop.
class Offer {
   public:
    virtual Holder::Room held() const noexcept = 0;
    /// Whether no state grows from here on, as for @ref Holder::settle.
    virtual bool is_settled() const noexcept = 0;
    /// What the next @ref spill frees, and 0 when there is nothing to write.
    virtual std::uint64_t next_spill() const noexcept = 0;
    /// Called only when next_spill() is not 0. An offer whose write waits for
    /// room takes the data off offer here, and its price then gives none.
    virtual dstd::Result<void> spill() = 0;

   protected:
    ~Offer() = default;
};

/// Asks a @ref Holder for the steps of one operation, and does what its answers
/// say: a spill, a wait or an error. For one thread at a time.
class StepLoop {
   public:
    /// What the next step takes.
    struct Ask {
        /// The bytes without which it cannot go on, and those of all the work
        /// in hand.
        std::uint64_t least = 0;
        std::uint64_t want = 0;
        /// For the error when there is no room.
        dstd::StringView what;
#if DFTRACER_UTILS_TEST_PROBES
        /// Set by a test: it finds no room. What is on offer goes to disk. With
        /// nothing there it gets its least, or an error with Always.
        enum class Refusal : std::uint8_t { None, Once, Always };
        Refusal refusal = Refusal::None;
#endif
    };
    /// Gives none when there is no step left.
    using Price = dstd::FunctionRef<dstd::Result<dstd::Optional<Ask>>()>;

    /// `name`, `budget` and `probe` are as for @ref Holder. `offer` must
    /// outlive the loop. Who gives `can_wait` awaits @ref run.
    StepLoop(dstd::StringView name, std::uint64_t budget, Offer& offer,
             bool can_wait,
             Holder::CanSpill probe = common::detail::has_spill_disk)
        : holder_(name, budget, probe), offer_(offer), can_wait_(can_wait) {}

    /// Asks for the bytes of `price`. After a spill, or when no disk was found,
    /// the step has another price, so it asks for that one. Gives what it got:
    /// do the step with it, then @ref hold. Gives none when `price` did, or
    /// when it must wait: then ask again as run() says. When `has_waited` it is
    /// an error to wait once more.
    dstd::Result<dstd::Optional<std::uint64_t>> step(Price price,
                                                     bool has_waited);
    /// Asks for room for rows that are made next, `least` of the `want` bytes
    /// once no spill can give more. Gives none when it must wait, as step().
    dstd::Result<dstd::Optional<std::uint64_t>> room(std::uint64_t least,
                                                     std::uint64_t want,
                                                     dstd::StringView what,
                                                     bool has_waited);
    /// The same for a caller that can wait. Gives what it got.
    coro::CoroTask<dstd::Result<std::uint64_t>> take(std::uint64_t least,
                                                     std::uint64_t want,
                                                     dstd::StringView what);
    /// Calls `go_on(has_waited)` until that is true, and waits after each false
    /// until other queries leave room for the last step.
    coro::CoroTask<dstd::Result<void>> run(
        dstd::Function<dstd::Result<bool>(bool)> go_on);
    /// Spills once when another query waits for what is on offer.
    dstd::Result<void> answer_request();
    /// The error of a query that must end, for work that asks for nothing.
    dstd::Result<void> check_stop(dstd::StringView what) const {
        if (holder_.should_stop()) return holder_.refused(what);
        return {};
    }
    /// Whether another query waits for what is on offer.
    bool has_request() noexcept { return holder_.has_request(); }

    /// As @ref Holder::add_spare: room for work that can also be left out.
    bool add_spare(std::uint64_t bytes) noexcept {
        return holder_.add_spare(bytes);
    }
    void drop_spare(std::uint64_t bytes) noexcept { holder_.drop_spare(bytes); }

    /// Call it after each step: tells the holder what the offer holds now.
    void hold() noexcept;
    void raise_budget(std::uint64_t least) noexcept {
        holder_.raise_budget(least);
    }

    /// For the code that does the work: it counts its memory against this.
    const memory::Reservation& promise() noexcept { return holder_.promise(); }
    /// Whether the promise covers the write of what is on offer.
    bool pays_writes() const noexcept { return !holder_.knows_no_disk(); }
    /// Whether a spill can leave memory. The first call looks for a disk.
    bool can_spill() noexcept { return holder_.can_spill(); }
    std::uint64_t bound() const noexcept { return holder_.bound(); }
    std::uint64_t bytes() const noexcept { return holder_.bytes(); }
    /// The bytes that a step waits for while a spill makes room.
    std::uint64_t waiting() const noexcept { return least_; }
    /// The work of the last hold().
    std::uint64_t kept_work() const noexcept { return work_; }
    /// What room() gave since the last hold().
    std::uint64_t given() const noexcept { return given_; }

   private:
    dstd::Result<Reply> ask_once(const Ask& ask, bool has_waited);
    dstd::Result<Reply> spill();

    Holder holder_;
    Offer& offer_;
    std::uint64_t work_ = 0;
    std::uint64_t least_ = 0;
    std::uint64_t given_ = 0;
    bool can_wait_;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_STEP_LOOP_H
