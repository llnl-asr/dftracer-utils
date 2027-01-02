// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_HOLDER_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_HOLDER_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dataframe/internal/query_run.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

/// What an operation does after it asked for memory.
enum class Answer : std::uint8_t {
    /// Go on: the bytes of the reply are promised.
    Yes,
    /// Write state to disk, tell @ref Holder::hold and ask again.
    Spill,
    /// Neither memory nor a spill can help: end with @ref Holder::refused.
    Refused,
    /// Other queries hold the memory: await @ref Holder::wait with the same
    /// least size, then ask again. Who cannot wait takes it as Refused.
    Wait,
};

struct Reply {
    Answer answer;
    /// What was promised, or about what a spill must free.
    std::uint64_t bytes;
};

/**
 * @brief The one place where a stateful operation asks for memory.
 *
 * Data in memory counts as held, work that is still to come as a promise, both
 * in the pool of the query that was current at construction. ask() never waits,
 * as only wait() does, and may pass the budget by a little when that is the
 * only way to go on. The hard limit is never passed. For one thread at a time.
 */
class Holder final : public memory::detail::Reclaimer {
   public:
    /// What an operation may always take, also past a smaller budget.
    static constexpr std::uint64_t LEAST_FLOOR = std::uint64_t{64} << 10;
    /// The same under a large budget, of which it is an eighth at most.
    static constexpr std::uint64_t MOST_FLOOR = std::uint64_t{1} << 20;

    /// Whether a spill can leave memory. Asked once, before the first spill.
    using CanSpill = bool (*)();

    /// The bytes of an operation now, as totals.
    struct Room {
        /// The data in memory.
        std::uint64_t resident = 0;
        /// The part of `resident` that a spill frees.
        std::uint64_t spillable = 0;
        /// What the steps to come still take of the promise.
        std::uint64_t work = 0;
    };

    /// `name` must outlive the holder. With a `budget` of 0 or
    /// memory::NO_SPILL_BUDGET only the hard limit counts, and neither the
    /// budget of the process nor the limit of the query.
    Holder(dstd::StringView name, std::uint64_t budget,
           CanSpill probe = common::detail::has_spill_disk);
    Holder(const Holder&) = delete;
    Holder& operator=(const Holder&) = delete;

    /// Makes the budget of the operation `least` bytes when it is less. The
    /// limits of the query and of the process stay.
    void raise_budget(std::uint64_t least) noexcept {
        budget_ = std::max(budget_, least);
    }

    /// Asks for between `least` and `want` bytes of work beside the work
    /// already promised. What it grants counts as work until the next hold().
    Reply ask(std::uint64_t least, std::uint64_t want) noexcept;

    /// Adds `bytes` of work when the budgets of the operation and of the query
    /// have them free, and the process twice as much. It asks no other holder.
    bool add_spare(std::uint64_t bytes) noexcept;
    /// Gives back `bytes` of add_spare() before the step ends.
    void drop_spare(std::uint64_t bytes) noexcept;

    /// After Answer::Wait, waits until the hard limit has room for `bytes`, or
    /// for its end. Granted: the next ask() for it says Yes when no hold() came
    /// between. Refused: ask for `least`, which can have room, or end with
    /// @ref refused. Stopped: end with it. Ending: end the task with
    /// coro::stop_here().
    coro::CoroTask<WaitEnd> wait(std::uint64_t bytes, std::uint64_t least,
                                 WaitTimes times = wait_times());

    /// Whether the query must end: then end with @ref refused.
    bool should_stop() const noexcept {
        return query_ && query_->should_stop();
    }

    /// Call it after each step. Data that is new takes the promise of the work
    /// that made it, and what neither needs goes back.
    void hold(Room now) noexcept;

    /// No state grows from here on, or not until settle(false): the promise
    /// keeps the work alone.
    void settle(bool is_settled = true) noexcept { is_growing_ = !is_settled; }

    /// For the code that does the work: it counts its memory against this.
    memory::Reservation& promise() noexcept { return promise_; }
    /// The bytes that count for this operation, held and promised.
    std::uint64_t bytes() const noexcept {
        return held_.bytes() + promise_.bytes();
    }
    /// Whether another holder waits for a spill of this one, which the next
    /// ask() orders.
    bool has_request() noexcept;
    /// Whether a spill was tried and no disk was there. It looks for none.
    bool knows_no_disk() const noexcept { return can_spill_ && !*can_spill_; }
    /// Whether a spill can leave memory. The first call looks for a disk.
    bool can_spill() noexcept;
    /// The smallest of the limits that ask() keeps to.
    std::uint64_t bound() const noexcept;
    /// The OutOfMemory error after Answer::Refused, which names the reason when
    /// the query was stopped.
    dstd::Error refused(dstd::StringView what) const;
    /// The same for `bytes` that a step past ask() found no room for.
    dstd::Error refused(dstd::StringView what, std::uint64_t bytes) const;

    // Nothing calls reclaim(), as the operation spills on its own thread.
    std::size_t reclaimable() const override { return 0; }
    std::size_t reclaim(std::size_t) override { return 0; }

   private:
    struct Refusal {
        memory::detail::Admit admit;
        // The budget of the operation refused, so no other holder can help.
        bool is_own = false;
        // The rest is for the other steps of the plan.
        bool is_share = false;
    };

    static std::uint64_t floor_of(std::uint64_t bound) noexcept;
    std::uint64_t step(std::uint64_t bound) const noexcept;
    std::uint64_t credit() const noexcept;
    bool has_spill() noexcept { return room_.spillable != 0 && can_spill(); }
    void offer(std::uint64_t floor) noexcept;
    // The bounds that this one keeps to.
    memory::detail::AdmitMode mode() const noexcept {
        return is_capped_ ? memory::detail::AdmitMode::Budget
                          : memory::detail::AdmitMode::PastBudget;
    }

    Refusal try_add(std::uint64_t bytes, bool past_budget) noexcept;
    std::uint64_t taken() const noexcept;
    std::uint64_t share_of_free() const noexcept;
    std::uint64_t room_for_share(std::uint64_t more) const noexcept;
    void clear_caches(std::uint64_t least, std::uint64_t want,
                      bool is_share) const noexcept;
    Refusal grow_within(std::uint64_t least, std::uint64_t want,
                        std::uint64_t ahead, std::uint64_t most) noexcept;
    // What a step takes past the budget, and whether nothing else is left.
    struct Excess {
        std::uint64_t bytes = 0;
        bool is_last_way = false;
    };
    Excess past_budget(const Refusal& no, std::uint64_t least,
                       std::uint64_t want, std::uint64_t bound,
                       bool can_ask) noexcept;
    Reply grant(std::uint64_t want) noexcept;
    Reply order_spill(std::uint64_t least) noexcept;
    void warn(std::uint64_t bytes) noexcept;

    memory::Pool& run_ = memory::detail::current_pool();
    // The call of the user that the operation is a part of. Null in a pool of
    // no such call: then it never waits.
    dstd::SharedPtr<QueryRun> query_ = QueryRun::find(run_);
    // Names the operation in the statistics. The charges go to run_, as each
    // pool rounds its own up.
    memory::PoolHandle pool_;
    memory::Reservation promise_;
    memory::detail::HeldCharge held_;
    memory::detail::ReclaimSlot slot_;
    dstd::StringView name_;
    std::uint64_t budget_;
    CanSpill probe_;
    dstd::Optional<bool> can_spill_;
    bool is_capped_;
    // Whether steps with no holder ask for room too.
    bool leaves_room_;
    bool is_growing_ = true;
    bool has_warned_ = false;

    Room room_;
    // The last request that ask() passed on, until its spill.
    std::uint64_t ordered_ = 0;
    // What was asked of the others, and taken past the budget meanwhile, since
    // the last grow within it.
    std::uint64_t asked_ = 0;
    std::uint64_t past_ = 0;
    // The Spill answers in a row that brought nothing, and the state at the
    // last one.
    int orders_ = 0;
    Room ordered_at_;
    std::uint64_t last_least_ = 0;
};

/// Whether work asks before it allocates: with the promise of a holder always,
/// with none only under a hard cap that the user set.
bool asks_room(const memory::Reservation* promise) noexcept;

/// Room for what `need` bytes lack beside `has` bytes that are there, until the
/// heap counts them. Only the hard limit can refuse it: then none.
dstd::Optional<memory::Reservation> room_past(std::uint64_t has,
                                              std::size_t need) noexcept;

/// Room for `need` bytes until the heap counts them. With a `promise` only the
/// part that it lacks, which the hard limit alone can refuse. None on a
/// refusal.
dstd::Optional<memory::Reservation> room_beside(
    const memory::Reservation* promise, std::size_t need) noexcept;

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_HOLDER_H
