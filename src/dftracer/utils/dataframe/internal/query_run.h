// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_QUERY_RUN_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_QUERY_RUN_H

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/pool.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

namespace dftracer::utils::dataframe {

/// How a wait for memory ended.
enum class WaitEnd : std::uint8_t {
    /// The bytes are promised.
    Granted,
    /// The query must end: another one needs its memory, or none can help it.
    Stopped,
    /// No memory came back in time, or no wait can help.
    Refused,
    /// The executor shuts down or the task was cancelled.
    Ending,
};

/// How long the parts of a wait take.
struct WaitTimes {
    using Span = std::chrono::milliseconds;
    Span part{common::constants::dataframe::WAIT_PART_MS};
    Span grace{common::constants::dataframe::WAIT_GRACE_MS};
    Span retry{common::constants::dataframe::WAIT_RETRY_MS};
    Span total{common::constants::dataframe::WAIT_TOTAL_MS};
};

/// The times of a wait that is given none.
WaitTimes wait_times() noexcept;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void set_wait_times(WaitTimes times) noexcept;
/// How many waits need the end of the chosen run.
std::size_t asker_count() noexcept;
/// How many waits of the process have begun.
std::size_t wait_count() noexcept;

enum class RunProbe : std::uint8_t {
    /// A thread took the lock of the list of runs.
    Locked,
    /// A wait chose another run and does not count as an asker yet.
    Chosen,
};
using RunProbeHook = void (*)(RunProbe point) noexcept;
/// Null removes the hook. It runs with the lock held.
void set_run_probe(RunProbeHook hook) noexcept;
#endif

/**
 * @brief One call of the user, with every plan and every query inside it.
 *
 * Its pool has no limit, and the pools of its plans are below it. While a part
 * of the call runs, the run is in the one list of the process, where a query
 * that waits for memory looks for others. Every member is thread safe.
 */
class QueryRun : public std::enable_shared_from_this<QueryRun> {
    struct Key {};

   public:
    /// Keeps the run in the list: a chain that can still be pulled, or a task
    /// that holds a pool of the run.
    class Part {
       public:
        Part() noexcept = default;
        Part(Part&&) noexcept = default;
        Part& operator=(Part&& other) noexcept;
        Part(const Part&) = delete;
        Part& operator=(const Part&) = delete;
        ~Part() { leave(); }

        explicit operator bool() const noexcept { return run_ != nullptr; }
        QueryRun* operator->() const noexcept { return run_.get(); }
        /// Call it after the memory of the part went back.
        void leave() noexcept;

       private:
        friend class QueryRun;
        dstd::SharedPtr<QueryRun> run_;
    };

    QueryRun(Key, memory::PoolHandle pool) noexcept;
    ~QueryRun();
    QueryRun(const QueryRun&) = delete;
    QueryRun& operator=(const QueryRun&) = delete;

    /// The live run whose pool is `pool` or above it, or null.
    static dstd::SharedPtr<QueryRun> find(const memory::Pool& pool) noexcept;
    /// A part of that run. Empty when there is none.
    static Part join(const memory::Pool& pool) noexcept;
    /// A part of the run of the current pool, else of a new one. Empty when the
    /// pool table is full: such a plan never waits.
    static Part join_or_open();

    memory::Pool& pool() const noexcept { return *pool_; }

    /// Whether the run must end now. One relaxed load while nobody asked for
    /// that. Once true it stays so.
    bool should_stop() noexcept {
        return state_.load(std::memory_order_relaxed) != State::Free &&
               take_mark();
    }
    bool is_stopped() const noexcept {
        return state_.load(std::memory_order_acquire) == State::Stopped;
    }
    /// Why it was stopped, for the step `name`. Call it once it is_stopped().
    dstd::Error stop_error(dstd::StringView name = "query") const;

    /// The bytes promised and held in all its pools. It reads the whole pool
    /// table, and is off by what changes meanwhile. Bytes that a frame of the
    /// caller shares count too, so a stop can free less.
    std::uint64_t held() const noexcept;
    /// Whether the other runs hold at least `bytes`.
    bool others_hold(std::uint64_t bytes) const noexcept;

    /// Waits until the hard limit has `bytes` for `into`, a promise in `at`, a
    /// pool of this run. When none come back it stops the run that holds most,
    /// one at a time in the process. Refused at once where nothing could wake
    /// it, and in place of a stop once `least` bytes are free, at most `bytes`,
    /// with which the caller can go on too.
    coro::CoroTask<WaitEnd> wait(memory::Pool& at, memory::Reservation& into,
                                 std::uint64_t bytes, std::uint64_t least,
                                 WaitTimes times);

    using Time = std::chrono::steady_clock::time_point;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    /// The latest end of a wait of the run. Call it while none is on.
    Time wait_end() const noexcept { return wait_end_; }
#endif

   private:
    enum class State : std::uint8_t {
        Free,
        /// Another run asked it to stop.
        Asked,
        Stopped,
    };

    // The interest of a wait in the end of the chosen run. The last one that
    // goes takes the mark back.
    class Choice {
       public:
        explicit Choice(std::uint64_t id) noexcept : id_(id) {}
        Choice(Choice&& other) noexcept : id_(std::exchange(other.id_, 0)) {}
        Choice& operator=(Choice&&) = delete;
        ~Choice();

       private:
        std::uint64_t id_;
    };

    // What a wait does after its first part.
    struct Next {
        enum class Step : std::uint8_t { Retry, Wait, Stop, Refuse };
        Step step;
        Time end{};
        dstd::Optional<Choice> choice{};
    };

    // Call these two with the lock of the list held.
    static QueryRun* find_listed(const memory::Pool& pool) noexcept;
    static Part join_listed(QueryRun& run) noexcept;
    // A forked child has the runs of its parent, but none in its list.
    bool is_inherited() const noexcept;
    bool take_mark() noexcept;
    // Stop, or Wait and notes a wait until `end`. With `needs_leaving` it is
    // Refuse while no chosen run is on its way out.
    Next::Step look(Time end, bool needs_leaving) noexcept;
    Next choose(std::uint64_t bytes, std::uint64_t least,
                const WaitTimes& times, Time last, bool can_retry) noexcept;

    memory::PoolHandle pool_;
    const std::uint32_t forks_;
    std::atomic<State> state_{State::Free};
    // Why it stops. Written before the state leaves Free.
    std::uint64_t stop_bytes_ = 0;
    bool is_own_need_ = false;

    // Below the lock of the list.
    QueryRun* next_ = nullptr;
    std::size_t part_count_ = 0;
    // The latest end of a wait of the run.
    Time wait_end_{};
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_QUERY_RUN_H
