// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/reserve_async.h>
#include <dftracer/utils/dataframe/internal/query_run.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>

#include <algorithm>
#include <thread>

namespace dftracer::utils::dataframe {

using memory::detail::AdmitMode;
using memory::detail::PoolAccess;

namespace {

// A query with less than this is not worth a stop of another one.
constexpr std::uint64_t LEAST_HELD = std::uint64_t{1} << 20;
constexpr int MOST_RETRIES = 2;

// The run that was chosen to stop, until its memory is back or no wait needs it
// any more.
struct Chosen {
    QueryRun* run = nullptr;
    std::uint64_t id = 0;
    std::size_t askers = 0;
};

// Nothing here is destroyed, so a run can end at the exit of the process. All
// but the flag are guarded by it.
constinit std::atomic<bool> g_is_locked{false};
constinit QueryRun* g_runs = nullptr;
constinit Chosen g_chosen;
constinit std::uint64_t g_choices = 0;

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
constinit WaitTimes g_wait_times;
constinit std::atomic<std::size_t> g_wait_count{0};
constinit std::atomic<RunProbeHook> g_run_probe{nullptr};

void run_probe(RunProbe point) noexcept {
    if (const RunProbeHook hook = g_run_probe.load()) hook(point);
}
#endif

// A leaf lock. Under it there are only loads of counters and writes of the
// runs. A flag, as a forked child can take it back from a thread it lacks.
struct RunsLock {
    RunsLock() noexcept {
        while (g_is_locked.exchange(true, std::memory_order_acquire))
            std::this_thread::yield();
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
        run_probe(RunProbe::Locked);
#endif
    }
    ~RunsLock() { g_is_locked.store(false, std::memory_order_release); }
    RunsLock(const RunsLock&) = delete;
    RunsLock& operator=(const RunsLock&) = delete;
};

void forget_runs() noexcept {
    g_runs = nullptr;
    g_chosen = Chosen{};
    g_is_locked.store(false, std::memory_order_relaxed);
}

[[maybe_unused]] const bool FORK_HOOKED = [] {
    memory::detail::add_fork_hook(&forget_runs);
    return true;
}();

// Puts what a wait until `end` got into `into`. None when its time is over.
dstd::Optional<WaitEnd> settled(coro::ReserveAsync::Result& got,
                                memory::Reservation& into,
                                coro::ReserveAsync::Clock::time_point end) {
    if (got) {
        PoolAccess::take_from(into, *got, got->bytes());
        return WaitEnd::Granted;
    }
    if (got.error() == memory::Status::Cancelled) return WaitEnd::Ending;
    // Past the whole limit, or no memory for the wait itself.
    if (got.error() == memory::Status::OverCap || dstd::steady_now() < end)
        return WaitEnd::Refused;
    return dstd::nullopt;
}

}  // namespace

WaitTimes wait_times() noexcept {
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    return g_wait_times;
#else
    return {};
#endif
}

#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
void set_wait_times(WaitTimes times) noexcept { g_wait_times = times; }

std::size_t asker_count() noexcept {
    const RunsLock lock;
    return g_chosen.askers;
}

std::size_t wait_count() noexcept { return g_wait_count.load(); }

void set_run_probe(RunProbeHook hook) noexcept { g_run_probe.store(hook); }
#endif

QueryRun::Part& QueryRun::Part::operator=(Part&& other) noexcept {
    if (this != &other) {
        leave();
        run_ = std::move(other.run_);
    }
    return *this;
}

void QueryRun::Part::leave() noexcept {
    if (!run_) return;
    if (!run_->is_inherited()) {
        const RunsLock lock;
        if (--run_->part_count_ == 0) {
            QueryRun** link = &g_runs;
            while (*link != run_.get()) link = &(*link)->next_;
            *link = run_->next_;
            if (g_chosen.run == run_.get()) g_chosen = Chosen{};
        }
    }
    run_.reset();
}

QueryRun::QueryRun(Key, memory::PoolHandle pool) noexcept
    : pool_(std::move(pool)), forks_(memory::detail::fork_count()) {}

QueryRun::~QueryRun() = default;

bool QueryRun::is_inherited() const noexcept {
    return forks_ != memory::detail::fork_count();
}

QueryRun* QueryRun::find_listed(const memory::Pool& pool) noexcept {
    for (QueryRun* run = g_runs; run != nullptr; run = run->next_)
        if (PoolAccess::is_within(pool, run->pool())) return run;
    return nullptr;
}

QueryRun::Part QueryRun::join_listed(QueryRun& run) noexcept {
    Part part;
    part.run_ = run.shared_from_this();
    ++run.part_count_;
    return part;
}

dstd::SharedPtr<QueryRun> QueryRun::find(const memory::Pool& pool) noexcept {
    const RunsLock lock;
    QueryRun* const run = find_listed(pool);
    return run != nullptr ? run->shared_from_this() : nullptr;
}

QueryRun::Part QueryRun::join(const memory::Pool& pool) noexcept {
    const RunsLock lock;
    QueryRun* const run = find_listed(pool);
    return run != nullptr ? join_listed(*run) : Part{};
}

QueryRun::Part QueryRun::join_or_open() {
    if (Part part = join(memory::detail::current_pool())) return part;
    // A returned frame can outlive the run.
    memory::PoolHandle pool =
        memory::root_pool().child("query", memory::PoolKind::Results);
    if (!pool) return {};
    // It can outlive the pool of the caller.
    const memory::detail::Scope general(
        memory::detail::Manager::get().general());
    const auto run = dstd::make_shared<QueryRun>(Key{}, std::move(pool));
    const RunsLock lock;
    run->next_ = g_runs;
    g_runs = run.get();
    return join_listed(*run);
}

bool QueryRun::take_mark() noexcept {
    if (is_inherited()) return is_stopped();
    State seen = State::Asked;
    return state_.compare_exchange_strong(seen, State::Stopped,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire) ||
           seen == State::Stopped;
}

dstd::Error QueryRun::stop_error(dstd::StringView name) const {
    if (is_own_need_)
        return dstd::Error::from_format<"{}: no memory for {} bytes">(
            dstd::Condition::OutOfMemory, name, stop_bytes_);
    return dstd::Error::from_format<
        "{}: stopped to free {} bytes for another query">(
        dstd::Condition::OutOfMemory, name, stop_bytes_);
}

std::uint64_t QueryRun::held() const noexcept {
    return PoolAccess::exact_bytes(pool());
}

bool QueryRun::others_hold(std::uint64_t bytes) const noexcept {
    if (is_inherited()) return false;
    std::uint64_t others = 0;
    const RunsLock lock;
    for (const QueryRun* run = g_runs; run != nullptr; run = run->next_)
        if (run != this) others += run->held();
    return others >= bytes;
}

QueryRun::Choice::~Choice() {
    if (id_ == 0) return;
    const RunsLock lock;
    // Another choice, or none, when the chosen run is gone.
    if (g_chosen.id != id_ || --g_chosen.askers != 0) return;
    State seen = State::Asked;
    // A run that stopped stays chosen until its memory is back.
    if (g_chosen.run->state_.compare_exchange_strong(seen, State::Free,
                                                     std::memory_order_acq_rel))
        g_chosen = Chosen{};
}

QueryRun::Next::Step QueryRun::look(Time end, bool needs_leaving) noexcept {
    using Step = Next::Step;
    const RunsLock lock;
    if (should_stop()) return Step::Stop;
    // The chosen run stops and its memory is not back yet.
    const bool is_leaving =
        g_chosen.run != nullptr && g_chosen.run->is_stopped();
    if (needs_leaving && !is_leaving) return Step::Refuse;
    wait_end_ = std::max(wait_end_, end);
    return Step::Wait;
}

QueryRun::Next QueryRun::choose(std::uint64_t bytes, std::uint64_t least,
                                const WaitTimes& times, Time last,
                                bool can_retry) noexcept {
    using Step = Next::Step;
    const RunsLock lock;
    if (should_stop()) return {Step::Stop};
    const std::uint64_t lacking = PoolAccess::shortage(bytes);
    const Time now = dstd::steady_now();
    Next next{Step::Wait, now + times.part};
    if (lacking == 0) {
        if (can_retry) return {Step::Retry};
    } else {
        // Not a second read: bytes that come back between the two would end
        // the wait of a caller that needs them all.
        if (lacking <= bytes - least) return {Step::Refuse};
        const std::uint64_t own = held();
        if (own < LEAST_HELD) return {Step::Refuse};
        const bool is_new = g_chosen.run == nullptr;
        if (is_new) {
            QueryRun* most = this;
            std::uint64_t most_held = own;
            for (QueryRun* run = g_runs; run != nullptr; run = run->next_)
                if (const std::uint64_t held = run->held(); held > most_held) {
                    most = run;
                    most_held = held;
                }
            if (most_held < lacking) return {Step::Refuse};
            most->stop_bytes_ = lacking;
            most->is_own_need_ = most == this;
            State seen = State::Free;
            most->state_.compare_exchange_strong(
                seen, most == this ? State::Stopped : State::Asked,
                std::memory_order_acq_rel);
            g_chosen = Chosen{most, ++g_choices, 0};
            if (most == this) return {Step::Stop};
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
            run_probe(RunProbe::Chosen);
#endif
        }
        // A new mark always has its asker, who takes it back.
        if (is_new || g_chosen.run->held() >= lacking) {
            ++g_chosen.askers;
            next.choice.emplace(g_chosen.id);
        }
        next.end = std::clamp(g_chosen.run->wait_end_ + times.grace, next.end,
                              now + 2 * times.part);
    }
    next.end = std::min(next.end, last);
    wait_end_ = std::max(wait_end_, next.end);
    return next;
}

coro::CoroTask<WaitEnd> QueryRun::wait(memory::Pool& at,
                                       memory::Reservation& into,
                                       std::uint64_t bytes, std::uint64_t least,
                                       WaitTimes times) {
    coro::Executor* const executor = coro::Executor::current();
    if (executor == nullptr || !executor->runs_remote_wakeups() ||
        executor->timers() == nullptr || is_inherited())
        co_return WaitEnd::Refused;
    const Time last = dstd::steady_now() + times.total;
    const auto until = [last](WaitTimes::Span span) {
        return std::min<Time>(dstd::steady_now() + span, last);
    };

    const Time first_end = until(times.part);
    if (look(first_end, false) == Next::Step::Stop) co_return WaitEnd::Stopped;
#if defined(DFTRACER_UTILS_TEST_PROBES) && DFTRACER_UTILS_TEST_PROBES
    g_wait_count.fetch_add(1);
#endif
    // It stays until the end of the wait: its charge can still be on the way
    // back after its time.
    auto first =
        coro::reserve_async(at, bytes, first_end, AdmitMode::PastBudget);
    auto first_got = co_await first;
    if (auto ended = settled(first_got, into, first_end)) co_return *ended;

    dstd::Optional<Next> next;
    for (int tries = 0; !next || next->step == Next::Step::Retry; ++tries) {
        const Time end = until(times.retry);
        auto retry = coro::reserve_async(at, bytes, end, AdmitMode::PastBudget);
        auto got = co_await retry;
        if (auto ended = settled(got, into, end)) co_return *ended;
        // What is short is not known while a charge of its own is out.
        if (first.has_charge_in_hand() || retry.has_charge_in_hand())
            co_return WaitEnd::Refused;
        next.emplace(choose(bytes, least, times, last, tries < MOST_RETRIES));
    }
    if (next->step == Next::Step::Stop) co_return WaitEnd::Stopped;
    if (next->step == Next::Step::Refuse) co_return WaitEnd::Refused;

    auto second =
        coro::reserve_async(at, bytes, next->end, AdmitMode::PastBudget);
    auto second_got = co_await second;
    if (auto ended = settled(second_got, into, next->end)) co_return *ended;

    // One more try, and one more part for a run that is on its way out.
    for (const bool is_last : {false, true}) {
        const Time end = until(is_last ? times.part : times.retry);
        const Next::Step now = look(end, is_last);
        if (now == Next::Step::Stop) co_return WaitEnd::Stopped;
        if (now == Next::Step::Refuse) break;
        auto more = coro::reserve_async(at, bytes, end, AdmitMode::PastBudget);
        auto got = co_await more;
        if (auto ended = settled(got, into, end)) co_return *ended;
    }
    co_return WaitEnd::Refused;
}

}  // namespace dftracer::utils::dataframe
