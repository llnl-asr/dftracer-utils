// SPDX-License-Identifier: MIT
// Queries that need the last memory under a hard cap: who waits, who is stopped
// and what the others get.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <capture_log.h>
#include <dataframe/builders_types.h>
#include <dataframe/cap_guard.h>
#include <dataframe/frame_values.h>
#include <dataframe/heap_room.h>
#include <dataframe/hooked_source.h>
#include <dataframe/query_waits.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/spill_dir.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/reserve_async.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/holder.h>
#include <dftracer/utils/dataframe/internal/query_run.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dataframe/udf.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/heap_page.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/child.h>
#include <memory/fresh_process.h>
#include <memory/stopped_at.h>
#include <runtime/cap_wait.h>
#include <spill_folders.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <latch>
#include <mutex>
#include <utility>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;
using cap_wait::MIB;
using cap_wait::until;
using memory::detail::AdmitMode;
using memory::detail::CapProbe;
using memory::detail::PoolAccess;
using memory::detail::ReserveWait;
using memory_test::StoppedAt;
using namespace dftracer::utils::dataframe::query_waits;

namespace {

// Settings with `room` left under the hard cap, and a runtime that has run.
struct Full {
    explicit Full(std::size_t room = 64 * MIB)
        : cap((dftu_utils_test::settle(rt), room)) {}
    Runtime rt{2};
    cap_wait::CapRoom cap;
};

bool is_parked() { return until(memory::detail::cap_wait_parked, MOST_WAIT); }

// Stops a step of a plan until it is open, and leaves the runtime a worker for
// the other plans. A case opens it at its end too, or a check that fails leaves
// that step to the next case.
class Gate {
   public:
    void wait() {
        const coro::BlockingRegion region;
        latch_.wait();
    }
    void open() {
        if (!std::exchange(is_open_, true)) latch_.count_down();
    }

   private:
    std::latch latch_{1};
    bool is_open_ = false;
};

// Counts the tries of all waits: each one that is refused asks the caches.
struct Tries {
    bool reach(int least) {
        return until([&] { return count.load() >= least; }, MOST_WAIT);
    }

    std::atomic<int> count{0};
    memory::detail::CacheSlot slot = memory::detail::attach_cache(
        [](void* to, std::size_t) noexcept -> std::size_t {
            static_cast<std::atomic<int>*>(to)->fetch_add(1);
            return 0;
        },
        &count);
};

// Two queries that wait for each other: one error, and the other gets the
// bytes.
void check_one_ends(Runtime& rt, std::size_t bytes) {
    Query a(bytes), b(bytes);
    const std::size_t want = free_room() + bytes / 2;
    auto first = rt.submit(wait_in(&a, want, times_of(50)));
    auto second = rt.submit(wait_in(&b, want, times_of(50)));
    finish(first);
    finish(second);
    CHECK(std::min(a.how, b.how) == WaitEnd::Granted);
    CHECK(std::max(a.how, b.how) == WaitEnd::Stopped);
    CHECK(a.got.bytes() + b.got.bytes() == want);
}

}  // namespace

TEST_CASE("a query gets the memory that another one gives back") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    ReserveWait* build = nullptr;
    SUBCASE("alone") {}
    SUBCASE("also behind an index build that waits for the budget") {
        memory::Config c = memory::config();
        c.budget = 16 * MIB;
        memory::configure(c);
        build = ReserveWait::create(
            memory::detail::Manager::get().root(), 12 * MIB,
            [](void*) noexcept {}, nullptr);
        REQUIRE(build);
        CHECK(build->push() == memory::Status::Pending);
    }
    auto task = full.rt.submit(wait_in(&b, 32 * MIB, LONG));
    REQUIRE(is_parked());
    a.held.release();
    finish(task);
    CHECK(b.how == WaitEnd::Granted);
    CHECK(b.got.bytes() == 32 * MIB);
    CHECK_FALSE(a.part->should_stop());
    if (!build) return;
    CHECK(build->state() == memory::detail::WaitState::Waiting);
    build->cancel();
    build->drop();
}

TEST_CASE("the query that holds most is stopped when no memory comes back") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    // A busy machine can stand still for longer than a short part.
    WaitTimes asks_first = times_of(1000);
    asks_first.grace = asks_first.part;
    SUBCASE("while it waits too") {
        auto first = full.rt.submit(wait_in(&a, 20 * MIB, times_of(2000)));
        auto second = full.rt.submit(wait_in(&b, 24 * MIB, asks_first));
        finish(first);
        finish(second);
        CHECK(a.how == WaitEnd::Stopped);
        CHECK(a.is_error("query: stopped to free "));
        CHECK(a.is_error(" bytes for another query"));
    }
    SUBCASE("with each part of it that waits") {
        Query more(QueryRun::join(a.part->pool()), MIB);
        CHECK(&more.part->pool() == &a.part->pool());
        auto first = full.rt.submit(wait_in(&a, 20 * MIB, times_of(2000)));
        // More than `a` gives back, so only the stop ends this wait.
        auto third = full.rt.submit(wait_in(&more, 56 * MIB, times_of(2000)));
        auto second = full.rt.submit(wait_in(&b, 24 * MIB, asks_first));
        finish(first);
        finish(third);
        finish(second);
        CHECK(a.how == WaitEnd::Stopped);
        CHECK(more.how == WaitEnd::Stopped);
    }
    SUBCASE("as it begins to wait") {
        auto second = full.rt.submit(wait_in(&b, 24 * MIB, asks_first));
        REQUIRE(are_asking(1));
        auto first = full.rt.submit(wait_in(&a, 20 * MIB, times_of(3000)));
        finish(first);
        finish(second);
        CHECK(a.how == WaitEnd::Stopped);
    }
    SUBCASE("unless it ends first") {
        auto second = full.rt.submit(wait_in(&b, 24 * MIB, asks_first));
        REQUIRE(are_asking(1));
        CHECK_FALSE(a.part->is_stopped());
        a.end();
        finish(second);
    }
    CHECK(b.how == WaitEnd::Granted);
    CHECK(b.got.bytes() == 24 * MIB);
}

TEST_CASE("two queries that wait for each other end with one error") {
    Full full;
    for (int round = 0; round < 10; ++round) check_one_ends(full.rt, 20 * MIB);
    CHECK(asker_count() == 0);
}

TEST_CASE("a query that needs what it holds itself is the one that ends") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    auto task = full.rt.submit(wait_in(&a, 32 * MIB, times_of(50)));
    finish(task);
    CHECK(a.how == WaitEnd::Stopped);
    CHECK(a.is_error("query: no memory for "));
    CHECK_FALSE(b.part->should_stop());
}

TEST_CASE("a query that no stop can help is refused and stops nobody") {
    Full full;
    SUBCASE("it holds almost nothing") {
        Query a(40 * MIB), b(1);
        auto first = full.rt.submit(wait_in(&a, 28 * MIB, times_of(130)));
        auto second = full.rt.submit(wait_in(&b, 32 * MIB, times_of(50)));
        finish(first);
        finish(second);
        CHECK(b.how == WaitEnd::Refused);
        // It ends for its own need and not for the other one.
        CHECK(a.is_error("query: no memory for "));
    }
    SUBCASE("no query holds what it lacks") {
        const memory::Reservation other = PoolAccess::reserve_past_budget(
            memory::detail::Manager::get().root(), 40 * MIB);
        REQUIRE(other);
        Query a(4 * MIB), b(2 * MIB);
        auto task = full.rt.submit(wait_in(&b, 32 * MIB, times_of(50)));
        finish(task);
        CHECK(b.how == WaitEnd::Refused);
        CHECK_FALSE(a.part->should_stop());
    }
}

TEST_CASE("a query that never looks up is let go once the wait for it ends") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    const auto start = dstd::steady_now();
    auto task = full.rt.submit(wait_in(&b, 32 * MIB, times_of(50)));
    finish(task);
    CHECK(b.how == WaitEnd::Refused);
    CHECK(b.part->wait_end() <= dstd::steady_now());
    CHECK(dstd::steady_now() - start < times_of(50).total);
    CHECK_FALSE(a.part->should_stop());
    CHECK(asker_count() == 0);
}

TEST_CASE("a query that gives its memory back as it is chosen goes on") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    static Query* g_chosen_one;
    g_chosen_one = &a;
    set_run_probe([](RunProbe point) noexcept {
        if (point == RunProbe::Chosen) g_chosen_one->held.release();
    });
    auto task = full.rt.submit(wait_in(&b, 32 * MIB, times_of(100)));
    finish(task);
    set_run_probe(nullptr);
    CHECK_FALSE(a.held);
    CHECK(b.how == WaitEnd::Granted);
    CHECK(asker_count() == 0);
    CHECK_FALSE(a.part->should_stop());
}

TEST_CASE("nobody else is chosen while a stopped query still has memory") {
    Full full;
    Query a(26 * MIB), b(20 * MIB), c(4 * MIB);
    a.keeps_when_stopped = true;
    auto first = full.rt.submit(wait_in(&a, 24 * MIB, times_of(1200)));
    // It waits as long as it can for the end of the stopped one.
    WaitTimes patient = times_of(1000);
    patient.grace = patient.total;
    auto second = full.rt.submit(wait_in(&b, 38 * MIB, patient));
    finish(first);
    REQUIRE(a.how == WaitEnd::Stopped);
    // Both have to ask at one time, and the third asks for a short time only.
    REQUIRE(are_asking(1));
    memory::Reservation some;
    PoolAccess::take_from(some, a.held, 16 * MIB);
    some.release();
    auto third = full.rt.submit(wait_in(&c, 36 * MIB, times_of(200)));
    CHECK(are_asking(2));
    CHECK_FALSE(b.part->should_stop());
    // Before the memory comes back, or it could get that in place of the other.
    finish(third);
    CHECK(c.how == WaitEnd::Refused);
    a.end();
    finish(second);
    CHECK(b.how == WaitEnd::Granted);
}

TEST_CASE("the choice stays while a wait that it can help is on") {
    Full full;
    Query a(30 * MIB), b(4 * MIB), c(4 * MIB);
    memory::Reservation other = PoolAccess::reserve_past_budget(
        memory::detail::Manager::get().root(), 8 * MIB);
    REQUIRE(other);
    auto second = full.rt.submit(wait_in(&b, 24 * MIB, times_of(1000)));
    REQUIRE(are_asking(1));
    SUBCASE("the end of the chosen one covers the second wait") {
        auto third = full.rt.submit(wait_in(&c, 26 * MIB, times_of(300)));
        REQUIRE(are_asking(2));
        other.release();
        finish(second);
        CHECK(b.how == WaitEnd::Granted);
        CHECK(asker_count() == 1);
        CHECK(a.part->should_stop());
        a.end();
        finish(third);
        CHECK(c.how == WaitEnd::Granted);
    }
    SUBCASE("it does not cover it") {
        Tries tries;
        auto third = full.rt.submit(wait_in(&c, 52 * MIB, times_of(200)));
        // The third try is the one after the look for a choice.
        REQUIRE(tries.reach(3));
        CHECK(asker_count() == 1);
        other.release();
        finish(second);
        CHECK(b.how == WaitEnd::Granted);
        CHECK(asker_count() == 0);
        CHECK_FALSE(a.part->should_stop());
        finish(third);
        CHECK(c.how == WaitEnd::Refused);
    }
}

namespace {

// The part of a wait in which a grant takes its charge.
enum class Late { First, LastTry, Chosen };

// A grant that comes after the part of the wait in which it took its charge.
// False when another thread was at the queue and gave the grant at once.
bool check_late_grant(Late part) {
    Full full;
    Query a(30 * MIB), b(4 * MIB), c(12 * MIB);
    WaitTimes times = times_of(1500);
    if (part == Late::LastTry) {
        times.retry = LONG.part;
        times.total = LONG.total;
    }
    auto task = full.rt.submit(wait_in(&b, 32 * MIB, times));
    // The end of the last try left the queue empty.
    if (part == Late::Chosen) REQUIRE(are_asking(1));
    REQUIRE(is_parked());
    Tries tries;
    StoppedAt granting(CapProbe::WaitCharged, [&a] { a.held.release(); }, true);
    const bool is_late = granting.has_stopped();
    if (is_late && part == Late::LastTry) {
        CHECK(tries.reach(1));
        granting.finish();
    }
    finish(task);
    granting.finish();
    if (is_late)
        CHECK(b.how ==
              (part == Late::LastTry ? WaitEnd::Granted : WaitEnd::Refused));
    CHECK_FALSE(a.part->should_stop());
    CHECK_FALSE(b.part->should_stop());
    CHECK_FALSE(c.part->should_stop());
    CHECK(memory::detail::admitted_reservations() ==
          a.held.bytes() + 16 * MIB + b.got.bytes());
    return is_late;
}

}  // namespace

TEST_CASE("a grant that comes too late stops nobody") {
    Late part = Late::First;
    SUBCASE("after the last try of the first part") {}
    SUBCASE("within the last try of the first part") { part = Late::LastTry; }
    SUBCASE("in the wait for the chosen one") { part = Late::Chosen; }
    CHECK(until([&] { return check_late_grant(part); }, MOST_WAIT));
}

TEST_CASE("what a query holds is counted to the byte") {
    Full full;
    Query q(1);
    CHECK(q.part->held() == 1);
    memory::PoolHandle plan = q.part->pool().child("plan");
    memory::PoolHandle step = plan->child("step");
    const memory::Reservation low = PoolAccess::reserve(*step, 3);
    const memory::Reservation mid = PoolAccess::reserve(*plan, 2 * MIB + 5);
    CHECK(q.part->held() == 2 * MIB + 9);
    CHECK_FALSE(q.part->others_hold(1));
    {
        Query other(7);
        CHECK(q.part->others_hold(7));
        CHECK_FALSE(q.part->others_hold(8));
        CHECK(q.part->held() == 2 * MIB + 9);
    }

    // A reader beside a pool that grows is off by a step of the rounding at
    // most.
    constexpr std::size_t STEP = 8 * MIB;
    constexpr std::size_t GROWS = 2000;
    memory::Reservation grown = PoolAccess::reserve(*step, 0);
    std::atomic<std::size_t> grown_bytes{0};
    dstd::Thread grower([&] {
        for (std::size_t i = 1; i <= GROWS; ++i) {
            static_cast<void>(
                PoolAccess::try_once(grown, 4096, AdmitMode::PastBudget));
            grown_bytes.store(i * 4096);
        }
    });
    bool is_near = true;
    while (is_near && grown_bytes.load() != GROWS * 4096) {
        const std::size_t before = grown_bytes.load() + 2 * MIB + 9;
        const std::uint64_t held = q.part->held();
        const std::size_t after = grown_bytes.load() + 2 * MIB + 9 + 4096;
        is_near = held + STEP >= before && held <= after + STEP;
    }
    grower.join();
    CHECK(is_near);
    CHECK(q.part->held() == 2 * MIB + 9 + GROWS * 4096);
}

namespace {

constexpr std::int64_t MORSEL = 65536;
constexpr std::int64_t MORSELS = 12;
constexpr std::int64_t ROWS = MORSEL * MORSELS;
// Coprime to ROWS, so the keys are each number below it once.
constexpr std::int64_t STEP = 7919;

std::int64_t key_of(std::int64_t row) { return row * STEP % ROWS; }
std::int64_t cell_of(std::int64_t column, std::int64_t row) {
    return column == 0 ? key_of(row) : row;
}

using Hook = test_types::HookedSource::Hook;

// MORSELS morsels of `k`, each number below ROWS once, and `v`, the row.
LazyFrame scan_rows(Hook hook, std::int64_t morsels = MORSELS) {
    return LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
        morsels, MORSEL, std::initializer_list<dstd::StringView>{"k", "v"},
        cell_of, std::move(hook)));
}

// Each group is one row, in no order.
LazyFrame group_rows(Hook hook) {
    return scan_rows(std::move(hook))
        .memory_budget(64 * MIB)
        .group_by(dstd::Vector<dstd::String>{"k"},
                  dstd::Vector<GroupAgg>{GroupAgg{Agg::Sum, "v", "v"}});
}

LazyFrame sort_rows(Hook hook) {
    return scan_rows(std::move(hook)).memory_budget(64 * MIB).sort_by("k");
}

// Counts the rows that are not the next ones of the sort.
struct Sorted {
    std::int64_t row_count = 0;
    std::int64_t wrong_count = 0;

    void add(const DataFrame& block) {
        const Series k = block.columns[0].materialize();
        const Series v = block.columns[1].materialize();
        for (std::int64_t i = 0; i < block.num_rows(); ++i, ++row_count)
            wrong_count += k.data<std::int64_t>()[i] != row_count ||
                           key_of(v.data<std::int64_t>()[i]) != row_count;
    }
    bool is_whole() const { return row_count == ROWS && wrong_count == 0; }
};

bool is_sorted(const DataFrame& all) {
    Sorted seen;
    seen.add(all);
    return seen.is_whole();
}

// Requests of a pool that take the room under the hard cap, and what comes back
// to it before a request behind them sees it.
class Grabber {
   public:
    explicit Grabber(memory::Pool& pool) : pool_(&pool) {
        for (ReserveWait*& node : nodes_) {
            node = ReserveWait::create(
                pool, SIZE, [](void*) noexcept {}, nullptr, nullptr,
                AdmitMode::PastBudget);
            REQUIRE(node);
        }
    }
    ~Grabber() {
        give_back();
        for (ReserveWait* node : nodes_) node->drop();
    }
    Grabber(const Grabber&) = delete;
    Grabber& operator=(const Grabber&) = delete;

    // Does nothing once it gave all back.
    void start() {
        const std::lock_guard locked(mutex_);
        if (has_ended_) return;
        most_ = take_all_but(*pool_, 0);
        for (ReserveWait* node : nodes_) node->push();
    }
    // It keeps what it has.
    void stop() {
        for (ReserveWait* node : nodes_) node->cancel();
    }
    void give_back() {
        const std::lock_guard locked(mutex_);
        has_ended_ = true;
        stop();
        for (ReserveWait* node : nodes_) node->take().release();
        most_.release();
    }

   private:
    static constexpr std::size_t SIZE = 8 * cap_wait::KIB;
    memory::Pool* pool_;
    memory::Reservation most_;
    ReserveWait* nodes_[8192]{};
    std::mutex mutex_;
    bool has_ended_ = false;
};

// A source that calls `hook` once all its rows are read, or with `has_rows`
// after each read that gave some.
class ReadHooked final : public Source {
   public:
    ReadHooked(LazyFrame rows, dstd::Function<void()> hook,
               bool has_rows = false)
        : rows_(std::move(rows)),
          hook_(dstd::make_shared<dstd::Function<void()>>(std::move(hook))),
          has_rows_(has_rows) {}

    Schema schema() const override { return rows_.output_schema(); }
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        ScanResult out;
        out.cursor = dstd::make_unique<Rows>(
            dftu_utils_test::ok(rows_.open_cursor()), hook_, has_rows_);
        out.filters.assign(req.filters.size(), Pushed::No);
        return out;
    }

   private:
    class Rows final : public Cursor {
       public:
        Rows(dstd::UniquePtr<Cursor> in,
             dstd::SharedPtr<dstd::Function<void()>> hook, bool has_rows)
            : in_(std::move(in)), hook_(std::move(hook)), has_rows_(has_rows) {}
        coro::CoroTask<MorselResult> next(std::int64_t rows) override {
            auto pulling = in_->next(rows);
            auto got = co_await std::move(pulling);
            if (got && got->has_value() == has_rows_) (*hook_)();
            co_return got;
        }

       private:
        dstd::UniquePtr<Cursor> in_;
        dstd::SharedPtr<dstd::Function<void()>> hook_;
        bool has_rows_;
    };

    LazyFrame rows_;
    dstd::SharedPtr<dstd::Function<void()>> hook_;
    bool has_rows_;
};

auto run(LazyFrame plan) {
    return default_runtime().submit(plan.collect(MORSEL));
}

dstd::Result<DataFrame> result_of(
    TypedTaskHandle<dstd::Result<DataFrame>>& task) {
    return task.get();
}

bool was_stopped(const dstd::Result<DataFrame>& got) {
    return !got && got.error().is(dstd::Condition::OutOfMemory) &&
           dstd::StringView(got.error().c_str()).find("stopped to free") !=
               dstd::StringView::npos;
}

}  // namespace

TEST_CASE("a sort waits for the memory that another query took") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    LazyFrame plan = scan_rows({});
    SUBCASE("before its first rows") {
        plan = sort_rows([&](std::int64_t i) {
            if (i == 0) grabber.start();
        });
    }
    SUBCASE("in the middle of its input") {
        plan = sort_rows([&](std::int64_t i) {
            if (i == MORSELS / 2) grabber.start();
        });
    }
    SUBCASE("before it merges its runs") {
        plan = LazyFrame::scan(dstd::make_shared<ReadHooked>(
                                   scan_rows({}), [&] { grabber.start(); }))
                   .memory_budget(4 * MIB)
                   .sort_by("k");
    }
    auto task = run(plan);
    REQUIRE(has_begun(before));
    grabber.give_back();
    const auto got = result_of(task);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(is_sorted(*got));
}

TEST_CASE("a group by waits for the memory that another query took") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    std::int64_t at = 0;
    SUBCASE("before its first rows") {}
    SUBCASE("in the middle of its input") { at = MORSELS / 2; }
    auto task = run(group_rows([&](std::int64_t i) {
        if (i == at) grabber.start();
    }));
    REQUIRE(has_begun(before));
    grabber.give_back();
    const auto got = result_of(task);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(is_sorted(dftu_utils_test::ok(got->sort_by("k", false))));
}

namespace {

coro::CoroTask<void> give_back(Grabber* grabber) {
    grabber->give_back();
    co_return;
}

}  // namespace

TEST_CASE("a group by of lists that have no slice waits for its room") {
    // A morsel never fits, and a few of its rows do.
    constexpr std::int32_t ITEMS = 64;
    const Times times(LONG);
    dstd::Vector<std::int64_t> k(static_cast<std::size_t>(MORSEL));
    dstd::Vector<std::int32_t> ends(k.size() + 1);
    for (std::size_t r = 0; r < k.size(); ++r) {
        k[r] = static_cast<std::int64_t>(r % 100);
        ends[r + 1] = ends[r] + ITEMS;
    }
    const dstd::Vector<double> items(k.size() * ITEMS, 1.0);
    const auto rows = static_cast<std::int64_t>(k.size());
    const DataFrame in = test_types::frame(
        {"k", "l"}, Series::flat_i64(k.data(), rows),
        Series::list(ends, Series::flat_f64(items.data(), rows * ITEMS)));
    const CapGuard cap(cap_with(8 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    auto task = run(
        LazyFrame::scan(dstd::make_shared<ReadHooked>(
                            in.lazy(), [&] { grabber.start(); }, true))
            .group_by(
                dstd::Vector<dstd::String>{"k"},
                dstd::Vector<GroupAgg>{GroupAgg{Agg::CountValid, "l", "n"}}));
    REQUIRE(has_begun(before));
    grabber.give_back();
    const auto got = result_of(task);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(got->num_rows() == 100);
}

TEST_CASE("a group by waits for the room to read its groups back") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    auto task =
        run(LazyFrame::scan(dstd::make_shared<ReadHooked>(
                                scan_rows({}), [&] { grabber.start(); }))
                .group_by("k", {GroupAgg{Agg::Sum, "v", "v"}})
                .memory_budget(4 * MIB));
    REQUIRE(has_begun(before));
    grabber.give_back();
    const auto got = result_of(task);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(is_sorted(dftu_utils_test::ok(got->sort_by("k", false))));
}

TEST_CASE("a group by that waits leaves its one worker to the others") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    Runtime rt(1);
    auto grouping = rt.submit(group_rows([&](std::int64_t i) {
                                  if (i == MORSELS / 2) grabber.start();
                              }).collect(MORSEL));
    REQUIRE(has_begun(before));
    auto giving = rt.submit(give_back(&grabber));
    finish(giving);
    const auto got = result_of(grouping);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(is_sorted(dftu_utils_test::ok(got->sort_by("k", false))));
}

TEST_CASE("windows that wait leave their one worker to the others") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Query other(1);
    Grabber grabber(other.part->pool());
    const std::size_t before = wait_count();
    Runtime rt(1);
    const LazyFrame rows =
        LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
            MORSELS, MORSEL, std::initializer_list<dstd::StringView>{"ts", "v"},
            [](std::int64_t, std::int64_t row) { return row; },
            [&](std::int64_t i) {
                // With no state there is nothing to write in place of a wait.
                if (i == 0) grabber.start();
            }));
    auto windows =
        rt.submit(rows.group_by_dynamic("ts", 1, 2, {{Agg::Sum, "v", "s"}})
                      .memory_budget(64 * MIB)
                      .collect(MORSEL));
    REQUIRE(has_begun(before));
    auto giving = rt.submit(give_back(&grabber));
    finish(giving);
    const auto got = result_of(windows);
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    REQUIRE(got->num_rows() == ROWS);
    const Series sums = got->columns[1].materialize();
    CHECK(sums.data<std::int64_t>()[0] == 1);
    CHECK(sums.data<std::int64_t>()[ROWS / 2] == ROWS + 1);
}

namespace {

// Where the queries of a test wait until the last of them is there.
struct Meeting {
    explicit Meeting(int of) : missing(of) {}
    // A runtime of one worker can start another one while the first waits.
    std::atomic<int> missing;
    coro::AsyncEvent all{};
    dstd::Function<void()> then;
};

// The number of rows of `plan`, whose rows are those of scan_rows(), or -1 when
// one is wrong or came twice. It comes to `meeting` with its first rows.
coro::CoroTask<dstd::Result<std::int64_t>> count_rows(LazyFrame plan,
                                                      Meeting* meeting) {
    dstd::Vector<std::uint8_t> has_come(static_cast<std::size_t>(ROWS), 0);
    std::int64_t count = 0;
    auto stream = plan.stream(MORSEL);
    while (true) {
        auto part = co_await stream.next();
        if (!part) co_return count;
        if (!*part) co_return part->error();
        const DataFrame& rows = **part;
        const Series k = rows.columns[0].materialize();
        const Series v = rows.columns[1].materialize();
        for (std::int64_t i = 0; i < rows.num_rows(); ++i) {
            const std::int64_t key = k.data<std::int64_t>()[i];
            if (key_of(v.data<std::int64_t>()[i]) != key ||
                std::exchange(has_come[static_cast<std::size_t>(key)], 1) != 0)
                co_return std::int64_t{-1};
        }
        count += rows.num_rows();
        if (Meeting* const at = std::exchange(meeting, nullptr)) {
            if (at->missing.fetch_sub(1) == 1) {
                at->then();
                at->all.set();
            }
            auto meeting_end = at->all.wait();
            co_await meeting_end;
        }
    }
}

}  // namespace

TEST_CASE("two joins on disk with one worker both end when memory is short") {
    const Times times(times_of(300));
    const CapGuard cap(cap_with(256 * MIB));
    // Bytes of no query, so there is nobody to stop for them.
    Grabber grabber(memory::detail::Manager::get().root());
    const auto joined = [] {
        return scan_rows(nullptr)
            .memory_budget(8 * MIB)
            .join(scan_rows(nullptr), {"k"}, JoinHow::Inner)
            .select({"k", "v"});
    };
    // Both have a part of their rows in memory then.
    Meeting meeting(2);
    meeting.then = [&] { grabber.start(); };
    const std::size_t before = wait_count();
    const std::uint64_t written = common::spill_bytes().written;
    Runtime rt(1);
    const auto start = dstd::steady_now();
    auto first = rt.submit(count_rows(joined(), &meeting));
    auto second = rt.submit(count_rows(joined(), &meeting));
    const bool has_waited = has_begun(before);
    // It keeps all but what the two still have.
    grabber.stop();
    for (auto* task : {&first, &second}) {
        const auto got = task->get();
        if (got) {
            CHECK(*got == ROWS);
        } else {
            CAPTURE(got.error().c_str());
            CHECK(got.error().is(dstd::Condition::OutOfMemory));
        }
    }
    CHECK(dstd::steady_now() - start < MOST_WAIT);
    CHECK(has_waited);
    CHECK(common::spill_bytes().written > written);
    grabber.give_back();
    auto again = rt.submit(count_rows(joined(), nullptr));
    CHECK(dftu_utils_test::ok(again.get()) == ROWS);
}

namespace {

// A query that holds all memory but `room`, gives a part of it back once and
// reads on until end(). An ask to stop ends it with an error.
class Giver {
   public:
    explicit Giver(std::size_t room)
        : task_(run(LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
              3, 8, std::initializer_list<dstd::StringView>{"k"}, cell_of,
              [this, room](std::int64_t i) {
                  if (i == 0) {
                      held_ =
                          take_all_but(memory::detail::current_pool(), room);
                      has_all_.count_down();
                      may_go_on_.wait();
                  } else {
                      const coro::BlockingRegion region;
                      until([&] { return is_over_ || asker_count() != 0; },
                            MOST_WAIT);
                  }
              })))) {
        has_all_.wait();
    }
    ~Giver() {
        is_over_ = true;
        may_go_on_.open();
        task_.wait().discard();
    }
    Giver(const Giver&) = delete;
    Giver& operator=(const Giver&) = delete;

    void give(std::size_t bytes) {
        memory::Reservation some;
        PoolAccess::take_from(some, held_, bytes);
        some.release();
        may_go_on_.open();
    }
    // Whether it has all its rows.
    bool end() {
        is_over_ = true;
        const auto got = result_of(task_);
        held_.release();
        return got && got->num_rows() == 24;
    }

   private:
    std::latch has_all_{1};
    Gate may_go_on_;
    std::atomic<bool> is_over_{false};
    memory::Reservation held_;
    TypedTaskHandle<dstd::Result<DataFrame>> task_;
};

}  // namespace

TEST_CASE("a sort whose wait was for too much goes on with less") {
    const Times times(times_of(300));
    const CapGuard cap(cap_with(256 * MIB));
    const LazyFrame plan = wide_sort();
    Giver other(12 * MIB);
    const std::size_t before = wait_count();
    auto task = run(plan);
    REQUIRE(has_begun(before));
    other.give(29 * MIB);
    const auto got = result_of(task);
    CHECK(other.end());
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(got->num_rows() == 1);
}

TEST_CASE("two sorts that need the last memory") {
    const CapGuard cap(cap_with(256 * MIB));
    std::latch has_most(1);
    Gate may_go;
    // Bytes of no query, so there is nobody to stop for them.
    Grabber grabber(memory::detail::Manager::get().root());
    memory::Reservation kept;
    auto large = run(sort_rows([&](std::int64_t i) {
        if (i != MORSELS - 2) return;
        has_most.count_down();
        may_go.wait();
    }));
    TypedTaskHandle<dstd::Result<DataFrame>> small;
    // Both plans use what is above.
    const auto end = dstd::defer([&] {
        may_go.open();
        grabber.give_back();
        large.wait().discard();
        if (small.future.valid()) small.wait().discard();
    });
    has_most.wait();
    const LazyFrame plan = sort_rows([&](std::int64_t i) {
        if (i != 2) return;
        // State that no spill frees.
        kept = PoolAccess::reserve_past_budget(memory::detail::current_pool(),
                                               2 * MIB);
        grabber.start();
    });
    const std::size_t before = wait_count();
    SUBCASE("the one that waits gets it, and both are whole") {
        const Times times(LONG);
        small = run(plan);
        REQUIRE(has_begun(before));
        grabber.give_back();
        may_go.open();
        const auto first = result_of(large);
        const auto second = result_of(small);
        REQUIRE_MESSAGE(first.has_value(), first.error().c_str());
        REQUIRE_MESSAGE(second.has_value(), second.error().c_str());
        CHECK(is_sorted(*first));
        CHECK(is_sorted(*second));
    }
    SUBCASE("the larger one ends with an error, and the other is whole") {
        WaitTimes long_stop = times_of(SCALE > 1 ? 3000 : 10000);
        long_stop.total = LONG.total;
        const Times times(long_stop);
        small = run(plan);
        REQUIRE(are_asking(1));
        grabber.stop();
        may_go.open();
        CHECK(was_stopped(result_of(large)));
        const auto second = result_of(small);
        REQUIRE_MESSAGE(second.has_value(), second.error().c_str());
        CHECK(is_sorted(*second));
    }
    kept.release();
}

namespace {

// Calls `look` with the rows of each batch that it gets, which says whether
// they stay.
struct Look {
    static constexpr const char* NAME = "query_run_look";
    static constexpr UdfFlag FLAGS = UdfFlag::Volatile;
    static inline dstd::Function<bool(std::int64_t)> look;

    static dstd::Result<dstd::UniquePtr<Look>> bind(UdfBind& bind) {
        bind.result(TypeId::Bool);
        return dstd::make_unique<Look>();
    }
    dstd::Result<Column> exec(UdfBatch& batch) const {
        const auto rows = static_cast<std::int64_t>(batch.rows());
        const std::uint8_t bits = look(rows) ? 0xff : 0;
        return Column::from_bool(
            dstd::Vector<std::uint8_t>(static_cast<std::size_t>((rows + 7) / 8),
                                       bits),
            rows);
    }
};

// `plan` with a filter that calls `look`. The optimizer moves no filter on a
// row number below a sort.
LazyFrame looked_at(const LazyFrame& plan,
                    dstd::Function<bool(std::int64_t)> look) {
    static const dstd::Result<Udf> udf = make_udf<Look>();
    REQUIRE(udf.has_value());
    Look::look = std::move(look);
    return plan.with_row_index("at").filter((*udf)(col(0))).select({"k", "v"});
}

// The step of a query at which it takes memory and pauses, until it is asked to
// stop.
class AskedPause {
   public:
    void pause() {
        kept_ = PoolAccess::reserve_past_budget(memory::detail::current_pool(),
                                                40 * MIB);
        has_some_.count_down();
        may_go_.wait();
    }
    // Whether `large` ends as stopped once it goes on. Another query asks for
    // that after `part` milliseconds.
    bool ends(TypedTaskHandle<dstd::Result<DataFrame>>& large,
              int part = 3000) {
        const auto let_go = [&] {
            may_go_.open();
            large.wait().discard();
            kept_.release();
        };
        const auto end = dstd::defer(let_go);
        has_some_.wait();
        REQUIRE(kept_);
        Runtime rt(2);
        Query b(2 * MIB);
        const memory::Reservation rest =
            take_all_but(memory::detail::Manager::get().root(), 8 * MIB);
        auto task = rt.submit(wait_in(&b, 32 * MIB, times_of(part)));
        const auto end_task = dstd::defer([&] {
            let_go();
            task.wait().discard();
        });
        REQUIRE(are_asking(1));
        may_go_.open();
        const bool is_stopped = was_stopped(result_of(large));
        kept_.release();
        finish(task);
        CHECK(b.how == WaitEnd::Granted);
        return is_stopped;
    }

   private:
    std::latch has_some_{1};
    Gate may_go_;
    memory::Reservation kept_;
};

}  // namespace

// The filter reads all of its input in its first pull and asks for nothing.
TEST_CASE("a stopped query ends before it reads the rest of its input") {
    const CapGuard cap(cap_with(256 * MIB));
    AskedPause asked;
    std::atomic<std::int64_t> last_read{0};
    SUBCASE("of a source") {
        auto large = run(
            scan_rows([&](std::int64_t i) {
                last_read.store(i);
                if (i == MORSELS / 2) asked.pause();
            })
                .filter(expr_cmp(CmpOp::Lt, col(0),
                                 Scalar{dataframe::detail::expr_scalar_i(0)})));
        CHECK(asked.ends(large));
        CHECK(last_read.load() == MORSELS / 2);
    }
    SUBCASE("of a merge") {
        auto large =
            run(looked_at(scan_rows({}).memory_budget(4 * MIB).sort_by("k"),
                          [&](std::int64_t) {
                              if (++last_read == 2) asked.pause();
                              return false;
                          }));
        CHECK(asked.ends(large));
        CHECK(last_read.load() == 2);
    }
}

TEST_CASE("a stopped query ends in the middle of the sort of a group") {
    const CapGuard cap(cap_with(256 * MIB));
    dftu_utils_test::SpillFolders folders;
    AskedPause asked;
    ops::GroupByProbe& probe = ops::group_by_probe();
    const std::uint64_t sorted = probe.sorted_parts.load();
    const std::uint64_t ended = probe.sorted_runs.load();
    std::atomic<int> made{0};
    folders.on_create = [&] {
        if (probe.sorted_parts.load() != sorted && ++made == 1) asked.pause();
    };
    auto large = run(scan_rows({}, 1).memory_budget(MIB).group_by(
        dstd::Vector<dstd::String>{},
        dstd::Vector<GroupAgg>{GroupAgg{Agg::Busy, "k", "busy", 0.0, "v"}}));
    CHECK(asked.ends(large, 100));
    CHECK(probe.sorted_parts.load() == sorted + 1);
    CHECK(probe.sorted_runs.load() == ended);
    for (const auto* folder : {&folders.first, &folders.second})
        CHECK(dftu_utils_test::list_dir(folder->path).empty());
}

namespace {

using Block = dstd::Result<dstd::Optional<DataFrame>>;

// The two ways in which a caller reads a plan in blocks.
class Puller {
   public:
    explicit Puller(const LazyFrame& plan, bool is_cursor) {
        if (is_cursor)
            cursor_ = dftu_utils_test::ok(plan.open_cursor());
        else
            stream_.emplace(plan.stream(MORSEL));
    }

    // The next block, none at the end.
    coro::CoroTask<Block> pull() {
        if (cursor_) {
            auto pulling = cursor_->next(MORSEL);
            auto got = co_await std::move(pulling);
            if (!got) co_return got.error();
            if (!*got) co_return dstd::Optional<DataFrame>{};
            DataFrame block;
            block.names = {dstd::SharedString{"k"}, dstd::SharedString{"v"}};
            block.columns = std::move((*got)->columns);
            co_return dstd::Optional<DataFrame>(std::move(block));
        }
        auto got = co_await stream_->next();
        if (!got) co_return dstd::Optional<DataFrame>{};
        if (!*got) co_return got->error();
        co_return dstd::Optional<DataFrame>(std::move(**got));
    }

   private:
    dstd::UniquePtr<Cursor> cursor_;
    dstd::Optional<coro::AsyncGenerator<dstd::Result<DataFrame>>> stream_;
};

Block next_of(Puller& puller) {
    return default_runtime().submit(puller.pull()).get();
}

// A sort of 12 MiB that gave its first block, so a query must wait for it once
// `rest`, which is of no query, has almost all that is left.
struct Paused {
    explicit Paused(bool is_cursor) : puller(sort_rows({}), is_cursor) {
        auto first = next_of(puller);
        REQUIRE(first.has_value());
        REQUIRE(first->has_value());
        seen.add(**first);
    }

    CapGuard cap{cap_with(96 * MIB)};
    Puller puller;
    Sorted seen;
    memory::Reservation rest;
};

}  // namespace

TEST_CASE("a merge that another sort left no room waits for it") {
    const Times times(LONG);
    const CapGuard cap(cap_with(256 * MIB));
    Puller puller(
        LazyFrame::scan(dstd::make_shared<test_types::HookedSource>(
                            MORSELS, MORSEL,
                            std::initializer_list<dstd::StringView>{"k", "v"},
                            [](std::int64_t, std::int64_t row) { return row; },
                            Hook{}))
            .memory_budget(4 * MIB)
            .sort_by("k"),
        false);
    std::int64_t row_count = 0;
    std::atomic<bool> is_right{true};
    const auto read = [&]() -> dstd::Optional<DataFrame> {
        Block block = next_of(puller);
        INFO((block ? "" : block.error().c_str()));
        CHECK(block.has_value());
        if (!block || !*block) return dstd::nullopt;
        const Series k = (*block)->columns[0].materialize();
        for (std::int64_t i = 0; i < k.length(); ++i)
            if (k.data<std::int64_t>()[i] != row_count++) is_right = false;
        return std::move(*block);
    };
    REQUIRE(read());
    const std::int64_t full_rows = row_count;

    std::latch has_room(1);
    Gate may_end;
    memory::Pool& root = memory::detail::Manager::get().root();
    memory::Reservation rest, state;
    // It has all that its sort needs and then holds more than the budget of the
    // merge.
    const LazyFrame plan =
        LazyFrame::scan(dstd::make_shared<ReadHooked>(
                            wide_row(512 * cap_wait::KIB),
                            [&] {
                                state = PoolAccess::reserve_past_budget(
                                    memory::detail::current_pool(), 24 * MIB);
                                has_room.count_down();
                                may_end.wait();
                            }))
            .memory_budget(64 * MIB)
            .sort_by("k");
    auto other = run(plan);
    const auto let_go = [&] {
        may_end.open();
        other.wait().discard();
        state.release();
    };
    const auto end = dstd::defer(let_go);
    has_room.wait();
    REQUIRE(state);
    CHECK(row_count < ROWS);

    rest = take_all_but(root, 0);
    // Bytes of the caller that no one asked for.
    const dstd::Vector<std::int64_t> kept(20 * MIB / sizeof(std::int64_t));
    const std::size_t before = wait_count();
    std::atomic<bool> has_ended{false};
    int late_count = 0;
    dstd::Thread reader([&] {
        while (read()) ++late_count;
        has_ended = true;
    });
    const auto end_reader = dstd::defer([&] {
        let_go();
        if (reader.joinable()) reader.join();
    });
    CHECK(until([&] { return wait_count() > before || has_ended; }, MOST_WAIT));
    CHECK_FALSE(has_ended);
    may_end.open();
    CHECK(dftu_utils_test::ok(result_of(other)).num_rows() == 1);
    state.release();
    reader.join();
    CHECK(row_count == ROWS);
    CHECK(is_right);
    // The blocks grew to their full size again.
    CAPTURE(late_count);
    CHECK(late_count < ROWS / full_rows + 20);
}

namespace {

// `rows` rows of `k`, their number, and `v`, a list. The first list takes
// `first` bytes and each other one `rest`.
LazyFrame list_rows(std::int64_t rows, std::size_t first, std::size_t rest) {
    dstd::Vector<std::int64_t> keys;
    dstd::Vector<std::int32_t> offsets{0};
    for (std::int64_t i = 0; i < rows; ++i) {
        keys.push_back(i);
        offsets.push_back(offsets.back() +
                          static_cast<std::int32_t>((i == 0 ? first : rest) /
                                                    sizeof(std::int64_t)));
    }
    const std::int32_t count = offsets.back();
    const dstd::Vector<std::int64_t> items(static_cast<std::size_t>(count));
    DataFrame frame;
    frame.names = {dstd::SharedString{"k"}, dstd::SharedString{"v"}};
    frame.columns.push_back(Series::flat_i64(keys.data(), rows));
    frame.columns.push_back(
        Series::list(offsets, Series::flat_i64(items.data(), count)));
    return frame.lazy();
}

// The rows that `puller` still gives, or its error.
coro::CoroTask<dstd::Result<std::int64_t>> count_rows(Puller* puller) {
    std::int64_t rows = 0;
    while (true) {
        auto pulling = puller->pull();
        auto block = co_await std::move(pulling);
        if (!block) co_return block.error();
        if (!*block) co_return rows;
        rows += (*block)->num_rows();
    }
}

}  // namespace

TEST_CASE("a merge whose wait was for a small block goes on with a row") {
    constexpr std::int64_t LISTS = 3072;
    const Times times(times_of(300));
    const CapGuard cap(cap_with(256 * MIB));
    constexpr std::size_t LIST_BYTES = 16 * cap_wait::KIB;
    Puller puller(list_rows(LISTS, LIST_BYTES, LIST_BYTES)
                      .memory_budget(32 * MIB)
                      .sort_by("k"),
                  false);
    std::int64_t row_count = dftu_utils_test::ok(next_of(puller))->num_rows();
    REQUIRE(row_count < LISTS);
    Giver other(0);
    // Bytes of the caller that no one asked for, more than the merge can free.
    const dstd::Vector<std::int64_t> kept(40 * MIB / sizeof(std::int64_t));
    const std::size_t before = wait_count();
    auto reading = default_runtime().submit(count_rows(&puller));
    REQUIRE(has_begun(before));
    other.give(PoolAccess::shortage(0) + MIB);
    const auto left = reading.get();
    CHECK(other.end());
    REQUIRE_MESSAGE(left.has_value(), left.error().c_str());
    CHECK(row_count + *left == LISTS);
}

TEST_CASE("a merge that gave its last row ends with no wait") {
    const Times times(times_of(100));
    const CapGuard cap(cap_with(256 * MIB));
    Puller puller(scan_rows({}).memory_budget(4 * MIB).sort_by("k"), false);
    Sorted seen;
    Block last = dstd::Optional<DataFrame>{};
    while (seen.row_count < ROWS) {
        last = next_of(puller);
        REQUIRE_MESSAGE(last.has_value(), last.error().c_str());
        REQUIRE(*last);
        seen.add(**last);
    }
    CHECK(seen.is_whole());
    Query other(1);
    CHECK_FALSE(other.part->others_hold(1));
    const memory::Reservation rest = take_all_but(other.part->pool(), 0);
    const dstd::Vector<std::int64_t> kept(20 * MIB / sizeof(std::int64_t));
    const std::size_t before = wait_count();
    const Block end = next_of(puller);
    REQUIRE_MESSAGE(end.has_value(), end.error().c_str());
    CHECK_FALSE(*end);
    CHECK(wait_count() == before);
}

namespace {

// Its cursor gives one morsel and then waits for `may_go`.
class PausedRows final : public test_types::HookedSource {
   public:
    explicit PausedRows(coro::AsyncEvent& may_go)
        : HookedSource(MORSELS, MORSEL, {"k", "v"}, cell_of, {}),
          may_go_(&may_go) {}
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        auto out = HookedSource::scan(req);
        out->cursor = dstd::make_unique<Rows>(std::move(out->cursor), *may_go_);
        return out;
    }

   private:
    struct Rows final : Cursor {
        Rows(dstd::UniquePtr<Cursor> from, coro::AsyncEvent& event)
            : in(std::move(from)), may_go(&event) {}
        coro::CoroTask<MorselResult> next(std::int64_t rows) override {
            if (std::exchange(is_first, false))
                co_return co_await in->next(rows);
            auto waiting = may_go->wait();
            co_await waiting;
            co_return co_await in->next(rows);
        }
        dstd::UniquePtr<Cursor> in;
        coro::AsyncEvent* may_go;
        bool is_first = true;
    };
    coro::AsyncEvent* may_go_;
};

}  // namespace

TEST_CASE("a merge that grows again asks its sibling for nothing") {
    constexpr std::size_t LIMIT = 64 * MIB;
    constexpr std::int64_t PARTS = 48;
    // No cap of the user, so the source and the filter run in the limited pool.
    const DefaultCapGuard cap(cap_with(256 * MIB));
    coro::AsyncEvent may_go;
    int block_count = 0;
    std::int64_t full_rows = 0, small_rows = 0, row_count = 0;
    std::size_t limit = 0, most = 0, asked = 0;
    memory::Reservation rest, filler;
    dstd::Vector<std::int64_t> kept;
    dstd::Optional<Holder> sibling;
    memory::detail::ReclaimSlot slot;
    const auto look = [&](std::int64_t rows) {
        memory::Pool& pool = memory::detail::current_pool();
        ++block_count;
        row_count += rows;
        if (block_count == 1) {
            full_rows = rows;
            // So the next block gets smaller.
            rest = take_all_but(memory::detail::Manager::get().root(), 0);
            // More than idle threads give back meanwhile, and less than a
            // block.
            kept.resize(8 * MIB / sizeof(std::int64_t));
        } else if (block_count == 2) {
            small_rows = rows;
            limit = pool.limit();
            rest.release();
            kept = {};
            sibling.emplace("sibling", LIMIT, [] { return true; });
            slot = PoolAccess::attach(pool, *sibling);
            slot.set_reclaimable(LIMIT);
            filler = PoolAccess::reserve_past_budget(
                pool, LIMIT - PoolAccess::exact_bytes(pool));
        } else if (block_count <= 5) {
            most = std::max(most, PoolAccess::exact_bytes(pool));
        }
        if (block_count == 5) {
            asked = slot.take_request();
            slot = {};
            sibling.reset();
            filler.release();
            may_go.set();
        }
        return false;
    };
    dstd::Result<dstd::Vector<DataFrame>> got = dstd::Vector<DataFrame>{};
    const dstd::String log = dftu_utils_test::capture_log({}, [&] {
        dstd::Vector<LazyFrame> plans;
        plans.push_back(LazyFrame::scan(dstd::make_shared<PausedRows>(may_go))
                            .memory_budget(256 * MIB)
                            .sort_by("k"));
        plans.push_back(looked_at(
            scan_rows({}, PARTS).memory_budget(LIMIT).sort_by("k"), look));
        auto task = default_runtime().submit(collect_all(std::move(plans)));
        // The first plan goes on too when the merge ends early.
        until([&] { return task.done(); }, MOST_WAIT);
        may_go.set();
        got = task.get();
    });
    REQUIRE_MESSAGE(got.has_value(), got.error().c_str());
    CHECK(is_sorted(got->front()));
    CHECK(row_count == PARTS * MORSEL);
    CHECK(limit == LIMIT);
    CHECK(small_rows < full_rows);
    CHECK(most <= LIMIT);
    CHECK(asked == 0);
    CHECK(log.find("past the memory budget") == dstd::String::npos);
}

TEST_CASE("a block that passed the budget and got smaller stays small") {
    constexpr std::int64_t LISTS = 2048;
    constexpr std::int64_t PULL_ROWS = 512;
    const CapGuard cap(cap_with(256 * MIB));
    // The run of the first list, which rules the budget, ends first.
    auto cursor = dftu_utils_test::ok(list_rows(LISTS, 4 * MIB, 8)
                                          .memory_budget(2 * MIB)
                                          .sort_by("k")
                                          .open_cursor());
    std::int64_t row_count = 0;
    const auto read = [&] {
        auto block = dftu_utils_test::ok(
            default_runtime().submit(cursor->next(PULL_ROWS)).get());
        if (block) row_count += block->rows;
        return block.has_value();
    };
    while (row_count < 2 * PULL_ROWS) REQUIRE(read());
    const std::uint64_t large = cursor->resident_bytes();
    CHECK(large > 2 * MIB);
    {
        const memory::Reservation rest =
            take_all_but(memory::detail::Manager::get().root(), 0);
        const dstd::Vector<std::int64_t> kept(4 * MIB / sizeof(std::int64_t));
        REQUIRE(read());
    }
    const std::uint64_t small = cursor->resident_bytes();
    CHECK(small < large);
    std::uint64_t most = 0;
    while (read()) most = std::max(most, cursor->resident_bytes());
    CHECK(most <= small);
    CHECK(row_count == LISTS);
}

TEST_CASE("a paused sort goes on after a query that waited for it ended") {
    Paused paused(false);
    Runtime rt(2);
    Query b(2 * MIB);
    paused.rest = take_all_but(memory::detail::Manager::get().root(), MIB);
    auto task = rt.submit(wait_in(&b, 8 * MIB, times_of(100)));
    finish(task);
    CHECK(b.how == WaitEnd::Refused);
    b.end();
    paused.rest.release();
    while (true) {
        auto block = next_of(paused.puller);
        REQUIRE_MESSAGE(block.has_value(), block.error().c_str());
        if (!*block) break;
        paused.seen.add(**block);
    }
    CHECK(paused.seen.is_whole());
}

TEST_CASE("a stopped query that the caller keeps holds nothing") {
    bool is_cursor = false;
    SUBCASE("a stream") {}
    SUBCASE("a cursor") { is_cursor = true; }
    Paused paused(is_cursor);
    Runtime rt(2);
    {
        Query b(2 * MIB);
        paused.rest = take_all_but(memory::detail::Manager::get().root(), MIB);
        auto task = rt.submit(wait_in(&b, 8 * MIB, times_of(1000)));
        REQUIRE(are_asking(1));
        const auto failed = next_of(paused.puller);
        REQUIRE_FALSE(failed.has_value());
        CHECK(
            dstd::StringView(failed.error().c_str()).find("stopped to free") !=
            dstd::StringView::npos);
        finish(task);
        CHECK(b.how == WaitEnd::Granted);
        CHECK_FALSE(b.part->others_hold(1));
    }
    paused.rest.release();
    check_one_ends(rt, 20 * MIB);
}

namespace {

// A source that names no column, so no frame can be made of its rows.
class Unnamed final : public test_types::HookedSource {
   public:
    explicit Unnamed(Hook hook)
        : HookedSource(1, 2, {"k"}, cell_of, std::move(hook)) {}
    Schema schema() const override { return {}; }
};

}  // namespace

TEST_CASE("a stream that failed after its read is no query any more") {
    memory::Reservation kept;
    Puller puller(LazyFrame::scan(dstd::make_shared<Unnamed>([&](std::int64_t) {
                      kept = PoolAccess::reserve_past_budget(
                          memory::detail::current_pool(), 2 * MIB);
                  })),
                  false);
    Query other(0);
    CHECK_FALSE(next_of(puller).has_value());
    CHECK(kept);
    CHECK_FALSE(other.part->others_hold(1));
    kept.release();
}

namespace {

class TwoBlocks final : public test_types::HookedSource {
   public:
    explicit TwoBlocks(bool has_error)
        : HookedSource(2, MORSEL, {"k", "v"}, cell_of, {}),
          has_error_(has_error) {}
    dstd::Result<ScanResult> scan(const ScanRequest& req) const override {
        auto out = HookedSource::scan(req);
        if (has_error_) out->cursor = dstd::make_unique<Broken>();
        return out;
    }

   private:
    struct Broken final : Cursor {
        coro::CoroTask<MorselResult> next(std::int64_t) override {
            co_return dstd::Error{dstd::Condition::Internal, "no block"};
        }
    };
    bool has_error_;
};

}  // namespace

TEST_CASE("a plan that ended lets go of its source and its limit") {
    bool is_cursor = false, has_cap = false, has_error = false;
    SUBCASE("a cursor") { is_cursor = true; }
    SUBCASE("a cursor that failed") { is_cursor = has_error = true; }
    SUBCASE("a stream") {}
    SUBCASE("a stream that failed") { has_error = true; }
    SUBCASE("a stream under a hard limit") { has_cap = true; }
    SUBCASE("a failed stream under a hard limit") {
        has_cap = has_error = true;
    }
    memory::Config config;
    if (has_cap) config.hard_cap = cap_with(256 * MIB);
    const ConfigGuard guard(config);
    const std::size_t no_limit = memory::detail::page_large_idle_cap();
    dstd::SharedPtr<const Source> source =
        dstd::make_shared<TwoBlocks>(has_error);
    const dstd::WeakPtr<const Source> left = source;
    Puller puller(LazyFrame::scan(std::move(source)).memory_budget(16 * MIB),
                  is_cursor);
    Block block = next_of(puller);
    CHECK(block.has_value() != has_error);
    if (!has_error) {
        CHECK(memory::detail::page_large_idle_cap() < no_limit);
        CHECK_FALSE(left.expired());
    }
    while (block && *block) block = next_of(puller);
    CHECK(block.has_value() != has_error);
    CHECK(memory::detail::page_large_idle_cap() == no_limit);
    CHECK(left.expired());
}

TEST_CASE("a cursor keeps the names of its columns after its end") {
    const dstd::Vector<std::int64_t> index{0, 0, 1}, on{1, 2, 1}, v{3, 4, 5};
    DataFrame frame;
    frame.names = {dstd::SharedString{"i"}, dstd::SharedString{"on"},
                   dstd::SharedString{"v"}};
    for (const auto* column : {&index, &on, &v})
        frame.columns.push_back(Series::flat_i64(column->data(), 3));
    auto cursor = dftu_utils_test::ok(
        frame.lazy().pivot("i", "on", "v", "sum").open_cursor());
    const auto read = [&] {
        return default_runtime().submit(cursor->next(MORSEL)).get();
    };
    while (dftu_utils_test::ok(read())) {
    }
    const auto names = cursor->out_names();
    REQUIRE(names.has_value());
    CHECK(names->size() == 3);
    Query other(0);
    CHECK_FALSE(QueryRun::find(memory::detail::current_pool()));
    CHECK_FALSE(dftu_utils_test::ok(read()));
    MorselResult last;
    CHECK(cursor->try_next(MORSEL, last));
    CHECK_FALSE(dftu_utils_test::ok(std::move(last)));
}

namespace {

// The runs of the queries that read rows.
struct Seen {
    Hook hook() {
        return [this](std::int64_t) {
            const auto now = QueryRun::find(memory::detail::current_pool());
            const std::lock_guard<std::mutex> lock(mutex);
            runs.push_back(now.get());
        };
    }
    // Whether each of at least `count` reads was in one and the same run.
    bool is_one(std::size_t count) const {
        return runs.size() >= count && runs.front() != nullptr &&
               std::all_of(runs.begin(), runs.end(), [&](const QueryRun* at) {
                   return at == runs.front();
               });
    }

    std::mutex mutex;
    dstd::Vector<const QueryRun*> runs;
};

DataFrame collect_here(LazyFrame plan) {
    return dftu_utils_test::ok(dftu_utils_test::run_here(plan.collect()));
}

}  // namespace

TEST_CASE("all that one call of the user runs is one query") {
    memory::Config with_cap;
    with_cap.hard_cap = cap_with(512 * MIB);
    const ConfigGuard config(with_cap);
    Seen seen;
    const LazyFrame rows = scan_rows(seen.hook(), 2);
    const LazyFrame inner = scan_rows(seen.hook(), 2).sort_by("k").head(3);
    const std::uint64_t budget = 64 * MIB;
    const auto step = [&](DataFrame frame) -> dstd::Result<DataFrame> {
        CHECK(collect_here(inner).num_rows() == 3);
        return frame;
    };
    SUBCASE("a join of two plans") {
        const LazyFrame plan = rows.join(scan_rows(seen.hook(), 2),
                                         dstd::Vector<dstd::String>{"k"});
        auto task = run(plan.memory_budget(budget));
        CHECK(result_of(task).has_value());
    }
    SUBCASE("plans that are collected together") {
        dstd::Vector<LazyFrame> plans;
        plans.push_back(rows.memory_budget(budget).sort_by("k"));
        plans.push_back(inner);
        plans.push_back(defer_frame(rows.memory_budget(budget), "step", step));
        auto task = default_runtime().submit(collect_all(std::move(plans)));
        CHECK(task.get().has_value());
    }
    SUBCASE("a step that runs a query under the limit of the plan") {
        auto task = run(defer_frame(rows, "step", step).memory_budget(budget));
        CHECK(result_of(task).has_value());
    }
    SUBCASE("a builder that runs a query before the first block") {
        const LazyFrame plan =
            defer(rows, "build", [&](LazyFrame in) -> dstd::Result<LazyFrame> {
                CHECK(collect_here(inner).num_rows() == 3);
                return in;
            }).memory_budget(budget);
        Puller puller(plan, false);
        CHECK(next_of(puller).has_value());
    }
    CHECK(seen.is_one(4));
    CHECK_FALSE(QueryRun::find(memory::detail::current_pool()));
}

TEST_CASE("an operation waits for the hard limit alone") {
    const auto on_disk = [] { return true; };
    Full full;
    Query a(1), other(40 * MIB);
    memory::PoolHandle plan = a.part->pool().child(
        "plan", memory::PoolKind::Results, memory::Limits{4 * MIB});
    REQUIRE(plan);
    const memory::detail::Scope scope(*plan);
    Holder h("op", 4 * MIB, on_disk);
    h.hold({4 * MIB, 0, 0});
    SUBCASE("a limit of the query passes or spills") {
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Yes);
        h.hold({5 * MIB, 5 * MIB, 0});
        CHECK(h.ask(MIB, 2 * MIB).answer == Answer::Spill);
    }
    SUBCASE("a full hard limit waits, and the next request has the bytes") {
        CHECK(h.ask(32 * MIB, 32 * MIB).answer == Answer::Wait);
        other.held.release();
        auto task = full.rt.submit(h.wait(32 * MIB, 32 * MIB));
        CHECK(dftu_utils_test::ok(task.get()) == WaitEnd::Granted);
        const Reply yes = h.ask(32 * MIB, 32 * MIB);
        CHECK(yes.answer == Answer::Yes);
        CHECK(yes.bytes == 32 * MIB);
    }
    SUBCASE("memory of no other query is not worth a wait") {
        other.held.release();
        const memory::Reservation rest = PoolAccess::reserve_past_budget(
            memory::detail::Manager::get().root(), 40 * MIB);
        REQUIRE(rest);
        CHECK(h.ask(32 * MIB, 32 * MIB).answer == Answer::Refused);
    }
    SUBCASE("a stopped query is refused and says why") {
        auto task = full.rt.submit(wait_in(&other, 32 * MIB, times_of(50)));
        finish(task);
        REQUIRE(other.how == WaitEnd::Stopped);
        const memory::detail::Scope stopped(other.part->pool());
        Holder last("op", 4 * MIB, on_disk);
        CHECK(last.ask(1, 1).answer == Answer::Refused);
        CHECK(dstd::StringView(last.refused("sort").c_str())
                  .starts_with("op: no memory for "));
    }
}

TEST_CASE("a plan runs when no pool is left for it") {
    dstd::Vector<memory::PoolHandle> pools;
    pools.reserve(std::size_t{1} << 16);
    while (memory::PoolHandle pool = memory::root_pool().child("slot"))
        pools.push_back(std::move(pool));
    CHECK_FALSE(QueryRun::join_or_open());
    auto task = run(sort_rows({}));
    CHECK(is_sorted(dftu_utils_test::ok(task.get())));
}

namespace {

coro::CoroTask<void> pull_one(Puller* puller, std::atomic<bool>* has_block) {
    auto pulling = puller->pull();
    auto got = co_await std::move(pulling);
    has_block->store(got.has_value());
}

}  // namespace

TEST_CASE("a shutdown ends the waits, and what they held is free") {
    SUBCASE("of a query") {
        Full full;
        Query a(40 * MIB), b(8 * MIB);
        auto task = full.rt.submit(wait_in(&b, 32 * MIB, LONG));
        REQUIRE(is_parked());
        full.rt.shutdown();
        static_cast<void>(task.get());
        CHECK(b.how == WaitEnd::Ending);
        CHECK_FALSE(b.got);
        CHECK_FALSE(a.part->should_stop());
    }
    SUBCASE("of a stream that then goes") {
        const Times times(LONG);
        const CapGuard cap(cap_with(256 * MIB));
        for (LazyFrame (*const plan_of)(Hook) : {&sort_rows, &group_rows}) {
            const std::size_t admitted =
                memory::detail::admitted_reservations();
            Query other(1);
            {
                Grabber grabber(other.part->pool());
                Puller puller(plan_of([&](std::int64_t i) {
                                  if (i == MORSELS / 2) grabber.start();
                              }),
                              false);
                Runtime rt(2);
                const std::size_t before = wait_count();
                std::atomic<bool> has_block{false};
                auto task = rt.submit(pull_one(&puller, &has_block));
                REQUIRE(has_begun(before));
                rt.shutdown();
                CHECK_FALSE(task.get().has_value());
                CHECK_FALSE(has_block.load());
            }
            CHECK_FALSE(other.part->others_hold(1));
            other.end();
            CHECK(memory::detail::admitted_reservations() == admitted);
        }
    }
    CHECK(asker_count() == 0);
}

#ifndef DFTRACER_UTILS_TSAN_ENABLED
namespace {

// Status 0 when a query of the child is whole, and two that wait for each other
// end with one error.
void query_in_child() {
    memory::configure(memory::Config{});
    const Query first(1);
    if (first.part->others_hold(1)) ::_exit(2);
    dftu_utils_test::run_coro([](auto&) -> coro::CoroTask<void> {
        auto collecting = sort_rows({}).collect(MORSEL);
        const auto got = co_await std::move(collecting);
        if (!got || !is_sorted(*got)) ::_exit(3);
    });
    Full full;
    Query a(20 * MIB), b(20 * MIB);
    const std::size_t want = free_room() + 10 * MIB;
    auto one = full.rt.submit(wait_in(&a, want, times_of(50)));
    auto two = full.rt.submit(wait_in(&b, want, times_of(50)));
    finish(one);
    finish(two);
    if ((a.how == WaitEnd::Granted) == (b.how == WaitEnd::Granted)) ::_exit(4);
}

}  // namespace

// ThreadSanitizer stops a child of a multi-threaded fork that starts a thread.
TEST_CASE("a forked child has queries of its own beside a wait of its parent") {
    Full full;
    Query a(40 * MIB), b(8 * MIB);
    auto task = full.rt.submit(wait_in(&b, 32 * MIB, LONG));
    REQUIRE(is_parked());
    int status = memory_test::run_in_child(query_in_child, 60 * SCALE);
    REQUIRE(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
    a.held.release();
    finish(task);
    CHECK(b.how == WaitEnd::Granted);
}
#endif

#ifndef DFTRACER_UTILS_TSAN_ENABLED
TEST_CASE("fresh process: a fork meets the first look for a query" *
          doctest::skip()) {
    fresh_process::announce();
    static std::atomic<bool> g_is_in{false}, g_may_go{false};
    set_run_probe([](RunProbe) noexcept {
        if (g_is_in.exchange(true)) return;
        while (!g_may_go.load()) std::this_thread::yield();
    });
    dstd::Thread first([] { CHECK(QueryRun::join_or_open()); });
    REQUIRE(until([] { return g_is_in.load(); }, MOST_WAIT));
    int status = memory_test::run_in_child(
        [] { ::_exit(QueryRun::join_or_open() ? 0 : 1); }, 10);
    g_may_go.store(true);
    first.join();
    set_run_probe(nullptr);
    REQUIRE(WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0);
}

TEST_CASE("a fork at the first use of the queries leaves a child that works") {
    CHECK(fresh_process::run(
              "fresh process: a fork meets the first look for a query", 300000)
              .ok());
}
#endif

TEST_CASE("threads that start, stop and drop queries leave nothing behind") {
    constexpr int THREADS = 8;
    constexpr int ROUNDS = 20;
    const std::size_t admitted = memory::detail::admitted_reservations();
    std::atomic<int> granted{0}, whole{0}, wrong{0};
    {
        Full full;
        dstd::Vector<dstd::Thread> threads;
        for (int t = 0; t < THREADS; ++t)
            threads.emplace_back([&, t] {
                for (int i = 0; i < ROUNDS; ++i) {
                    if ((t + i) % 4 == 0) {
                        Puller puller(scan_rows({}, 2), t % 2 == 0);
                        whole +=
                            full.rt.submit(puller.pull()).get().has_value();
                        continue;
                    }
                    QueryRun::Part part = QueryRun::join_or_open();
                    memory::Reservation held = PoolAccess::reserve_past_budget(
                        part->pool(), static_cast<std::size_t>(4 + t) * MIB);
                    if (!held) continue;
                    memory::Reservation got;
                    auto task = full.rt.submit(part->wait(
                        part->pool(), got, 16 * MIB, 16 * MIB, times_of(2)));
                    const WaitEnd how = dftu_utils_test::ok(task.get());
                    granted += how == WaitEnd::Granted;
                    wrong +=
                        (how == WaitEnd::Granted) != (got.bytes() == 16 * MIB);
                }
            });
        for (dstd::Thread& thread : threads) thread.join();
    }
    CHECK(wrong.load() == 0);
    CHECK(granted.load() > 0);
    CHECK(whole.load() == THREADS * ROUNDS / 4);
    CHECK(asker_count() == 0);
    CHECK(memory::detail::admitted_reservations() == admitted);
    Query last(1);
    CHECK_FALSE(last.part->others_hold(1));
}
