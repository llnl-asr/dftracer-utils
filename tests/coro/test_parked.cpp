// SPDX-License-Identifier: MIT
// Each wait that a cancel or a shutdown can end parks while the heap refuses
// every soft request, and then has to end.
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <comm/support.h>
#include <coro/drive.h>
#include <dftracer/utils/comm/group.h>
#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/async_once.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/reserve_async.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/when_any.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/settings.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>

using namespace dftracer::utils;
using namespace std::chrono_literals;

namespace {

using coro::CoroTask;
using coro::Scope;

constexpr std::size_t MIB = std::size_t{1} << 20;

void* soft_request() noexcept {
    return memory::detail::try_allocate(sizeof(coro::detail::ParkNode),
                                        alignof(std::max_align_t));
}

/// Refuses each soft request of a park entry's size until it ends: the hard cap
/// has no room, and the free blocks that need none are taken.
class FullHeap {
   public:
    FullHeap() {
        memory::detail::trim(memory::detail::Mode::All);
        memory::detail::set_hard_cap(memory::detail::backed_total());
        while (void* block = soft_request())
            taken_ = ::new (block) Block{taken_};
    }
    ~FullHeap() {
        while (taken_ != nullptr) {
            Block* next = taken_->next;
            memory::detail::deallocate(taken_);
            taken_ = next;
        }
        memory::detail::set_hard_cap(0);
    }
    FullHeap(const FullHeap&) = delete;
    FullHeap& operator=(const FullHeap&) = delete;

   private:
    struct Block {
        Block* next;
    };
    Block* taken_ = nullptr;
};

/// Parks each waiter at a full heap.
struct FullHeapExecutor : dftu_comm_test::QueueExecutor {
    void park(coro::detail::ParkNode& node) noexcept override {
        FullHeap full;
        const std::uint64_t before = memory::detail::debug_allocation_count();
        registry.park(node);
        allocations += memory::detail::debug_allocation_count() - before;
        ++parks;
        if (void* block = soft_request()) {
            memory::detail::deallocate(block);
            ++served;
        }
    }
    coro::TimerService* timers() noexcept override { return &timer_service; }

    coro::TimerService timer_service;
    std::uint64_t allocations = 0;
    int parks = 0;
    int served = 0;
};

struct Budget {
    Budget() {
        memory::Config config;
        config.budget = 64 * MIB;
        memory::configure(config);
    }
    ~Budget() { memory::configure(memory::Config{}); }
    Budget(const Budget&) = delete;
    Budget& operator=(const Budget&) = delete;
};

/// What the waits below wait for. Nothing ends one of them but a cancel.
struct Waits {
    FullHeapExecutor exec;
    comm::Communicator communicator =
        dftu_comm_test::make_communicator(2, exec);
    comm::Group world0 = communicator.world(0);
    coro::AsyncEvent event;
    coro::Channel<int> channel{1};
    coro::AsyncSemaphore semaphore{1};
    coro::AsyncMutex mutex;
    coro::AsyncOnce<int> once;
    Budget budget;
    memory::PoolHandle pool =
        memory::detail::Manager::get().root().child("task");
    memory::Reservation held = pool->try_reserve(48 * MIB);
    Scope* scope = nullptr;
    coro::AsyncEvent outside_event;
    dstd::Optional<coro::SpawnFuture<void>> outside;
};

CoroTask<void> on_event(Waits& w) { co_await w.event.wait(); }

CoroTask<void> on_receive(Waits& w) {
    auto item = co_await w.channel.receive();
    CHECK_FALSE(item);
}

CoroTask<void> on_send(Waits& w) {
    co_await w.channel.send(1);
    co_await w.channel.send(2);
}

CoroTask<void> on_semaphore(Waits& w) {
    co_await w.semaphore.acquire(1);
    co_await w.semaphore.acquire(1);
}

CoroTask<void> on_mutex(Waits& w) {
    co_await w.mutex.lock();
    co_await w.mutex.lock();
}

CoroTask<void> on_once(Waits& w) {
    auto inner = []() -> CoroTask<int> { co_return 1; };
    auto outer = [&]() -> CoroTask<int> {
        const int value = co_await w.once.get(inner);
        co_return value;
    };
    co_await w.once.get(outer);
}

CoroTask<void> on_when_all(Waits& w) {
    dstd::Vector<CoroTask<void>> tasks;
    tasks.push_back(on_event(w));
    tasks.push_back(on_receive(w));
    co_await coro::when_all(std::move(tasks));
}

CoroTask<void> on_when_any(Waits& w) {
    co_await coro::when_any(on_event(w), coro::timeout(1h, nullptr));
}

CoroTask<void> on_timeout(Waits&) { co_await coro::timeout(1h, nullptr); }

CoroTask<void> on_future(Waits& w) { co_await *w.outside; }

CoroTask<void> on_outside_event(Waits& w) { co_await w.outside_event.wait(); }

CoroTask<void> on_reserve(Waits& w) {
    auto granted = co_await coro::reserve_async(
        *w.pool, 32 * MIB, coro::ReserveAsync::Clock::time_point::max());
    CHECK_FALSE(granted);
}

CoroTask<void> on_comm_op(Waits& w) {
    comm::Op<void> call = w.world0.barrier();
    auto outcome = co_await call;
    CHECK_FALSE(outcome);
}

struct Kind {
    dstd::StringView name;
    CoroTask<void> (*wait)(Waits&);
};

constexpr Kind KINDS[] = {
    {"event", &on_event},       {"channel receive", &on_receive},
    {"channel send", &on_send}, {"semaphore", &on_semaphore},
    {"mutex", &on_mutex},       {"once", &on_once},
    {"when_all", &on_when_all}, {"when_any", &on_when_any},
    {"timeout", &on_timeout},   {"spawn future", &on_future},
    {"comm call", &on_comm_op}, {"reservation", &on_reserve},
};

enum class End { Success, Error, Stop };
enum class Wait { WhenAll, WhenAny, Future };

/// A run loop with a child that ends on a plain thread. The first post of that
/// thread waits until the driver looked for work and for parked waits.
struct HeldPostLoop : coro::Executor {
    void post(std::coroutine_handle<> handle) noexcept override {
        if (dstd::Thread::current_id() != driver) {
            holding.store(true);
            released.wait(false);
        }
        loop.post(handle);
    }
    void park(coro::detail::ParkNode& node) noexcept override {
        loop.park(node);
    }
    void unpark(coro::detail::ParkNode& node) noexcept override {
        loop.unpark(node);
    }

    /// Runs the loop until `done`.
    void drive(const std::atomic<bool>& done) {
        loop.drive_until([&] {
            if (child && !plain.joinable()) {
                plain = dstd::Thread([handle = child] {
                    handle.resume();
                    coro::drain_thread_local_destroys();
                });
            }
            // One pass of the loop asks at most 4 times.
            if (holding.load() && ++looks == 8) {
                released.store(true);
                released.notify_one();
            }
            return done.load();
        });
        plain.join();
    }

    coro::RunLoop loop;
    dstd::Thread::Id driver = dstd::Thread::current_id();
    std::coroutine_handle<> child;
    dstd::Thread plain;
    std::atomic<bool> holding{false};
    std::atomic<bool> released{false};
    int looks = 0;
};

/// Leaves its frame for the plain thread of the loop.
struct OnPlainThread {
    HeldPostLoop& exec;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) const noexcept {
        exec.child = handle;
    }
    void await_resume() const noexcept {}
};

CoroTask<int> ends_elsewhere(HeldPostLoop& exec, End end) {
    OnPlainThread elsewhere{exec};
    co_await elsewhere;
    if (end == End::Error) {
        dstd::Error error{dstd::Condition::InvalidArgument, "child failed"};
        co_await coro::fail_with(std::move(error));
    }
    if (end == End::Stop) co_await coro::stop_here();
    co_return 1;
}

/// Ends `state` as the task of a scope does.
coro::detail::Coro spawned(CoroTask<int> task,
                           dstd::SharedPtr<coro::SharedState<void>> state) {
    auto settled = co_await coro::settle(std::move(task));
    if (settled.error) {
        state->complete_with_error(std::move(*settled.error));
    } else if (settled.stopped) {
        state->complete_stopped();
    } else {
        state->complete();
    }
}

/// Destroys the awaiter when its last child posts it, as a shutdown on another
/// thread can. The child still holds the state of the wait then.
struct DestroyAtPost : dftu_comm_test::QueueExecutor {
    void post(std::coroutine_handle<> handle) noexcept override {
        if (awaiter && handle == awaiter->handle()) {
            awaiter.reset();
            left = parked();
            return;
        }
        QueueExecutor::post(handle);
    }

    dstd::Optional<CoroTask<void>> awaiter;
    std::size_t left = 1;
};

/// Suspends for good, in no registry, until the test resumes the handle.
struct Stay {
    dstd::Vector<std::coroutine_handle<>>& held;
    bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> handle) const {
        held.push_back(handle);
    }
    void await_resume() const noexcept {}
};

template <class T>
CoroTask<T> stays(dstd::Vector<std::coroutine_handle<>>& held) {
    Stay stay{held};
    co_await stay;
    if constexpr (!std::is_void_v<T>) co_return T{};
}

/// Moves `made`, waits on the new handle, and destroys the old one meanwhile.
template <class Handle>
void check_moved_handle(dstd::Vector<std::coroutine_handle<>>& held,
                        Handle made) {
    dftu_comm_test::QueueExecutor exec;
    dstd::Optional<Handle> old{std::move(made)};
    std::atomic<bool> done{false};
    dstd::Optional<dstd::Error> error;
    auto wait = [&]() -> CoroTask<void> {
        Handle moved{std::move(*old)};
        co_await moved;
    };
    exec.post(dftu_coro_test::drive(wait(), done, error).release());
    exec.run();
    CHECK(exec.parked() == 1);
    old.reset();
    CHECK(exec.parked() == 1);
    exec.cancel_all();
    exec.run();
    CHECK(done.load());
    for (std::coroutine_handle<> handle : held) handle.resume();
    coro::drain_thread_local_destroys();
}

/// An executor whose registry goes before what it holds.
struct ShortRegistry : dftu_comm_test::QueueExecutor {
    void park(coro::detail::ParkNode& node) noexcept override {
        parks->park(node);
    }
    void unpark(coro::detail::ParkNode& node) noexcept override {
        if (parks) {
            parks->unpark(node);
        } else {
            ++late;
        }
    }

    dstd::Optional<coro::detail::ParkRegistry> parks{std::in_place};
    int late = 0;
};

}  // namespace

TEST_CASE("a moved handle keeps its wait when the old one goes") {
    dstd::Vector<std::coroutine_handle<>> held;
    dstd::Vector<CoroTask<int>> tasks;
    tasks.push_back(stays<int>(held));
    SUBCASE("when_all") {
        check_moved_handle(held,
                           coro::when_all(stays<int>(held), stays<void>(held)));
    }
    SUBCASE("when_all of a vector") {
        check_moved_handle(held, coro::when_all(std::move(tasks)));
    }
    SUBCASE("when_any") {
        check_moved_handle(held,
                           coro::when_any(stays<int>(held), stays<void>(held)));
    }
    SUBCASE("when_any of a vector") {
        check_moved_handle(held, coro::when_any(std::move(tasks)));
    }
}

TEST_CASE("a wait that never ends outlives its registry") {
    End end = End::Success;
    SUBCASE("still parked") {}
    SUBCASE("its error job is destroyed") { end = End::Error; }
    SUBCASE("its stop job is destroyed") { end = End::Stop; }
    ShortRegistry exec;
    auto state = dstd::make_shared<coro::SharedState<void>>();
    dstd::Optional<coro::SpawnFuture<void>> future;
    future.emplace(state);
    auto wait = [&]() -> CoroTask<void> { co_await *future; };
    dstd::Optional<CoroTask<void>> task;
    task.emplace(wait());
    exec.post(task->handle());
    exec.run();
    REQUIRE(exec.parks->size() == 1);
    if (end == End::Error) {
        state->complete_with_error(
            dstd::Error{dstd::Condition::InvalidArgument, "child failed"});
    } else if (end == End::Stop) {
        state->complete_stopped();
    }
    // As a pool that shuts down does with a job it never ran.
    if (end != End::Success) {
        const std::coroutine_handle<> job = exec.take();
        REQUIRE(job);
        job.destroy();
    }
    exec.parks.reset();
    task.reset();
    future.reset();
    CHECK(exec.late == 0);
}

TEST_CASE("a frame on a plain thread wakes on the executor of the spawn") {
    dftu_comm_test::QueueExecutor exec;
    auto state = dstd::make_shared<coro::SharedState<void>>();
    state->executor = &exec;
    coro::SpawnFuture<void> future(state);
    bool done = false;
    auto wait = [&]() -> coro::detail::Coro {
        co_await future;
        done = true;
    };
    wait().release().resume();
    CHECK(exec.parked() == 1);
    state->complete();
    CHECK_FALSE(done);
    exec.run();
    CHECK(done);
    CHECK(exec.parked() == 0);
}

TEST_CASE("a wait for a child on a plain thread is parked until its post") {
    End end = End::Success;
    Wait kind = Wait::WhenAll;
    SUBCASE("when_all and success") {}
    SUBCASE("when_all and error") { end = End::Error; }
    SUBCASE("when_all and stop") { end = End::Stop; }
    SUBCASE("when_any and success") { kind = Wait::WhenAny; }
    SUBCASE("when_any and error") {
        kind = Wait::WhenAny;
        end = End::Error;
    }
    SUBCASE("when_any and stop") {
        kind = Wait::WhenAny;
        end = End::Stop;
    }
    SUBCASE("future and success") { kind = Wait::Future; }
    SUBCASE("future and error") {
        kind = Wait::Future;
        end = End::Error;
    }
    SUBCASE("future and stop") {
        kind = Wait::Future;
        end = End::Stop;
    }
    HeldPostLoop exec;
    auto state = dstd::make_shared<coro::SharedState<void>>();
    state->executor = &exec;
    std::atomic<bool> done{false};
    dstd::Optional<dstd::Error> error;
    bool resumed = false;
    auto parent = [&]() -> CoroTask<void> {
        if (kind == Wait::Future) {
            coro::SpawnFuture<void> future{state};
            co_await future;
        } else {
            dstd::Vector<CoroTask<int>> tasks;
            tasks.push_back(ends_elsewhere(exec, end));
            if (kind == Wait::WhenAll) {
                co_await coro::when_all(std::move(tasks));
            } else {
                co_await coro::when_any(std::move(tasks));
            }
        }
        resumed = true;
    };
    CoroTask<void> task = parent();
    // The loop below is the current executor while it runs a task.
    task.handle().promise().executor = &exec;
    exec.post(dftu_coro_test::drive(std::move(task), done, error).release());
    if (kind == Wait::Future)
        exec.post(spawned(ends_elsewhere(exec, end), state).release());
    exec.drive(done);
    CHECK(exec.looks >= 8);
    CHECK(resumed == (end == End::Success));
    CHECK(error.has_value() == (end == End::Error));
}

TEST_CASE("a wait that parks at a full heap ends at a cancel") {
    bool shutdown = false;
    SUBCASE("of its task") {}
    SUBCASE("of the executor") { shutdown = true; }
    for (const Kind& kind : KINDS) {
        CAPTURE(kind.name);
        CAPTURE(shutdown);
        Waits waits;
        REQUIRE(waits.held);
        REQUIRE(memory::detail::debug_allocation_count() > 0);
        FullHeapExecutor& exec = waits.exec;
        REQUIRE(exec.timer_service.start());
        // A thread that still starts may allocate, which the full heap refuses.
        std::atomic<bool> is_running{false};
        exec.timer_service.register_timeout(std::chrono::milliseconds(0),
                                            [&] { is_running.store(true); });
        while (!is_running.load()) std::this_thread::yield();
        std::atomic<bool> done{false};
        dstd::Optional<dstd::Error> error;
        // The future of a task that the cancel of the waiter does not reach.
        auto elsewhere = [&](Scope& scope) -> CoroTask<void> {
            waits.outside = scope.spawn_future(on_outside_event(waits));
            co_return;
        };
        std::atomic<bool> outside_done{false};
        auto outside_driver = dftu_coro_test::drive(coro::with_scope(elsewhere),
                                                    outside_done, error);
        exec.post(outside_driver.release());
        exec.run();
        const int parks_before = exec.parks;

        auto body = [&](Scope& scope) -> CoroTask<void> {
            waits.scope = &scope;
            scope.spawn(kind.wait(waits));
            co_return;
        };
        auto driver =
            dftu_coro_test::drive(coro::with_scope(body), done, error);
        exec.post(driver.release());
        exec.run();
        CHECK_FALSE(done.load());
        CHECK(exec.parks > parks_before);
        CHECK(exec.served == 0);
        CHECK(exec.allocations == 0);

        // Nothing else posts here, so a wait that the cancel misses never ends.
        if (shutdown)
            exec.cancel_all();
        else
            waits.scope->request_stop();
        exec.run();
        CHECK(done.load());
        CHECK_FALSE(error.has_value());

        // The children of a stopped when_all wait on until a shutdown.
        exec.cancel_all();
        exec.run();
        CHECK(outside_done.load());
        CHECK(exec.parked() == 0);
    }
}

TEST_CASE("a shielded wait ends at a set or a shutdown and at no cancel") {
    bool set = false;
    bool parks_first = true;
    SUBCASE("a set") { set = true; }
    SUBCASE("a shutdown") {}
    SUBCASE("a set after a cancel that came first") {
        set = true;
        parks_first = false;
    }
    dftu_comm_test::QueueExecutor exec;
    coro::AsyncEvent event;
    coro::AsyncEvent start;
    dstd::Optional<bool> result;
    auto wait = [&]() -> CoroTask<void> {
        auto begin = start.wait_shielded();
        const bool started = co_await begin;
        CHECK(started);
        auto waiting = event.wait_shielded();
        result = co_await waiting;
    };
    Scope* tasks = nullptr;
    auto body = [&](Scope& scope) -> CoroTask<void> {
        tasks = &scope;
        scope.spawn(wait());
        co_return;
    };
    std::atomic<bool> done{false};
    dstd::Optional<dstd::Error> error;
    if (parks_first) start.set();
    auto driver = dftu_coro_test::drive(coro::with_scope(body), done, error);
    exec.post(driver.release());
    exec.run();
    tasks->request_stop();
    exec.run();
    start.set();
    exec.run();
    CHECK_FALSE(result.has_value());
    if (set) {
        event.set();
    } else {
        exec.cancel_all();
    }
    exec.run();
    REQUIRE(result.has_value());
    CHECK(*result == set);
    CHECK(done.load());
    CHECK(exec.parked() == 0);
}

TEST_CASE("an awaiter destroyed after its post leaves the registry") {
    DestroyAtPost exec;
    coro::AsyncEvent event;
    auto child = [&]() -> CoroTask<void> { co_await event.wait(); };
    auto parent = [&](bool any) -> CoroTask<void> {
        if (any) {
            co_await coro::when_any(child(), coro::timeout(1h, nullptr));
        } else {
            co_await coro::when_all(child(), child());
        }
    };
    // A vector form of when_any takes no void task.
    auto value = [&]() -> CoroTask<int> {
        co_await event.wait();
        co_return 1;
    };
    auto parent_of_many = [&](bool any) -> CoroTask<void> {
        dstd::Vector<CoroTask<int>> tasks;
        tasks.push_back(value());
        if (any) {
            co_await coro::when_any(std::move(tasks));
        } else {
            co_await coro::when_all(std::move(tasks));
        }
    };
    bool any = false;
    bool many = false;
    SUBCASE("when_all") {}
    SUBCASE("when_any") { any = true; }
    SUBCASE("when_all of a vector") { many = true; }
    SUBCASE("when_any of a vector") { any = many = true; }
    exec.awaiter.emplace(many ? parent_of_many(any) : parent(any));
    exec.awaiter->handle().promise().executor = &exec;
    exec.QueueExecutor::post(exec.awaiter->handle());
    exec.run();
    REQUIRE(exec.parked() >= 2);
    event.set();
    exec.run();
    CHECK_FALSE(exec.awaiter.has_value());
    CHECK(exec.left == 0);
}

TEST_CASE("two tasks wait on one call" * doctest::skip()) {
    fresh_process::announce_abort();
    dftu_comm_test::QueueExecutor exec;
    comm::Communicator communicator =
        dftu_comm_test::make_communicator(2, exec);
    comm::Op<void> call = communicator.world(0).barrier();
    std::atomic<bool> done{false};
    dstd::Optional<dstd::Error> error;
    auto wait = [&]() -> CoroTask<void> {
        auto outcome = co_await call;
        CHECK(outcome);
    };
    for (int i = 0; i < 2; ++i) {
        exec.post(dftu_coro_test::drive(wait(), done, error).release());
        exec.run();
    }
}

TEST_CASE("a second wait on one awaitable ends the process") {
    CHECK(fresh_process::run("two tasks wait on one call", 300000)
              .aborted_with("coro: two waits on one awaitable at once"));
}

TEST_CASE("one node parks twice in a registry" * doctest::skip()) {
    fresh_process::announce_abort();
    dftu_comm_test::QueueExecutor exec;
    coro::detail::ParkNode node;
    node.executor = &exec;
    node.owner = {};
    exec.park(node);
    exec.park(node);
}

// Two threads that park one node both find it free before they reach the lock.
TEST_CASE("a registry refuses a node that it holds") {
    CHECK(fresh_process::run("one node parks twice in a registry", 300000)
              .aborted_with("coro: two waits on one awaitable at once"));
}
