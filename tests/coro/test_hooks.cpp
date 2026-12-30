// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/failing.h>
#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/hooks.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/time.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <thread>

using namespace dftracer::utils;
using coro::CoroutineEvent;
using coro::CoroutineEventKind;

namespace {

struct Counts {
    std::atomic<std::size_t> enqueue{0};
    std::atomic<std::size_t> resume{0};
    std::atomic<std::size_t> suspend{0};
    std::atomic<std::size_t> finish{0};
    std::atomic<std::size_t> await_begin{0};
    std::atomic<std::size_t> await_end{0};
    std::atomic<std::size_t> off_worker{0};
};

template <std::atomic<std::size_t> Counts::* Member>
void count(void* user, const void*) {
    ++(static_cast<Counts*>(user)->*Member);
}

coro::CoroutineHooks counting_hooks(Counts& counts) {
    coro::CoroutineHooks hooks;
    hooks.user = &counts;
    hooks.enqueue = [](void* user, const void*, coro::CoroutineOrigin) {
        ++static_cast<Counts*>(user)->enqueue;
    };
    hooks.resume = [](void* user, const void*) {
        auto* c = static_cast<Counts*>(user);
        ++c->resume;
        if (coro::current_worker_index() < 0) ++c->off_worker;
    };
    hooks.suspend = &count<&Counts::suspend>;
    hooks.finish = &count<&Counts::finish>;
    hooks.await_begin = &count<&Counts::await_begin>;
    hooks.await_end = &count<&Counts::await_end>;
    return hooks;
}

/// The coroutines that a hook named and that did not end yet, by address.
struct Ledger {
    std::mutex mutex;
    dstd::HashMap<const void*, int> open;
    std::size_t finished = 0;
    std::size_t unknown_ends = 0;
    /// The awaits of each coroutine that began and did not end yet.
    dstd::HashMap<const void*, int> open_awaits;
    std::size_t awaits = 0;
    /// A second begin before the end, or an end without a begin.
    std::size_t unpaired = 0;
    /// A slice or an await that ended out of order on its thread.
    std::size_t misnested = 0;

    void begin(const void* coroutine) {
        const std::lock_guard lock(mutex);
        open.emplace(coroutine, 0);
    }
};

/// The slices and the awaits that run on this thread, the last one on top.
thread_local dstd::Vector<const void*> t_running;

void go_back(void* user, const void* coroutine) {
    auto* l = static_cast<Ledger*>(user);
    if (!t_running.empty() && t_running.back() == coroutine) {
        t_running.pop_back();
        return;
    }
    const std::lock_guard lock(l->mutex);
    ++l->misnested;
}

coro::CoroutineHooks ledger_hooks(Ledger& ledger) {
    coro::CoroutineHooks hooks;
    hooks.user = &ledger;
    hooks.enqueue = [](void* user, const void* coroutine,
                       coro::CoroutineOrigin) {
        static_cast<Ledger*>(user)->begin(coroutine);
    };
    hooks.resume = [](void*, const void* coroutine) {
        t_running.push_back(coroutine);
    };
    hooks.suspend = &go_back;
    hooks.await_return = &go_back;
    hooks.finish = [](void* user, const void* coroutine) {
        auto* l = static_cast<Ledger*>(user);
        const std::lock_guard lock(l->mutex);
        ++l->finished;
        if (l->open.erase(coroutine) == 0) ++l->unknown_ends;
    };
    hooks.await_begin = [](void* user, const void* coroutine) {
        auto* l = static_cast<Ledger*>(user);
        t_running.push_back(coroutine);
        l->begin(coroutine);
        const std::lock_guard lock(l->mutex);
        ++l->awaits;
        if (++l->open_awaits[coroutine] != 1) ++l->unpaired;
    };
    hooks.await_end = [](void* user, const void* coroutine) {
        auto* l = static_cast<Ledger*>(user);
        const std::lock_guard lock(l->mutex);
        if (l->open_awaits.erase(coroutine) == 0) ++l->unpaired;
    };
    return hooks;
}

/// Passes each callback on to the table of a log and counts it.
struct Relay {
    const coro::CoroutineHooks* log = nullptr;
    std::atomic<std::size_t> events{0};
    std::atomic<std::size_t> idle_after_events{0};
    std::atomic<bool> wrote{false};
};

template <void (*coro::CoroutineHooks::*Callback)(void*, const void*)>
void relay(void* user, const void* coroutine) {
    auto* r = static_cast<Relay*>(user);
    ++r->events;
    r->wrote = true;
    (r->log->*Callback)(r->log->user, coroutine);
}

coro::CoroutineHooks relay_hooks(Relay& state) {
    coro::CoroutineHooks hooks;
    hooks.user = &state;
    hooks.enqueue = [](void* user, const void* coroutine,
                       coro::CoroutineOrigin origin) {
        auto* r = static_cast<Relay*>(user);
        ++r->events;
        r->log->enqueue(r->log->user, coroutine, origin);
    };
    hooks.resume = &relay<&coro::CoroutineHooks::resume>;
    hooks.suspend = &relay<&coro::CoroutineHooks::suspend>;
    hooks.finish = &relay<&coro::CoroutineHooks::finish>;
    hooks.await_begin = &relay<&coro::CoroutineHooks::await_begin>;
    hooks.await_return = &relay<&coro::CoroutineHooks::await_return>;
    hooks.await_end = &relay<&coro::CoroutineHooks::await_end>;
    hooks.idle = [](void* user) {
        auto* r = static_cast<Relay*>(user);
        r->log->idle(r->log->user);
        if (r->wrote.exchange(false)) ++r->idle_after_events;
    };
    return hooks;
}

coro::CoroTask<void> yield_twice() {
    co_await coro::yield();
    co_await coro::yield();
}

coro::CoroTask<int> inline_child() { co_return 1; }

coro::CoroTask<void> await_inline(std::atomic<int>& sum) {
    const int value = co_await inline_child();
    sum.fetch_add(value);
}

coro::CoroTask<void> spawn_yielders(coro::Scope& scope, std::size_t children) {
    for (std::size_t i = 0; i < children; ++i) scope.spawn(yield_twice());
    co_return;
}

coro::CoroTask<void> fails(bool waits) {
    if (waits) co_await coro::yield();
    co_await coro_test::failing_task("planned");
}

/// Ends with the error of @p depth awaits below it.
coro::CoroTask<void> fails_below(int depth, bool waits) {
    if (depth == 0)
        co_await fails(waits);
    else
        co_await fails_below(depth - 1, waits);
}

using IntResult = dstd::Expected<int, int>;
coro::CoroTask<IntResult> refused(bool waits) {
    if (waits) co_await coro::yield();
    co_return dstd::Unexpected(7);
}
coro::CoroTask<IntResult> refused_below(bool waits) {
    auto below = refused(waits);
    co_return co_await coro::or_fail(std::move(below));
}

coro::CoroTask<void> stops(bool waits) {
    if (waits) co_await coro::yield();
    co_await coro::stop_here();
}
coro::CoroTask<void> stops_below(bool waits) { co_await stops(waits); }

coro::CoroTask<void> sleeps() { co_await coro::sleep(std::chrono::hours(1)); }
coro::CoroTask<void> sleeps_below() { co_await sleeps(); }

coro::AsyncGenerator<int> numbers(bool waits) {
    for (int i = 0;; ++i) {
        if (waits) co_await coro::yield();
        co_yield i;
    }
}

coro::CoroTask<void> settle_each(bool waits) {
    auto failing = co_await coro::settle(fails_below(3, waits));
    CHECK(failing.error);
    auto stopped = co_await coro::settle(stops_below(waits));
    CHECK(stopped.stopped);
    const auto refusal = co_await refused_below(waits);
    CHECK(!refusal);
}

coro::CoroTask<void> take_two(bool waits) {
    auto source = numbers(waits);
    (void)co_await source.next();
    (void)co_await source.next();
}

coro::CoroTask<void> stop_sleepers(coro::Scope& scope) {
    for (int i = 0; i < 8; ++i) scope.spawn(sleeps_below());
    co_await coro::sleep(std::chrono::milliseconds(1));
    scope.request_stop();
}

coro::CoroTask<void> wait_for_two() {
    co_await coro::when_all(yield_twice(), yield_twice());
}

coro::CoroTask<void> gets() {
    co_await yield_twice();
    dftu_utils_test::ok(yield_twice().get());
}

coro::CoroTask<void> awaits_done() {
    auto plain = inline_child();
    CHECK(plain.get().has_value());
    co_await yield_twice();
    auto done = inline_child();
    done.handle().resume();
    REQUIRE(done.done());
    CHECK(co_await std::move(done) == 1);
    auto also_done = inline_child();
    also_done.handle().resume();
    const auto outcome = co_await coro::settle(std::move(also_done));
    CHECK(outcome.value);
}

coro::AsyncGenerator<int> three() {
    for (int i = 0; i < 3; ++i) {
        co_await coro::yield();
        co_yield i;
    }
}
coro::CoroTask<void> take_all() {
    auto source = three();
    int items = 0;
    while (true) {
        const auto item = co_await source.next();
        if (!item) break;
        ++items;
    }
    CHECK(items == 3);
    // A read after the end reads nothing.
    const auto after = co_await source.next();
    CHECK(!after);
}

/// Runs @p children tasks that each yield twice, in one scope on @p rt.
void run_yielders(Runtime& rt, std::size_t children) {
    dftu_utils_test::ok(
        rt.block_on(coro::with_scope([children](coro::Scope& scope) {
            return spawn_yielders(scope, children);
        })));
}

}  // namespace

TEST_SUITE("CoroutineHooks") {
    TEST_CASE("each slice of a coroutine shows a resume and a suspend") {
        Counts counts;
        const coro::CoroutineHooks hooks = counting_hooks(counts);
        coro::set_coroutine_hooks(&hooks);
        {
            Runtime rt(2);
            constexpr std::size_t CHILDREN = 16;
            run_yielders(rt, CHILDREN);
            rt.shutdown();
            coro::set_coroutine_hooks(nullptr);
            CHECK(counts.resume.load() == counts.suspend.load());
            CHECK(counts.finish.load() >= CHILDREN);
            // Each child: its spawn and two yields, each with three slices.
            CHECK(counts.resume.load() >= 3 * CHILDREN);
            CHECK(counts.enqueue.load() >= CHILDREN);
            CHECK(counts.off_worker.load() == 0);
        }
        coro::set_coroutine_hooks(nullptr);
    }

    TEST_CASE("a task run on the stack of its awaiter shows its await") {
        Counts counts;
        const coro::CoroutineHooks hooks = counting_hooks(counts);
        coro::set_coroutine_hooks(&hooks);
        Runtime rt(1);
        std::atomic<int> sum{0};
        dftu_utils_test::ok(rt.block_on(await_inline(sum)));
        rt.shutdown();
        coro::set_coroutine_hooks(nullptr);
        CHECK(sum.load() == 1);
        CHECK(counts.await_begin.load() >= 1);
        CHECK(counts.await_begin.load() == counts.await_end.load());
    }

    TEST_CASE("each coroutine that began reports one end") {
        const struct {
            const char* name;
            coro::CoroTask<void> (*task)();
        } ways[] = {
            {"value", [] { return yield_twice(); }},
            {"error and stop at once", [] { return settle_each(false); }},
            {"error and stop later", [] { return settle_each(true); }},
            {"stop from outside",
             []() -> coro::CoroTask<void> {
                 co_await coro::with_scope(stop_sleepers);
             }},
            {"generator left early", [] { return take_two(false); }},
            {"waiting generator left early", [] { return take_two(true); }},
            {"when_all", [] { return wait_for_two(); }},
            {"blocking get", [] { return gets(); }},
            {"task that is done", [] { return awaits_done(); }},
            {"generator read to its end", [] { return take_all(); }},
        };
        for (const auto& way : ways) {
            for (const std::size_t threads : {1, 4}) {
                CAPTURE(way.name);
                CAPTURE(threads);
                Ledger ledger;
                const coro::CoroutineHooks hooks = ledger_hooks(ledger);
                {
                    Runtime rt(threads);
                    coro::set_coroutine_hooks(&hooks);
                    dftu_utils_test::ok(rt.block_on(way.task()));
                    rt.shutdown();
                }
                coro::set_coroutine_hooks(nullptr);
                CHECK(ledger.finished > 0);
                CHECK(ledger.open.empty());
                CHECK(ledger.awaits > 0);
                CHECK(ledger.unpaired == 0);
                CHECK(ledger.open_awaits.empty());
                CHECK(ledger.misnested == 0);
            }
        }
    }

    TEST_CASE("a task that fails reports its end once") {
        // Only tasks run here, and each is named before it ends.
        Ledger ledger;
        const coro::CoroutineHooks hooks = ledger_hooks(ledger);
        Runtime rt(1);
        coro::set_coroutine_hooks(&hooks);
        dftu_utils_test::ok(rt.block_on(settle_each(true)));
        rt.shutdown();
        coro::set_coroutine_hooks(nullptr);
        CHECK(ledger.unknown_ends == 0);
    }

    TEST_CASE("each executor shows the slices that it runs") {
        Counts counts;
        const coro::CoroutineHooks hooks = counting_hooks(counts);
        coro::RunLoop loop;
        auto task = yield_twice();
        const auto handle = task.handle();
        coro::set_coroutine_hooks(&hooks);
        loop.post(handle);
        loop.drive_until([&] { return handle.done(); });
        coro::set_coroutine_hooks(nullptr);
        CHECK(counts.resume.load() == 3);
        CHECK(counts.suspend.load() == 3);
    }

    TEST_CASE("the fields before await_return keep their places") {
        const auto slice = [](void*, const void*) {};
        const auto idle = [](void*) {};
        const coro::CoroutineHooks hooks{
            nullptr, [](void*, const void*, coro::CoroutineOrigin) {},
            slice,   slice,
            slice,   slice,
            slice,   idle};
        CHECK(hooks.await_end == +slice);
        CHECK(hooks.idle == +idle);
        CHECK(hooks.await_return == nullptr);
    }

    TEST_CASE("a table with no await_begin sees no return and no end") {
        Counts counts;
        coro::CoroutineHooks hooks = counting_hooks(counts);
        hooks.await_begin = nullptr;
        hooks.await_return = hooks.await_end;
        coro::set_coroutine_hooks(&hooks);
        Runtime rt(1);
        dftu_utils_test::ok(rt.block_on(gets()));
        rt.shutdown();
        coro::set_coroutine_hooks(nullptr);
        CHECK(counts.finish.load() > 0);
        CHECK(counts.await_end.load() == 0);
    }

    TEST_CASE("a removed table sees no more events on the same workers") {
        Counts counts;
        const coro::CoroutineHooks hooks = counting_hooks(counts);
        coro::set_coroutine_hooks(&hooks);
        Runtime rt(1);
        dftu_utils_test::ok(rt.block_on(yield_twice()));
        const std::size_t before_removal = counts.resume.load();
        CHECK(before_removal > 0);
        coro::set_coroutine_hooks(nullptr);
        // A slice that began before the removal may still report its suspend.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const std::size_t after_removal = counts.resume.load();
        dftu_utils_test::ok(rt.block_on(yield_twice()));
        rt.shutdown();
        CHECK(counts.resume.load() == after_removal);
        CHECK(coro::current_worker_index() == -1);
    }

    TEST_CASE("the event log gives each worker's events in order") {
        // A worker hands over a chunk each time it goes idle and nobody reads
        // before the end, so there is a chunk for each event it can write.
        coro::CoroutineEventLog log(
            {.chunk_events = 16, .chunks_per_worker = 4096});
        log.start();
        {
            Runtime rt(4);
            constexpr std::size_t CHILDREN = 200;
            run_yielders(rt, CHILDREN);
            rt.shutdown();
        }
        log.stop();

        std::size_t resumes = 0;
        std::size_t ends = 0;
        std::size_t finishes = 0;
        std::size_t out_of_order = 0;
        dstd::HashMap<std::int32_t, std::int64_t> last;
        const std::size_t total = log.drain([&](const CoroutineEvent& event) {
            if (event.kind == CoroutineEventKind::Resume) ++resumes;
            if (event.kind == CoroutineEventKind::Suspend) ++ends;
            if (event.kind == CoroutineEventKind::Finish) ++finishes;
            if (event.worker < 0) return;
            auto [it, inserted] = last.emplace(event.worker, event.time_ns);
            if (!inserted) {
                if (event.time_ns < it->second) ++out_of_order;
                it->second = event.time_ns;
            }
        });
        CHECK(log.dropped() == 0);
        CHECK(total > 0);
        CHECK(resumes == ends);
        CHECK(finishes >= 200);
        CHECK(out_of_order == 0);
        CHECK(log.drain([](const CoroutineEvent&) {}) == 0);
    }

    TEST_CASE("a log that nobody reads drops and counts, and a read frees it") {
        auto burst = []() -> coro::CoroTask<void> {
            co_await coro::with_scope(
                [](coro::Scope& scope) -> coro::CoroTask<void> {
                    for (int i = 0; i < 100; ++i) scope.spawn(yield_twice());
                    co_return;
                });
        };
        coro::CoroutineEventLogOptions options;
        options.chunk_events = 8;
        options.chunks_per_worker = 2;
        coro::CoroutineEventLog log(options);
        log.start();
        Runtime rt(1);
        dftu_utils_test::ok(rt.block_on(burst()));
        CHECK(log.dropped() > 0);
        std::size_t seen = 0;
        log.drain([&](const CoroutineEvent&) { ++seen; });
        CHECK(seen > 0);

        dftu_utils_test::ok(rt.block_on(burst()));
        rt.shutdown();
        log.stop();
        std::size_t seen_after_read = 0;
        log.drain([&](const CoroutineEvent& event) {
            if (event.worker >= 0) ++seen_after_read;
        });
        CHECK(seen_after_read > 0);
    }

    TEST_CASE("a worker that is often idle loses no event") {
        coro::CoroutineEventLogOptions options;
        options.chunk_events = 512;
        options.chunks_per_worker = 2;
        coro::CoroutineEventLog log(options);
        // The first runtime can install the hooks of the monitor.
        {
            const Runtime first(1);
        }
        log.start();
        Relay state;
        state.log = coro::coroutine_hooks();
        const coro::CoroutineHooks hooks = relay_hooks(state);
        coro::set_coroutine_hooks(&hooks);
        Runtime rt(1);
        for (std::size_t i = 0; i < 5 * options.chunks_per_worker; ++i) {
            const std::size_t before = state.idle_after_events.load();
            dftu_utils_test::ok(rt.block_on(yield_twice()));
            while (state.idle_after_events.load() == before) {
                std::this_thread::yield();
            }
        }
        rt.shutdown();
        coro::set_coroutine_hooks(nullptr);

        CHECK(state.idle_after_events.load() > options.chunks_per_worker);
        CHECK(log.dropped() == 0);
        CHECK(log.drain([](const CoroutineEvent&) {}) == state.events.load());
    }

    TEST_CASE("a read beside a busy worker gives each kept event once") {
        coro::CoroutineEventLogOptions options;
        options.chunk_events = 4;
        options.chunks_per_worker = 3;
        coro::CoroutineEventLog log(options);
        log.start();
        const coro::CoroutineHooks* hooks = coro::coroutine_hooks();
        constexpr std::size_t READS = 100000;
        std::atomic<bool> enough{false};
        std::uintptr_t written = 0;
        dstd::Thread worker([&] {
            coro::set_current_worker_index(0);
            while (!enough.load(std::memory_order_relaxed)) {
                ++written;
                hooks->resume(hooks->user,
                              reinterpret_cast<const void*>(written));
                if (written % 7 == 0) hooks->idle(hooks->user);
            }
            hooks->idle(hooks->user);
        });
        std::uintptr_t last = 0;
        std::size_t out_of_order = 0;
        std::size_t seen = 0;
        auto read = [&](const CoroutineEvent& event) {
            const auto id = reinterpret_cast<std::uintptr_t>(event.coroutine);
            if (id <= last) ++out_of_order;
            last = id;
        };
        while (seen < READS) seen += log.drain(read);
        enough.store(true, std::memory_order_relaxed);
        worker.join();
        seen += log.drain(read);
        log.stop();

        CHECK(out_of_order == 0);
        CHECK(seen + log.dropped() == written);
    }

    TEST_CASE("a second log on the same workers sees only its own events") {
        coro::CoroutineEventLog first;
        coro::CoroutineEventLog second;
        Runtime rt(1);

        first.start();
        dftu_utils_test::ok(rt.block_on(yield_twice()));
        // The worker hands over its partial chunk when it goes idle.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        first.stop();
        std::size_t first_worker_events = 0;
        first.drain([&](const CoroutineEvent& event) {
            if (event.worker >= 0) ++first_worker_events;
        });
        dftu_utils_test::ok(rt.block_on(yield_twice()));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        second.start();
        dftu_utils_test::ok(rt.block_on(yield_twice()));
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        second.stop();
        rt.shutdown();

        CHECK(first_worker_events > 0);
        CHECK(first.drain([](const CoroutineEvent&) {}) == 0);
        CHECK(second.drain([](const CoroutineEvent&) {}) > 0);
    }
}
