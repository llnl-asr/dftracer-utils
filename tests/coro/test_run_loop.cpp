// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dftracer/utils/coro/async_mutex.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/run_loop.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/when_any.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <task_result.h>
#include <testing_runtime.h>

#include <atomic>
#include <chrono>
#include <numeric>
#include <thread>

using namespace dftracer::utils;

namespace {

// Every case here runs on a plain thread with no Runtime, which is the
// whole point: CoroTask::get() has to supply an executor of its own.

coro::CoroTask<int> spawn_and_sum(int n) {
    dstd::Vector<int> results(n, 0);
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (int i = 0; i < n; ++i) {
            scope.spawn([&results, i]() -> coro::CoroTask<void> {
                results[i] = i + 1;
                co_return;
            });
        }
        co_return;
    });
    co_return std::accumulate(results.begin(), results.end(), 0);
}

// Producers fill a channel narrower than the message count, so they must
// suspend on send and be resumed after the consumer drains. That wakeup is
// what silently vanished when no executor was bound to the thread.
coro::CoroTask<int> produce_consume(int producers, int per_producer) {
    auto channel = coro::make_channel<int>(2);
    int total = 0;

    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (int p = 0; p < producers; ++p) {
            scope.spawn([ch = channel->producer(),
                         per_producer]() mutable -> coro::CoroTask<void> {
                auto guard = ch.guard();
                for (int i = 0; i < per_producer; ++i) {
                    auto send_result = co_await ch.send(1);
                    if (!send_result) co_return;
                }
            });
        }

        scope.spawn([&channel, &total]() -> coro::CoroTask<void> {
            while (true) {
                auto item = co_await channel->receive();
                if (!item) break;
                total += *item;
            }
        });
        co_return;
    });

    co_return total;
}

}  // namespace

TEST_SUITE("RunLoop") {
    TEST_CASE("Spawned work completes without a runtime") {
        CHECK(dftu_utils_test::ok(spawn_and_sum(8).get()) == 36);
    }

    TEST_CASE("Channel senders resume after the consumer drains") {
        CHECK(dftu_utils_test::ok(produce_consume(4, 25).get()) == 100);
    }

    TEST_CASE("Nested get() drives its own subtree") {
        auto outer = []() -> coro::CoroTask<int> {
            int inner = dftu_utils_test::ok(spawn_and_sum(4).get());
            int mine = co_await spawn_and_sum(3);
            co_return inner + mine;
        };
        CHECK(dftu_utils_test::ok(outer().get()) == 16);
    }

    TEST_CASE("get() on a worker keeps serving the pool") {
        Runtime rt(2);
        auto task = [&]() -> coro::CoroTask<int> {
            // Runs on a worker, so this nested get() lends that worker to
            // the pool rather than parking it.
            co_return dftu_utils_test::ok(spawn_and_sum(6).get()) +
                dftu_utils_test::ok(produce_consume(2, 10).get());
        };
        CHECK(dftu_utils_test::ok(rt.submit(task()).get()) == 41);
        rt.shutdown();
    }

    TEST_CASE("A mutex waiter resumes on the thread of its own loop") {
        coro::AsyncMutex mutex;
        std::atomic<bool> holder_has_lock{false};
        std::atomic<bool> release{false};
        std::atomic<bool> waiter_started{false};
        dstd::Thread::Id waiter_thread;
        dstd::Thread::Id resumed_thread;

        dstd::Thread holder([&] {
            auto task = [&]() -> coro::CoroTask<void> {
                co_await mutex.lock();
                holder_has_lock.store(true);
                while (!release.load()) std::this_thread::yield();
                mutex.unlock();
            };
            dftu_utils_test::run_here(task());
        });
        while (!holder_has_lock.load()) std::this_thread::yield();

        dstd::Thread waiter([&] {
            waiter_thread = dstd::Thread::current_id();
            auto task = [&]() -> coro::CoroTask<void> {
                waiter_started.store(true);
                co_await mutex.lock();
                resumed_thread = dstd::Thread::current_id();
                mutex.unlock();
            };
            dftu_utils_test::run_here(task());
        });
        while (!waiter_started.load()) std::this_thread::yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        release.store(true);

        holder.join();
        waiter.join();
        CHECK(resumed_thread == waiter_thread);
    }

    TEST_CASE("A stalled loop ends the process" * doctest::skip()) {
        fresh_process::announce_abort();
        coro::RunLoop loop;
        bool done = false;
        loop.drive_until([&] { return done; });
    }

    TEST_CASE("A stalled loop reports instead of hanging") {
        auto result = fresh_process::run("A stalled loop ends the process");
        CHECK(result.aborted_with("coro: RunLoop stalled"));
    }

    TEST_CASE("A timeout on a RunLoop fires") {
        // Static, and the thread detached when it is late, so a loop that
        // never fires its timers fails the check below instead of hanging the
        // test.
        static std::atomic<bool> timed_out{false};
        static std::atomic<bool> finished{false};
        static std::atomic<bool> on_loop{false};
        static std::atomic<coro::Executor*> ran_on{nullptr};
        dstd::Thread runner([] {
            {
                // Bound here, as a get() on a thread with no executor runs on
                // the process runtime instead.
                coro::RunLoop loop;
                coro::CurrentScope bind{loop};
                auto task = []() -> coro::CoroTask<void> {
                    ran_on.store(coro::Executor::current());
                    co_await coro::timeout(std::chrono::milliseconds(20),
                                           coro::Executor::current()->timers());
                    timed_out.store(true);
                };
                dftu_utils_test::ok(task().get());
                on_loop.store(ran_on.load() == &loop);
            }
            // Set once the loop is gone, so a late flag frees nothing after it.
            finished.store(true);
        });

        // Wide, as Valgrind runs this file many times slower.
        const auto deadline = dstd::steady_now() + std::chrono::seconds(60);
        while (!finished.load() && dstd::steady_now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        // A thread that finished in time is joined, so its exit is done before
        // the memory exit check counts what is live.
        if (finished.load())
            runner.join();
        else
            runner.detach();
        CHECK(finished.load());
        CHECK(timed_out.load());
        CHECK(on_loop.load());
    }
}
