// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <comm/support.h>
#include <coro/drive.h>
#include <dftracer/utils/comm/group.h>
#include <dftracer/utils/comm/op.h>
#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <string_view>
#include <thread>
#include <utility>

using namespace dftracer::utils;

namespace {

using dftu_comm_test::make_communicator;
using dftu_coro_test::drive;

/// Waits on @p op and sets @p parked once the wait has suspended, so a stop
/// sent after the flag finds the call parked. A stop that comes before the
/// wait ends the task at the co_await and never touches the call.
struct ParkedWait {
    comm::Op<void>& op;
    std::atomic<bool>& parked;

    bool await_ready() const noexcept { return op.await_ready(); }
    template <class Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) {
        std::atomic<bool>* flag = &parked;
        const bool suspended = op.await_suspend(handle);
        flag->store(true, std::memory_order_release);
        return suspended;
    }
    dstd::Result<void> await_resume() { return op.await_resume(); }
};

/// Two ranks on an executor that only queues, and what a barrier that parks on
/// it leaves for the test to look at.
struct ParkedPair {
    dftu_comm_test::QueueExecutor exec;
    comm::Communicator communicator = make_communicator(2, exec);
    comm::Group world0 = communicator.world(0);
    comm::Group world1 = communicator.world(1);
    dstd::Optional<comm::Op<void>> parked;
    std::atomic<bool> registered{false};
};

/// Stops the armed scope from inside a park: after the registry read the
/// owner's cancel flag and before the wait is queued.
struct StopInParkExecutor : dftu_comm_test::QueueExecutor {
    void park(coro::detail::ParkNode& node) noexcept override {
        registry.park(node);
        if (coro::Scope* scope = std::exchange(armed, nullptr)) {
            scope->request_stop();
            ++stopped;
        }
    }

    coro::Scope* armed = nullptr;
    int stopped = 0;
};

/// Once armed, runs the handle posted last first, as a pool can with two jobs
/// of one stop.
struct NewestFirstExecutor : dftu_comm_test::QueueExecutor {
    void post(std::coroutine_handle<> handle) noexcept override {
        std::lock_guard<std::mutex> lock(mutex);
        ready.insert(armed ? ready.begin() : ready.end(), handle);
    }

    bool armed = false;
};

}  // namespace

TEST_SUITE("CommOp") {
    TEST_CASE("test, wait and co_await give the outcome of one call") {
        Runtime rt(2);
        comm::Communicator communicator = make_communicator(2, *rt.executor());
        comm::Group world0 = communicator.world(0);
        comm::Op<void> call = world0.barrier();

        CHECK_FALSE(call.test());
        CHECK(call.status() == comm::OpStatus::Pending);

        std::atomic<bool> peer_ok{false};
        std::atomic<bool> peer_done{false};
        std::thread peer([&] {
            comm::Group world1 = communicator.world(1);
            comm::Op<void> other = world1.barrier();
            auto outcome = other.wait();
            peer_ok.store(outcome.has_value(), std::memory_order_release);
            peer_done.store(true, std::memory_order_release);
        });

        dftu_utils_test::ok(call.wait());
        CHECK(call.test());
        CHECK(call.status() == comm::OpStatus::Ok);
        dftu_utils_test::ok(call.wait());
        peer.join();
        CHECK(peer_done.load());
        CHECK(peer_ok.load());
    }

    TEST_CASE("a call awaited by both ranks ends once for both") {
        dftu_comm_test::World world(2);
        auto errors =
            world.run([](comm::Group group,
                         std::uint32_t) -> coro::CoroTask<dstd::Result<void>> {
                comm::Op<void> call = group.barrier();
                auto awaited = co_await call;
                if (!awaited) co_return std::move(awaited).error();
                auto waited = call.wait();
                co_return waited;
            });
        CHECK_FALSE(errors[0].has_value());
        CHECK_FALSE(errors[1].has_value());
    }

    TEST_CASE("a cancel that races the completion leaves one outcome") {
        for (std::uint32_t round = 0; round < 200; ++round) {
            dftu_comm_test::QueueExecutor exec;
            comm::Communicator communicator = make_communicator(2, exec);
            comm::Group world0 = communicator.world(0);
            comm::Group world1 = communicator.world(1);
            comm::Op<void> call = world0.barrier();

            std::atomic<int> first_outcome{0};
            std::atomic<bool> peer_ok{false};
            std::atomic<bool> peer_second_ok{false};
            std::thread peer([&] {
                comm::Op<void> other = world1.barrier();
                auto outcome = other.wait();
                peer_ok.store(outcome.has_value(), std::memory_order_release);
                // The second call needs both ranks, so it follows what rank 0
                // saw: a group that a cancel aborted has no second call.
                dftu_comm_test::spin_until([&] {
                    return first_outcome.load(std::memory_order_acquire) != 0;
                });
                if (first_outcome.load(std::memory_order_acquire) != 1) return;
                comm::Op<void> again = world1.barrier();
                peer_second_ok.store(again.wait().has_value(),
                                     std::memory_order_release);
            });

            if (round % 2 == 0) call.cancel();
            auto first = call.wait();
            first_outcome.store(first.has_value() ? 1 : 2,
                                std::memory_order_release);

            // A call that ended Ok leaves the group healthy, so the next call
            // of both ranks must meet. A cancel of a finished call must not
            // abort it.
            bool rank0_second_ok = false;
            if (first.has_value()) {
                comm::Op<void> again = world0.barrier();
                rank0_second_ok = again.wait().has_value();
            }
            peer.join();
            CHECK(rank0_second_ok == first.has_value());
            CHECK(peer_second_ok.load() == first.has_value());
            CHECK(peer_ok.load() == first.has_value());

            // One outcome, and it does not change.
            CHECK(call.test());
            CHECK(call.status() != comm::OpStatus::Pending);
            auto second = call.wait();
            CHECK((call.status() == comm::OpStatus::Canceled) ==
                  !first.has_value());
            CHECK((call.status() == comm::OpStatus::Ok) == first.has_value());
            CHECK(first.has_value() == second.has_value());
            if (!first.has_value()) {
                CHECK(first.error().is(dstd::Condition::Cancelled));
                CHECK(dftu_comm_test::has_text(first.error(), "canceled"));
                CHECK(second.error().message() == first.error().message());
            }
        }
    }

    TEST_CASE("canceling a call that already ended keeps its outcome") {
        dftu_comm_test::World world(2);
        auto errors = world.run(
            [](comm::Group group,
               std::uint32_t rank) -> coro::CoroTask<dstd::Result<void>> {
                comm::Op<void> call = group.barrier();
                auto first = co_await call;
                if (!first) co_return std::move(first).error();
                if (rank == 0) call.cancel();
                // The group was not aborted, so the next call ends for both.
                auto second = co_await group.barrier();
                co_return second;
            });
        CHECK_FALSE(errors[0].has_value());
        CHECK_FALSE(errors[1].has_value());
    }

    TEST_CASE("a cancel of the waiting task wakes it and aborts the group") {
        ParkedPair pair;
        auto& [exec, communicator, world0, world1, parked, registered] = pair;
        std::atomic<bool> resumed{false};
        dstd::Optional<dstd::Error> woke_with;

        auto body = [&]() -> coro::detail::Coro {
            parked = world0.barrier();
            registered.store(true, std::memory_order_release);
            auto outcome = co_await *parked;
            if (!outcome) woke_with = std::move(outcome).error();
            resumed.store(true, std::memory_order_release);
        };
        auto frame = body();
        exec.post(frame.release());
        exec.run();
        CHECK(registered.load());
        CHECK_FALSE(resumed.load());
        CHECK(exec.parked() == 1);

        // What a shutdown does: every parked waiter is woken as cancelled.
        exec.cancel_all();
        CHECK_FALSE(resumed.load());
        exec.run();

        CHECK(resumed.load());
        CHECK(exec.parked() == 0);
        REQUIRE(woke_with.has_value());
        CHECK(woke_with->is(dstd::Condition::Cancelled));
        CHECK(dftu_comm_test::has_text(*woke_with, "aborted by rank 0"));
        REQUIRE(parked.has_value());
        auto ended = parked->wait();
        REQUIRE_FALSE(ended.has_value());
        CHECK(ended.error().message() == woke_with->message());

        // The peers end with the same error, on their pending and later calls.
        comm::Op<void> later = world1.barrier();
        auto later_outcome = later.wait();
        REQUIRE_FALSE(later_outcome.has_value());
        CHECK(later_outcome.error().message() == woke_with->message());
    }

    TEST_CASE("a handle that waits again forgets an earlier cancel") {
        dftu_comm_test::QueueExecutor exec;
        comm::Communicator canceled = make_communicator(2, exec);
        comm::Communicator communicator = make_communicator(2, exec);
        comm::Group world0 = communicator.world(0);
        comm::Group world1 = communicator.world(1);
        bool done_before = false;
        SUBCASE("for a call that is done") { done_before = true; }
        SUBCASE("for a call in flight") {}
        dstd::Optional<comm::Op<void>> peer;
        dstd::Optional<bool> first;
        dstd::Optional<bool> second;
        // Not a task, so a cancel resumes it.
        auto body = [&]() -> coro::detail::Coro {
            comm::Op<void> call = canceled.world(0).barrier();
            auto outcome = co_await call;
            first = outcome.has_value();
            call = world0.barrier();
            if (done_before) peer = world1.barrier();
            outcome = co_await call;
            second = outcome.has_value();
        };
        exec.post(body().release());
        exec.run();
        exec.cancel_all();
        exec.run();
        CHECK(first == false);
        if (!done_before) {
            CHECK_FALSE(second.has_value());
            peer = world1.barrier();
            exec.run();
        }
        CHECK(second == true);
    }

    TEST_CASE("a woken task that holds no wait never resumes") {
        bool by_copy = false;
        SUBCASE("and its handle takes the next call by move") {}
        SUBCASE("and its handle takes the next call by copy") {
            by_copy = true;
        }
        ParkedPair pair;
        auto& [exec, communicator, world0, world1, parked, registered] = pair;
        std::atomic<bool> body_end{false};
        std::atomic<bool> driver_done{false};
        dstd::Optional<dstd::Error> driver_error;

        auto body = [&]() -> coro::CoroTask<void> {
            parked = world0.barrier();
            registered.store(true, std::memory_order_release);
            auto outcome = co_await *parked;
            (void)outcome;
            body_end.store(true, std::memory_order_release);
        };
        auto driver = drive(body(), driver_done, driver_error);
        exec.post(driver.release());
        exec.run();
        CHECK(registered.load());
        CHECK(exec.parked() == 1);

        exec.cancel_all();
        exec.run();

        CHECK(driver_done.load());
        CHECK_FALSE(body_end.load());
        CHECK(exec.parked() == 0);
        REQUIRE(parked.has_value());
        CHECK(parked->test());
        auto ended = parked->wait();
        REQUIRE_FALSE(ended.has_value());
        CHECK(ended.error().is(dstd::Condition::Cancelled));

        comm::Op<void> later = world1.barrier();
        auto later_outcome = later.wait();
        REQUIRE_FALSE(later_outcome.has_value());
        CHECK(later_outcome.error().message() == ended.error().message());

        // The stopped wait leaves nothing in the handle for its next call.
        comm::Communicator fresh = make_communicator(2, exec);
        comm::Group fresh0 = fresh.world(0);
        comm::Group fresh1 = fresh.world(1);
        comm::Op<void> next = fresh0.barrier();
        comm::Op<void> peer = fresh1.barrier();
        if (by_copy)
            *parked = next;
        else
            *parked = std::move(next);
        bool next_ok = false;
        auto again = [&]() -> coro::CoroTask<void> {
            auto outcome = co_await *parked;
            next_ok = outcome.has_value();
        };
        driver_done.store(false);
        exec.post(drive(again(), driver_done, driver_error).release());
        exec.run();
        CHECK(driver_done.load());
        CHECK(next_ok);
        next = fresh0.barrier();
        peer = fresh1.barrier();
        CHECK(next.wait().has_value());
        CHECK(peer.wait().has_value());
    }

    TEST_CASE("a handle awaited again after a stop gives the call's outcome") {
        ParkedPair pair;
        auto& [exec, communicator, world0, world1, parked, registered] = pair;
        std::atomic<bool> driver_done{false};
        dstd::Optional<dstd::Error> driver_error;
        dstd::Optional<bool> outcome_ok;
        parked = world0.barrier();
        auto body = [&]() -> coro::CoroTask<void> {
            auto outcome = co_await *parked;
            outcome_ok = outcome.has_value();
        };
        exec.post(drive(body(), driver_done, driver_error).release());
        exec.run();
        REQUIRE(exec.parked() == 1);

        // The peer ends the call after the wait left it and before the job that
        // aborts the group.
        exec.cancel_all();
        comm::Op<void> peer = world1.barrier();
        CHECK(peer.wait().has_value());
        exec.run();
        REQUIRE(driver_done.load());
        REQUIRE_FALSE(outcome_ok.has_value());

        driver_done.store(false);
        exec.post(drive(body(), driver_done, driver_error).release());
        exec.run();
        CHECK(driver_done.load());
        CHECK(parked->status() == comm::OpStatus::Ok);
        CHECK(parked->wait().has_value());
        CHECK(outcome_ok == true);
    }

    TEST_CASE("a stop between the park and the queue of a wait is not lost") {
        StopInParkExecutor exec;
        comm::Communicator communicator = make_communicator(2, exec);
        comm::Group world0 = communicator.world(0);
        std::atomic<bool> driver_done{false};
        dstd::Optional<dstd::Error> driver_error;
        bool child_end = false;

        auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            scope.spawn([&]() -> coro::CoroTask<void> {
                comm::Op<void> call = world0.barrier();
                exec.armed = &scope;
                auto outcome = co_await call;
                (void)outcome;
                child_end = true;
            });
            co_return;
        };
        auto driver = drive(coro::with_scope(body), driver_done, driver_error);
        exec.post(driver.release());
        exec.run();

        CHECK(exec.stopped == 1);
        CHECK(driver_done.load());
        CHECK_FALSE(child_end);
        CHECK(exec.parked() == 0);
        // Ends a wait that the stop missed, so a failure does not leak it.
        if (!driver_done.load()) {
            exec.cancel_all();
            exec.run();
        }
    }

    TEST_CASE("a peer's call fails once the stopped scope has joined") {
        NewestFirstExecutor exec;
        comm::Communicator communicator = make_communicator(2, exec);
        comm::Group world0 = communicator.world(0);
        comm::Group world1 = communicator.world(1);
        std::atomic<bool> driver_done{false};
        dstd::Optional<dstd::Error> driver_error;
        std::atomic<bool> parked{false};
        dstd::Optional<comm::OpStatus> later;

        auto body = [&](coro::Scope& scope) -> coro::CoroTask<void> {
            scope.spawn([&]() -> coro::CoroTask<void> {
                comm::Op<void> call = world0.barrier();
                ParkedWait wait{call, parked};
                auto outcome = co_await wait;
                (void)outcome;
            });
            co_await dftu_comm_test::wait_flag(parked);
            exec.armed = true;
            scope.request_stop();
        };
        auto outer = [&]() -> coro::CoroTask<void> {
            auto joined = coro::with_scope(body);
            co_await joined;
            later = world1.barrier().status();
        };
        auto driver = drive(outer(), driver_done, driver_error);
        exec.post(driver.release());
        exec.run();

        CHECK(driver_done.load());
        CHECK_FALSE(driver_error.has_value());
        CHECK(later == comm::OpStatus::Canceled);
        CHECK(exec.parked() == 0);
    }

    TEST_CASE("a stopped scope leaves a barrier that will never complete") {
        Runtime rt(2);
        comm::Communicator communicator = make_communicator(2, *rt.executor());
        std::atomic<bool> parked{false};
        std::atomic<bool> child_end{false};

        auto driver =
            coro::with_scope([&communicator, &parked, &child_end](
                                 coro::Scope& scope) -> coro::CoroTask<void> {
                scope.spawn([&communicator, &parked,
                             &child_end]() -> coro::CoroTask<void> {
                    comm::Group group = communicator.world(0);
                    comm::Op<void> call = group.barrier();
                    ParkedWait wait{call, parked};
                    auto outcome = co_await wait;
                    (void)outcome;
                    child_end.store(true, std::memory_order_release);
                });
                co_await dftu_comm_test::wait_flag(parked);
                co_await coro::yield();
                scope.request_stop();
                co_return;
            });
        dftu_utils_test::ok(rt.block_on(std::move(driver)));
        CHECK_FALSE(child_end.load());

        // The stop aborted the group, so a peer's later call says so.
        comm::Group world1 = communicator.world(1);
        comm::Op<void> later = world1.barrier();
        auto later_outcome = later.wait();
        REQUIRE_FALSE(later_outcome.has_value());
        CHECK(later_outcome.error().is(dstd::Condition::Cancelled));
        CHECK(dftu_comm_test::has_text(later_outcome.error(),
                                       "aborted by rank 0"));
    }
}
