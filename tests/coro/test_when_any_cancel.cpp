// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/failing.h>
#include <dftracer/utils/coro/channel.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/when_any.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/thread.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>
#include <doctest/doctest.h>
#include <task_result.h>

#include <array>
#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

using namespace dftracer::utils;

namespace {

constexpr int NOT_STOPPED = -1;
constexpr int NO_VALUE = -1;
constexpr int WINNER_VALUE = 7;

using Clock = std::chrono::steady_clock;
constexpr auto WINNER_TIME = std::chrono::milliseconds(50);
constexpr auto LOSER_TIME = std::chrono::seconds(2);
// Far below LOSER_TIME: the bound fails only a loser that ran to its deadline.
constexpr auto CANCEL_BOUND = LOSER_TIME / 2;

struct Race {
    std::atomic<int> clock{0};
    std::array<std::atomic<int>, 3> stopped_at;
    std::array<std::atomic<bool>, 3> saw_token;
    std::array<dstd::SharedPtr<coro::Channel<int>>, 3> channels;

    Race() {
        for (std::size_t i = 0; i < channels.size(); ++i) {
            stopped_at[i].store(NOT_STOPPED);
            saw_token[i].store(false);
            channels[i] = dstd::make_shared<coro::Channel<int>>(1);
        }
    }
};

using TokenPtr = dstd::SharedPtr<std::atomic<bool>>;

coro::CoroTask<int> receive_and_record(dstd::SharedPtr<Race> race,
                                       TokenPtr token, std::size_t slot) {
    auto value = co_await race->channels[slot]->receive();
    race->saw_token[slot].store(token->load());
    race->stopped_at[slot].store(race->clock.fetch_add(1));
    co_return value ? *value : NO_VALUE;
}

// Blocks on its channel. The token is the cooperative signal, and cancel()
// closes the channel so the blocked receive wakes and the loser can stop.
template <int Tag>
class Racer {
   public:
    using result_type = int;

    Racer(dstd::SharedPtr<Race> race, std::size_t slot)
        : race_(std::move(race)),
          slot_(slot),
          token_(dstd::make_shared<std::atomic<bool>>(false)),
          task_(receive_and_record(race_, token_, slot_)) {}

    bool await_ready() { return task_.await_ready(); }

    template <typename Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) {
        return task_.await_suspend(h);
    }

    int await_resume() { return task_.await_resume(); }

    TokenPtr cancellation_token() const { return token_; }

    void cancel() { race_->channels[slot_]->close(); }

   private:
    dstd::SharedPtr<Race> race_;
    std::size_t slot_;
    TokenPtr token_;
    coro::CoroTask<int> task_;
};

// Forwards a task. It has no cancel() and no token, so when_any neither stops
// it nor drops it before it starts.
template <typename T>
class Plain {
   public:
    using result_type = T;

    explicit Plain(coro::CoroTask<T> task) : task_(std::move(task)) {}

    bool await_ready() { return task_.await_ready(); }

    template <typename Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) {
        return task_.await_suspend(h);
    }

    T await_resume() { return task_.await_resume(); }

   private:
    coro::CoroTask<T> task_;
};

dstd::Thread feed_winner_later(const dstd::SharedPtr<Race>& race,
                               std::size_t slot) {
    return dstd::Thread([race, slot] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        race->channels[slot]->try_send(WINNER_VALUE);
    });
}

/// What a race over the three channels of a Race gave.
struct RaceRun {
    dstd::SharedPtr<Race> race = dstd::make_shared<Race>();
    std::atomic<int> winner_index{-1};
    std::atomic<int> returned_at{NOT_STOPPED};

    /// Records the winner at the moment the race returned.
    void record(std::size_t index) {
        returned_at.store(race->clock.fetch_add(1));
        winner_index.store(static_cast<int>(index));
    }
};

/// Runs @p body, which races the tasks of @p run and records the result, while
/// channel @p winner is fed. Then checks the winner, that every task stopped
/// before the race returned and that each loser saw its token.
template <class Body>
void check_race(RaceRun& run, std::size_t winner, Body body) {
    Runtime rt(4);
    auto feeder = feed_winner_later(run.race, winner);
    dftu_utils_test::ok(rt.block_on(body()));
    feeder.join();

    CHECK(run.winner_index.load() == static_cast<int>(winner));
    for (std::size_t i = 0; i < run.race->stopped_at.size(); ++i) {
        CAPTURE(i);
        CHECK(run.race->stopped_at[i].load() != NOT_STOPPED);
        CHECK(run.race->stopped_at[i].load() < run.returned_at.load());
        if (i != winner) CHECK(run.race->saw_token[i].load());
    }
}

}  // namespace

TEST_CASE("when_any - no loser runs after when_any returns") {
    RaceRun run;
    std::atomic<int> winner_value{NO_VALUE};

    check_race(run, 1, [&]() -> coro::CoroTask<void> {
        auto result = co_await coro::when_any(Racer<0>(run.race, 0),
                                              Racer<0>(run.race, 1),
                                              Racer<0>(run.race, 2));
        run.record(result.index);
        winner_value.store(result.result);
        co_return;
    });

    CHECK(winner_value.load() == WINNER_VALUE);
    for (std::size_t i = 0; i < run.race->channels.size(); ++i) {
        CAPTURE(i);
        // A loser blocked on its channel was woken by cancel(), not fed.
        if (i != 1) CHECK(run.race->channels[i]->is_closed());
    }
}

TEST_CASE("when_any - no loser runs after when_any returns (heterogeneous)") {
    RaceRun run;

    check_race(run, 2, [&]() -> coro::CoroTask<void> {
        auto result = co_await coro::when_any(Racer<0>(run.race, 0),
                                              Racer<1>(run.race, 1),
                                              Racer<2>(run.race, 2));
        run.record(result.index);
        co_return;
    });
}

TEST_CASE("when_any - a spawned loser stops when cancelled") {
    Runtime rt(4);

    std::atomic<bool> loser_saw_cancel{false};
    std::atomic<bool> loser_finished{false};
    std::atomic<bool> loser_finished_before_return{false};
    std::atomic<long long> elapsed_ms{0};

    auto body = [&]() -> coro::CoroTask<void> {
        const auto start = dstd::steady_now();
        co_await coro::with_scope(
            [&](coro::Scope& scope) -> coro::CoroTask<void> {
                auto winner = scope.spawn_future([]() -> coro::CoroTask<int> {
                    std::this_thread::sleep_for(WINNER_TIME);
                    co_return 1;
                });
                // The loser waits at each step, where the cancel that
                // when_any sends through its future ends it.
                auto loser = scope.spawn_future([&]() -> coro::CoroTask<int> {
                    const auto deadline = dstd::steady_now() + LOSER_TIME;
                    auto mark = [&] {
                        loser_saw_cancel.store(dstd::steady_now() < deadline);
                        loser_finished.store(true);
                    };
                    dstd::ScopeExit<decltype(mark)> finished(mark);
                    while (dstd::steady_now() < deadline) {
                        std::this_thread::sleep_for(
                            std::chrono::milliseconds(5));
                        co_await coro::yield();
                    }
                    co_return 2;
                });

                dstd::Vector<coro::SpawnFuture<int>> futures;
                futures.push_back(std::move(winner));
                futures.push_back(std::move(loser));
                auto result = co_await coro::when_any(std::move(futures));
                loser_finished_before_return.store(loser_finished.load());
                CHECK(result.index == 0);
                co_return;
            });
        elapsed_ms.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                             dstd::steady_now() - start)
                             .count());
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    CHECK(loser_saw_cancel.load());
    CHECK(loser_finished_before_return.load());
    CHECK(elapsed_ms.load() <
          std::chrono::duration_cast<std::chrono::milliseconds>(CANCEL_BOUND)
              .count());
}

TEST_CASE(
    "when_any - a winner that fails delivers its error after the losers") {
    Runtime rt(4);

    auto race = dstd::make_shared<Race>();
    std::atomic<bool> failed{false};
    std::atomic<bool> returned{false};
    std::atomic<int> returned_at{NOT_STOPPED};

    auto body = [&]() -> coro::CoroTask<void> {
        // The failing task wins at once. Racers 0 and 2 must still be
        // cancelled and awaited.
        auto any = coro::when_any(Racer<0>(race, 0),
                                  coro_test::failing_task<int>("winner failed"),
                                  Racer<0>(race, 2));
        auto settled = co_await coro::settle_in_place(any);
        failed.store(settled.error.has_value() &&
                     dstd::String(settled.error->message()) == "winner failed");
        returned_at.store(race->clock.fetch_add(1));
        returned.store(true);
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    CHECK(returned.load());
    CHECK(failed.load());
    for (const std::size_t i : {std::size_t{0}, std::size_t{2}}) {
        CAPTURE(i);
        CHECK(race->stopped_at[i].load() != NOT_STOPPED);
        CHECK(race->stopped_at[i].load() < returned_at.load());
    }
}

TEST_CASE("when_any - a loser with no token and no cancel() runs to its end") {
    Runtime rt(4);

    std::atomic<bool> loser_ended{false};
    std::atomic<bool> ended_before_return{false};

    auto body = [&]() -> coro::CoroTask<void> {
        auto winner = []() -> coro::CoroTask<int> { co_return 1; };
        auto loser = [](std::atomic<bool>* ended) -> coro::CoroTask<int> {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            ended->store(true);
            co_return 2;
        };
        auto result = co_await coro::when_any(Plain<int>(winner()),
                                              Plain<int>(loser(&loser_ended)));
        ended_before_return.store(loser_ended.load());
        CHECK(result.index == 0);
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    CHECK(ended_before_return.load());
}

TEST_CASE("when_any with a timeout loser returns when the winner does") {
    Runtime rt(4);

    constexpr auto TIMEOUT = std::chrono::seconds(5);
    std::atomic<long long> elapsed_ms{-1};
    std::atomic<std::size_t> winner_index{99};

    auto body = [&]() -> coro::CoroTask<void> {
        auto winner = []() -> coro::CoroTask<void> {
            std::this_thread::sleep_for(WINNER_TIME);
            co_return;
        };
        const auto start = dstd::steady_now();
        auto result = co_await coro::when_any(
            winner(), coro::timeout(TIMEOUT, rt.executor()->timers()));
        elapsed_ms.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                             dstd::steady_now() - start)
                             .count());
        winner_index.store(result.index);
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    CHECK(winner_index.load() == 0);
    CHECK(elapsed_ms.load() >= 0);
    CHECK(elapsed_ms.load() <
          std::chrono::duration_cast<std::chrono::milliseconds>(CANCEL_BOUND)
              .count());
}

namespace {

// A cancelled frame ends at its wait without resuming, so the record of a
// resume stays empty, and the destructor of a local shows the frame was
// destroyed.
struct Seen {
    std::atomic<bool> started{false};
    std::atomic<bool> resumed{false};
    std::atomic<int> destroyed{0};
};

struct Guard {
    dstd::SharedPtr<Seen> seen;
    ~Guard() { seen->destroyed.fetch_add(1); }
};

coro::CoroTask<int> spins_at_a_wait(dstd::SharedPtr<Seen> seen) {
    Guard guard{seen};
    seen->started.store(true);
    for (;;) co_await coro::yield();
}

coro::CoroTask<int> awaits_a_spinner(dstd::SharedPtr<Seen> seen) {
    Guard guard{seen};
    const int value = co_await spins_at_a_wait(seen);
    seen->resumed.store(true);
    co_return value;
}

coro::CoroTask<int> finishes_after(std::chrono::milliseconds time) {
    std::this_thread::sleep_for(time);
    co_return 1;
}

}  // namespace

TEST_CASE("when_any - a cancelled CoroTask loser stops without resuming") {
    Runtime rt(4);

    auto seen = dstd::make_shared<Seen>();
    int frames = 1;
    std::atomic<long long> elapsed_ms{-1};
    std::atomic<std::size_t> winner_index{99};

    auto run = [&](auto make_loser) {
        auto body = [&]() -> coro::CoroTask<void> {
            const auto start = dstd::steady_now();
            auto result = co_await coro::when_any(make_loser(seen),
                                                  finishes_after(WINNER_TIME));
            elapsed_ms.store(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    dstd::steady_now() - start)
                    .count());
            winner_index.store(result.index);
            co_return;
        };
        dftu_utils_test::ok(rt.block_on(body()));
    };

    SUBCASE("the loser waits itself") { run(spins_at_a_wait); }

    SUBCASE("the loser awaits a task that waits") {
        frames = 2;
        run(awaits_a_spinner);
    }

    CHECK(winner_index.load() == 1);
    CHECK(seen->started.load());
    CHECK_FALSE(seen->resumed.load());
    CHECK(seen->destroyed.load() == frames);
    CHECK(elapsed_ms.load() <
          std::chrono::duration_cast<std::chrono::milliseconds>(CANCEL_BOUND)
              .count());
}

TEST_CASE("when_any - a CoroTask loser that never started is dropped") {
    Runtime rt(4);

    std::atomic<bool> loser_ran{false};
    std::atomic<std::size_t> winner_index{99};

    auto body = [&]() -> coro::CoroTask<void> {
        auto winner = []() -> coro::CoroTask<int> { co_return 1; };
        auto loser = [](std::atomic<bool>* ran) -> coro::CoroTask<int> {
            ran->store(true);
            std::this_thread::sleep_for(LOSER_TIME);
            co_return 2;
        };
        auto result = co_await coro::when_any(winner(), loser(&loser_ran));
        winner_index.store(result.index);
        co_return;
    };

    dftu_utils_test::ok(rt.block_on(body()));

    CHECK(winner_index.load() == 0);
    CHECK_FALSE(loser_ran.load());
}
