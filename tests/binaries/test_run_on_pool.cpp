// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <coro/failing.h>
#include <dftracer/utils/cli/common_cli.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/time.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/scope_exit.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/budget.h>
#include <dftracer/utils/memory/config.h>
#include <doctest/doctest.h>

#include <chrono>

using namespace dftracer::utils;

namespace {

cli::RuntimeArgs small_runtime() {
    cli::RuntimeArgs runtime;
    runtime.executor_threads = 2;
    runtime.io_threads = 1;
    return runtime;
}

// A body that sleeps for a minute, under `watchdog`.
auto run_sleeping(dstd::StringView name, const cli::WatchdogArgs& watchdog) {
    return cli::run_on_pool(name, small_runtime(), watchdog,
                            [](coro::Scope&) -> coro::CoroTask<void> {
                                co_await coro::sleep(std::chrono::seconds(60));
                            });
}

}  // namespace

TEST_CASE("run_on_pool returns the value of the body") {
    auto result = cli::run_on_pool(
        "value", small_runtime(),
        [](coro::Scope&) -> coro::CoroTask<int> { co_return 7; });
    REQUIRE(result.has_value());
    CHECK(*result == 7);
}

TEST_CASE("run_on_pool returns the error result of the body") {
    auto result = cli::run_on_pool(
        "fail result", small_runtime(),
        [](coro::Scope&) -> coro::CoroTask<dstd::Result<int>> {
            co_return dstd::Unexpected<dstd::Error>(
                dstd::Error{dstd::Condition::InvalidArgument, "bad input"});
        });
    REQUIRE(!result.has_value());
    CHECK(result.error().is(dstd::Condition::InvalidArgument));
    CHECK(dstd::StringView(result.error().c_str()) == "bad input");
}

TEST_CASE("run_on_pool gives the error a body ended with") {
    auto result = cli::run_on_pool("fail", small_runtime(),
                                   [](coro::Scope&) -> coro::CoroTask<void> {
                                       co_await coro_test::failing_task("boom");
                                   });
    REQUIRE(!result.has_value());
    CHECK(dstd::StringView(result.error().c_str()) == "boom");
}

TEST_CASE("run_on_pool with a watchdog returns the value of the body") {
    cli::WatchdogArgs watchdog;
    auto result = cli::run_on_pool(
        "watched", small_runtime(), watchdog,
        [](coro::Scope&) -> coro::CoroTask<int> { co_return 3; });
    REQUIRE(result.has_value());
    CHECK(*result == 3);
}

TEST_CASE("a watchdog timeout stops the task and raises a timeout error") {
    cli::WatchdogArgs watchdog;
    watchdog.global_timeout = 1;
    watchdog.interval = 1;
    const auto start = dstd::steady_now();
    auto result = run_sleeping("slow", watchdog);
    REQUIRE(!result.has_value());
    CHECK(result.error().is(dstd::Condition::Timeout));
    CHECK(dstd::StringView(result.error().c_str()).find("Global timeout") !=
          dstd::StringView::npos);
    CHECK(dstd::steady_now() - start < std::chrono::seconds(30));
}

TEST_CASE("a watchdog task timeout names the task and stops it") {
    cli::WatchdogArgs watchdog;
    watchdog.task_timeout = 1;
    watchdog.interval = 1;
    const auto start = dstd::steady_now();
    auto result = run_sleeping("slow_task", watchdog);
    REQUIRE(!result.has_value());
    CHECK(result.error().is(dstd::Condition::Timeout));
    CHECK(dstd::StringView(result.error().c_str())
              .find("Task 'slow_task' timed out") != dstd::StringView::npos);
    CHECK(dstd::steady_now() - start < std::chrono::seconds(30));
}

TEST_CASE("a watchdog timeout raises for a body that gives a value") {
    cli::WatchdogArgs watchdog;
    watchdog.global_timeout = 1;
    watchdog.interval = 1;
    auto result =
        cli::run_on_pool("slow value", small_runtime(), watchdog,
                         [](coro::Scope&) -> coro::CoroTask<int> {
                             co_await coro::sleep(std::chrono::seconds(60));
                             co_return 1;
                         });
    REQUIRE(!result.has_value());
    CHECK(result.error().is(dstd::Condition::Timeout));
}

TEST_CASE("a disabled watchdog does not stop a task") {
    cli::WatchdogArgs watchdog;
    watchdog.disable = true;
    watchdog.global_timeout = 1;
    auto result = cli::run_on_pool(
        "unwatched", small_runtime(), watchdog,
        [](coro::Scope&) -> coro::CoroTask<int> {
            co_await coro::sleep(std::chrono::milliseconds(1500));
            co_return 5;
        });
    REQUIRE(result.has_value());
    CHECK(*result == 5);
}

TEST_CASE("the memory budget flag sets the budget of the process alone") {
    constexpr std::size_t GIB = std::size_t{1} << 30;
    const memory::Config before = memory::config();
    const auto restore =
        dstd::make_scope_exit([&before] { memory::configure(before); });
    memory::Config set = before;
    set.budget = GIB;
    set.hard_cap = 8 * GIB;
    memory::configure(set);

    cli::MemoryArgs args;
    REQUIRE(args.after_parse().has_value());
    CHECK(memory::config().budget == GIB);

    args.memory_budget = 2 * GIB;
    REQUIRE(args.after_parse().has_value());
    CHECK(memory::process_budget() == 2 * GIB);
    CHECK(memory::config().hard_cap == 8 * GIB);

    // Less than this stops the parts that need some memory to run at all.
    args.memory_budget = 1;
    REQUIRE(args.after_parse().has_value());
    CHECK(memory::process_budget() == memory::MIN_MEMORY_BUDGET_BYTES);
    CHECK(args.memory_budget == 1);
}
