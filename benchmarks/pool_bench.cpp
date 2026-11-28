// SPDX-License-Identifier: MIT
//
// Executor pool scheduling cost by thread count.
//
//   yield_storm   4x threads coroutines yield in a loop. One op is one yield.
//                 Queue churn with every worker busy.
//   spawn_join    one coroutine spawns 1000 empty children and joins them, in
//                 a loop. One op is one child. Work from one worker spreads to
//                 the others.
//   wave          4x threads coroutines each spawn one child and await it, in
//                 a loop. One op is one child. A wake on the same worker.
//   relay         one token passes around 8 coroutines through semaphores. One
//                 op is one pass. One runnable task, so every pass is a wake.
//   spread        one coroutine runs alone, then 1000 children, and sleeps so
//                 that the pool goes idle between rounds. One op is one child.
//                 Parked workers wake for a burst.
//
//   pool_bench --threads N [--reps R] [--scale F] [--case NAME]
//   pool_bench --smoke   (small sizes; checks each sum, exits nonzero on a
//   loss)
//
// Each row prints the median ns per op.
#include <bench_threads.h>
#include <dftracer/utils/coro/async_semaphore.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/yield.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/runtime.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>

using namespace dftracer::utils;

namespace {

using dftu::bench::scaled;
using Config = dftu::bench::ThreadsConfig;

void require_ran(const dstd::Result<void>& ran) {
    if (ran.has_value()) return;
    std::fprintf(stderr, "pool_bench: %s\n", ran.error().format().c_str());
    std::exit(1);
}

struct Outcome {
    std::uint64_t ops = 0;
    std::uint64_t counted = 0;
};

coro::CoroTask<void> yielder(std::size_t rounds,
                             std::atomic<std::uint64_t>& counted) {
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await coro::yield();
        counted.fetch_add(1, std::memory_order_relaxed);
    }
}

coro::CoroTask<void> empty_child(std::atomic<std::uint64_t>& counted) {
    counted.fetch_add(1, std::memory_order_relaxed);
    co_return;
}

coro::CoroTask<void> spawn_children(std::size_t count,
                                    std::atomic<std::uint64_t>& counted) {
    co_await coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
        for (std::size_t i = 0; i < count; ++i) {
            scope.spawn(empty_child(counted));
        }
        co_return;
    });
}

coro::CoroTask<void> waver(std::size_t rounds,
                           std::atomic<std::uint64_t>& counted) {
    for (std::size_t i = 0; i < rounds; ++i) {
        auto children = spawn_children(1, counted);
        co_await std::move(children);
    }
}

coro::CoroTask<void> relay_hop(coro::AsyncSemaphore& in,
                               coro::AsyncSemaphore& out, std::size_t rounds,
                               std::atomic<std::uint64_t>& counted) {
    for (std::size_t i = 0; i < rounds; ++i) {
        co_await in.acquire(1);
        counted.fetch_add(1, std::memory_order_relaxed);
        out.release(1);
    }
}

// 4x threads coroutines, each `Task` of ROUNDS rounds at the scale of the
// config. One op is one round of one coroutine.
template <auto Task, std::size_t ROUNDS>
Outcome per_task_case(const Config& config, Runtime& rt) {
    const std::size_t tasks = 4 * config.threads;
    const std::size_t rounds = scaled(config, ROUNDS);
    std::atomic<std::uint64_t> counted{0};
    require_ran(rt.block_on(
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            for (std::size_t i = 0; i < tasks; ++i) {
                scope.spawn(Task(rounds, counted));
            }
            co_return;
        })));
    return {tasks * rounds, counted.load()};
}

Outcome spawn_join(const Config& config, Runtime& rt) {
    const std::size_t rounds = scaled(config, 2000);
    constexpr std::size_t CHILDREN = 1000;
    std::atomic<std::uint64_t> counted{0};
    auto body = [&]() -> coro::CoroTask<void> {
        for (std::size_t i = 0; i < rounds; ++i) {
            auto children = spawn_children(CHILDREN, counted);
            co_await std::move(children);
        }
    };
    require_ran(rt.block_on(body()));
    return {rounds * CHILDREN, counted.load()};
}

Outcome relay(const Config& config, Runtime& rt) {
    constexpr std::size_t HOPS = 8;
    const std::size_t rounds = scaled(config, 50000);
    std::atomic<std::uint64_t> counted{0};
    dstd::Vector<dstd::UniquePtr<coro::AsyncSemaphore>> gates;
    for (std::size_t i = 0; i < HOPS; ++i) {
        gates.push_back(dstd::make_unique<coro::AsyncSemaphore>(1));
        // A capacity of zero would clamp every acquire to nothing.
        if (i != 0 && !gates.back()->try_acquire(1)) return {};
    }
    require_ran(rt.block_on(
        coro::with_scope([&](coro::Scope& scope) -> coro::CoroTask<void> {
            for (std::size_t i = 0; i < HOPS; ++i) {
                scope.spawn(relay_hop(*gates[i], *gates[(i + 1) % HOPS], rounds,
                                      counted));
            }
            co_return;
        })));
    return {HOPS * rounds, counted.load()};
}

Outcome spread(const Config& config, Runtime& rt) {
    const std::size_t rounds = scaled(config, 200);
    constexpr std::size_t CHILDREN = 1000;
    std::atomic<std::uint64_t> counted{0};
    for (std::size_t i = 0; i < rounds; ++i) {
        require_ran(rt.block_on(spawn_children(CHILDREN, counted)));
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    return {rounds * CHILDREN, counted.load()};
}

struct Case {
    const char* name;
    Outcome (*run)(const Config&, Runtime&);
};

constexpr Case CASES[] = {{"yield_storm", per_task_case<yielder, 20000>},
                          {"spawn_join", spawn_join},
                          {"wave", per_task_case<waver, 5000>},
                          {"relay", relay},
                          {"spread", spread}};

}  // namespace

int main(int argc, char** argv) {
    Config config;
    if (!dftu::bench::parse_threads_args(argc, argv, 2, config)) return 2;
    int failures = 0;
    dftu::bench::time_cases(
        config, CASES,
        [&](const Case& item, Runtime& rt) { return item.run(config, rt); },
        [&](const Case& item, const Outcome& outcome) {
            if (outcome.ops != outcome.counted) {
                std::fprintf(stderr, "%s: %llu ops, counted %llu\n", item.name,
                             static_cast<unsigned long long>(outcome.ops),
                             static_cast<unsigned long long>(outcome.counted));
                ++failures;
            }
            return outcome.ops;
        });
    return failures == 0 ? 0 : 1;
}
