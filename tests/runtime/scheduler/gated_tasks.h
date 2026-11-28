// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_RUNTIME_SCHEDULER_GATED_TASKS_H
#define DFTRACER_UTILS_TESTS_RUNTIME_SCHEDULER_GATED_TASKS_H

#include <dftracer/utils/coro/task.h>

#include <atomic>
#include <thread>

namespace scheduler_test {

// Non-capturing coroutine: the counter pointer is a by-value parameter copied
// into the frame, so nothing dangles when the temporary lambda is gone (a
// capturing coroutine-lambda temporary would - its closure outlives the call).
inline dftracer::utils::coro::CoroTask<void> bump(std::atomic<int>* done) {
    done->fetch_add(1, std::memory_order_relaxed);
    co_return;
}

// Holds its worker until *go, so a burst is a real backlog. A short task let
// one worker keep up with a submitter slowed by a loaded CI runner, and the
// pool then rightly never grew.
inline dftracer::utils::coro::CoroTask<void> gated(std::atomic<bool>* go,
                                                   std::atomic<int>* done) {
    while (!go->load(std::memory_order_acquire)) std::this_thread::yield();
    done->fetch_add(1, std::memory_order_relaxed);
    co_return;
}

}  // namespace scheduler_test

#endif  // DFTRACER_UTILS_TESTS_RUNTIME_SCHEDULER_GATED_TASKS_H
