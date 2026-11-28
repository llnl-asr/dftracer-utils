// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CORO_DRIVE_H
#define DFTRACER_UTILS_TESTS_CORO_DRIVE_H

#include <dftracer/utils/coro/detail/coro.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/optional.h>

#include <atomic>
#include <utility>

namespace dftu_coro_test {

/// A frame that a test drives by hand: awaiting the task is the only thing
/// that keeps it alive, so the driver releases this handle once the coroutine
/// is set up.
inline dftracer::utils::coro::detail::Coro drive(
    dftracer::utils::coro::CoroTask<void> task, std::atomic<bool>& done,
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error>& error) {
    auto settled = co_await dftracer::utils::coro::settle(std::move(task));
    error = std::move(settled.error);
    done.store(true, std::memory_order_release);
}

}  // namespace dftu_coro_test

#endif  // DFTRACER_UTILS_TESTS_CORO_DRIVE_H
