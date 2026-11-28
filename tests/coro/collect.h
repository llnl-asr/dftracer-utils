// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CORO_COLLECT_H
#define DFTRACER_UTILS_TESTS_CORO_COLLECT_H

#include <dftracer/utils/coro/async_generator.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/vector.h>

#include <utility>

namespace coro_test {

/// Every item of @p source, in order.
template <typename T>
dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Vector<T>> collect(
    dftracer::utils::coro::AsyncGenerator<T> source) {
    dftracer::utils::dstd::Vector<T> out;
    for (;;) {
        auto value = co_await source.next();
        if (!value) break;
        out.push_back(std::move(*value));
    }
    co_return out;
}

}  // namespace coro_test

#endif  // DFTRACER_UTILS_TESTS_CORO_COLLECT_H
