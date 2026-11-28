// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_RUN_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_RUN_H

#include <bench_ok.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/runtime/runtime.h>

#include <utility>

namespace dftu::bench {

/// The value of a task that runs on the default runtime and must succeed.
template <class T>
T run(dftracer::utils::coro::CoroTask<T> t) {
    return dftu::bench::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

template <class T>
T run(dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<T>> t) {
    return dftu::bench::ok(
        dftracer::utils::default_runtime().submit(std::move(t)).get());
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_RUN_H
