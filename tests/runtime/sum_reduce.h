// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_RUNTIME_SUM_REDUCE_H
#define DFTRACER_UTILS_TESTS_RUNTIME_SUM_REDUCE_H

#include <dftracer/utils/runtime/runtime.h>

#include <cstdint>

namespace runtime_test {

/// The sum of the integers below @p n.
inline std::int64_t serial_sum(std::int64_t n) {
    std::int64_t sum = 0;
    for (std::int64_t i = 0; i < n; ++i) sum += i;
    return sum;
}

/// The same sum by parallel_reduce on @p rt in chunks of @p grain.
inline auto parallel_sum(dftracer::utils::Runtime& rt, std::int64_t n,
                         std::int64_t grain) {
    return rt.parallel_reduce(
        n, grain, std::int64_t{0},
        [](std::int64_t b, std::int64_t e) {
            std::int64_t s = 0;
            for (std::int64_t i = b; i < e; ++i) s += i;
            return s;
        },
        [](std::int64_t a, std::int64_t b) { return a + b; });
}

}  // namespace runtime_test

#endif  // DFTRACER_UTILS_TESTS_RUNTIME_SUM_REDUCE_H
