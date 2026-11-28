// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CORO_CHECK_VALUES_H
#define DFTRACER_UTILS_TESTS_CORO_CHECK_VALUES_H

#include <doctest/doctest.h>

#include <cstddef>

namespace coro_test {

/// Checks that @p got holds exactly the values of @p want, in order.
template <class Got, class T, std::size_t N>
void check_values(const Got& got, const T (&want)[N]) {
    CHECK(got.size() == N);
    for (std::size_t i = 0; i < N; ++i) {
        CAPTURE(i);
        CHECK(got[i] == want[i]);
    }
}

}  // namespace coro_test

#endif  // DFTRACER_UTILS_TESTS_CORO_CHECK_VALUES_H
