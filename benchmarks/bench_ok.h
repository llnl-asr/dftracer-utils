// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_OK_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_OK_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/result.h>

#include <cstdio>
#include <cstdlib>
#include <type_traits>
#include <utility>

// The value of a Result a bench expects to succeed. An error ends the bench
// with its text.
namespace dftu::bench {

template <typename E>
[[noreturn]] void fail(const E& error) {
    dftracer::utils::dstd::fatal("bench: ", error.format().c_str());
}

template <typename T>
T ok(dftracer::utils::dstd::Result<T>&& result) {
    if (!result.has_value()) fail(result.error());
    if constexpr (!std::is_void_v<T>) return std::move(*result);
}

/// Prints the error and exits with 1 when a setup call failed.
template <class T>
void require_ok(const dftracer::utils::dstd::Expected<
                    T, dftracer::utils::dstd::Error>& result,
                dftracer::utils::dstd::CStringView what) {
    if (result.has_value()) return;
    const auto& error = result.error();
    std::fprintf(stderr, "%s failed: %.*s %.*s\n", what.c_str(),
                 static_cast<int>(error.name().size()), error.name().data(),
                 static_cast<int>(error.message().size()),
                 error.message().data());
    std::exit(1);
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_OK_H
