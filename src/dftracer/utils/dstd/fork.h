// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_FORK_H
#define DFTRACER_UTILS_DSTD_FORK_H

#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/string.h>

#if !defined(_WIN32)
#include <pthread.h>
#endif

namespace dftracer::utils::dstd::internal {

#if defined(_WIN32)
inline constexpr bool CAN_FORK = false;
#else
inline constexpr bool CAN_FORK = true;
#endif

/// Runs @p before in a thread that is about to fork, and @p in_parent or
/// @p in_child after it. A null function is left out. The last one registered
/// has its @p before run first. Fatal, with @p owner, when the system has no
/// room for them. Does nothing on a system without fork.
// Inline, because glibc drops the functions of a library that is unloaded, and
// it takes the caller of pthread_atfork for that library.
DFTRACER_UTILS_ALWAYS_INLINE inline void on_fork(
    [[maybe_unused]] StringView owner, [[maybe_unused]] void (*before)(),
    [[maybe_unused]] void (*in_parent)(),
    [[maybe_unused]] void (*in_child)()) noexcept {
#if !defined(_WIN32)
    if (::pthread_atfork(before, in_parent, in_child) != 0)
        fatal(owner, "cannot register the fork handler");
#endif
}

}  // namespace dftracer::utils::dstd::internal

#endif  // DFTRACER_UTILS_DSTD_FORK_H
