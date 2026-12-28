// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_NO_CORE_DUMP_H
#define DFTRACER_UTILS_TESTS_NO_CORE_DUMP_H

#include <sys/resource.h>

namespace no_core_dump {

/// For a child that crashes on purpose. CI turns core dumps on, and on macOS
/// one dump of a test process takes tens of seconds and can outlive ctest's
/// timeout while it holds the output pipe. A sanitizer runtime sets the limit
/// to 0 when a program starts, so call this again after an exec.
inline void disable() {
    struct rlimit limit{};
    if (::getrlimit(RLIMIT_CORE, &limit) != 0) return;
#if defined(__linux__)
    // Linux ignores 0 when core_pattern is a pipe; 1 stops both kinds of dump,
    // but a hard limit of 0 does not allow it.
    limit.rlim_cur = limit.rlim_max == 0 ? 0 : 1;
#else
    limit.rlim_cur = 0;
#endif
    ::setrlimit(RLIMIT_CORE, &limit);
}

}  // namespace no_core_dump

#endif  // DFTRACER_UTILS_TESTS_NO_CORE_DUMP_H
