// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_RUNTIME_KERNEL_VERSION_H
#define DFTRACER_UTILS_TESTS_RUNTIME_KERNEL_VERSION_H

#include <sys/utsname.h>

#include <cstdio>

namespace dftu_runtime_test {

/// True when the running kernel is `major`.`minor` or newer, or when its
/// release cannot be read.
inline bool kernel_at_least(int major, int minor) {
    struct utsname name;
    if (::uname(&name) != 0) return true;
    int have_major = 0;
    int have_minor = 0;
    if (std::sscanf(name.release, "%d.%d", &have_major, &have_minor) != 2) {
        return true;
    }
    return have_major > major || (have_major == major && have_minor >= minor);
}

}  // namespace dftu_runtime_test

#endif  // DFTRACER_UTILS_TESTS_RUNTIME_KERNEL_VERSION_H
