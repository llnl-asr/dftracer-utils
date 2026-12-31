// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/cpu_limits.h>

#include <algorithm>

#if defined(__linux__)
#include <sched.h>
#endif

namespace dftracer::utils::common {

std::size_t thread_room() {
#if defined(__linux__)
    return cgroup_thread_room();
#else
    return UNLIMITED_THREADS;
#endif
}

std::size_t detail::allowed_cpus(std::size_t online) {
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) == 0) {
        const int allowed = CPU_COUNT(&set);
        if (allowed > 0) online = static_cast<std::size_t>(allowed);
    }
    // The quota is read once: callers ask often and a group's quota rarely
    // changes under a running process.
    static const std::size_t quota = cgroup_cpu_limit();
    if (quota != 0) return online == 0 ? quota : std::min(online, quota);
#endif
    return online;
}

}  // namespace dftracer::utils::common
