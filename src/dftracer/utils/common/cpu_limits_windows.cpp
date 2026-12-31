// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/cpu_limits.h>
#include <windows.h>

#include <algorithm>
#include <bit>

namespace dftracer::utils::common {

namespace {

// The CPUs that the job of this process may use, rounded up, as a container
// sets them, or 0 for no limit. The system does not show the jobs around it, so
// a limit inside a limit counts as more CPUs than there are.
std::size_t job_cpu_limit(std::size_t online) noexcept {
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION rate{};
    if (::QueryInformationJobObject(nullptr, JobObjectCpuRateControlInformation,
                                    &rate, sizeof(rate), nullptr) == 0 ||
        (rate.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_ENABLE) == 0)
        return 0;
    // Hundredths of a percent of all processors.
    constexpr std::size_t WHOLE = 10000;
    std::size_t share = 0;
    if ((rate.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_MIN_MAX_RATE) != 0)
        share = rate.MaxRate;
    else if ((rate.ControlFlags & JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP) != 0)
        share = rate.CpuRate;
    return (online * share + WHOLE - 1) / WHOLE;
}

}  // namespace

std::size_t thread_room() { return UNLIMITED_THREADS; }

std::size_t detail::allowed_cpus(std::size_t online) {
    // The masks cover one processor group at most, or are zero, in a process
    // that has several. So a process bound to a whole group looks like a free
    // one.
    DWORD_PTR own = 0, all = 0;
    if (::GetProcessAffinityMask(::GetCurrentProcess(), &own, &all) != 0 &&
        own != all)
        online = static_cast<std::size_t>(std::popcount(own));
    static const std::size_t limit =
        job_cpu_limit(::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS));
    return limit != 0 ? std::min(online, limit) : online;
}

}  // namespace dftracer::utils::common
