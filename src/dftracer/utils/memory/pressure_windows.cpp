// SPDX-License-Identifier: MIT
#include <dftracer/utils/memory/pressure.h>
#include <windows.h>
// clang-format off
// After windows.h, which it needs.
#include <psapi.h>
// clang-format on

#include <algorithm>
#include <cstdint>
#include <optional>

namespace dftracer::utils::memory::detail {

namespace {

constexpr std::size_t NO_LIMIT = ~std::size_t{0};

// JobObjectMemoryUsageInformation and its JOBOBJECT_MEMORY_USAGE_INFORMATION,
// which the public headers leave out.
constexpr auto JOB_MEMORY_USAGE = static_cast<JOBOBJECTINFOCLASS>(28);
struct JobMemoryUsage {
    std::uint64_t job_memory;
    std::uint64_t peak_job_memory;
};

// Of the job that this process is in, NO_LIMIT for one that is not set. The
// limits of a parent job cannot be read.
struct JobLimits {
    std::size_t process = NO_LIMIT;
    std::size_t job = NO_LIMIT;
};

JobLimits read_job_limits() noexcept {
    JobLimits out;
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION info{};
    if (::QueryInformationJobObject(nullptr, JobObjectExtendedLimitInformation,
                                    &info, sizeof(info), nullptr) == 0)
        return out;
    const DWORD flags = info.BasicLimitInformation.LimitFlags;
    if ((flags & JOB_OBJECT_LIMIT_PROCESS_MEMORY) != 0 &&
        info.ProcessMemoryLimit != 0)
        out.process = info.ProcessMemoryLimit;
    if ((flags & JOB_OBJECT_LIMIT_JOB_MEMORY) != 0 && info.JobMemoryLimit != 0)
        out.job = info.JobMemoryLimit;
    return out;
}

std::size_t read_job_memory() noexcept {
    JobMemoryUsage usage{};
    if (::QueryInformationJobObject(nullptr, JOB_MEMORY_USAGE, &usage,
                                    sizeof(usage), nullptr) == 0)
        return read_process_memory();
    return static_cast<std::size_t>(usage.job_memory);
}

// The smallest room below the limits that are set, NO_LIMIT with none.
std::size_t room_below(const JobLimits& limits) noexcept {
    const auto left = [](std::size_t limit, std::size_t used) {
        return limit > used ? limit - used : 0;
    };
    std::size_t room = NO_LIMIT;
    if (limits.process != NO_LIMIT)
        room = left(limits.process, read_process_memory());
    if (limits.job != NO_LIMIT)
        room = std::min(room, left(limits.job, read_job_memory()));
    return room;
}

MEMORYSTATUSEX read_memory_status() noexcept {
    MEMORYSTATUSEX status{};
    status.dwLength = sizeof(status);
    if (::GlobalMemoryStatusEx(&status) == 0) return {};
    return status;
}

}  // namespace

std::size_t read_process_memory() noexcept {
    PROCESS_MEMORY_COUNTERS_EX counters{};
    if (::GetProcessMemoryInfo(
            ::GetCurrentProcess(),
            reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&counters),
            sizeof(counters)) == 0)
        return 0;
    return counters.PrivateUsage;
}

std::size_t read_process_limit() noexcept {
    const JobLimits limits = read_job_limits();
    const std::size_t limit = std::min(limits.process, limits.job);
    return limit == NO_LIMIT ? 0 : limit;
}

// So that the limit less this is the smallest room, whichever limit gives it.
std::size_t read_limit_memory() noexcept {
    const JobLimits limits = read_job_limits();
    const std::size_t limit = std::min(limits.process, limits.job);
    if (limit == NO_LIMIT) return read_process_memory();
    return limit - std::min(limit, room_below(limits));
}

std::optional<std::size_t> read_limit_room() {
    const std::size_t room = room_below(read_job_limits());
    if (room == NO_LIMIT) return std::nullopt;
    return room;
}

// The system refuses a commit past the second number, however much memory is
// free.
std::optional<std::size_t> read_free_memory_now() noexcept {
    const MEMORYSTATUSEX status = read_memory_status();
    if (status.ullTotalPhys == 0) return std::nullopt;
    return static_cast<std::size_t>(
        std::min(status.ullAvailPhys, status.ullAvailPageFile));
}

std::size_t read_physical_memory() noexcept {
    return static_cast<std::size_t>(read_memory_status().ullTotalPhys);
}

}  // namespace dftracer::utils::memory::detail
