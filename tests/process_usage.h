// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_PROCESS_USAGE_H
#define DFTRACER_UTILS_TESTS_PROCESS_USAGE_H

#ifdef _WIN32
#include <windows.h>
// After windows.h.
#include <tlhelp32.h>
#else
#include <sys/resource.h>
#endif
#if defined(__APPLE__)
#include <mach/mach.h>
#elif defined(__linux__)
#include <dirent.h>
#endif

#include <doctest/doctest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>

namespace dftu_utils_test {

/// The time that all threads of this process had a CPU.
inline std::chrono::microseconds cpu_time() {
#ifdef _WIN32
    FILETIME created, ended, kernel, user;
    ::GetProcessTimes(::GetCurrentProcess(), &created, &ended, &kernel, &user);
    // The unit is 100 ns.
    const auto us = [](const FILETIME& t) {
        return static_cast<std::int64_t>(
            ((static_cast<std::uint64_t>(t.dwHighDateTime) << 32) |
             t.dwLowDateTime) /
            10);
    };
    return std::chrono::microseconds(us(kernel) + us(user));
#else
    rusage usage{};
    ::getrusage(RUSAGE_SELF, &usage);
    const auto us = [](const timeval& t) {
        return static_cast<std::int64_t>(t.tv_sec) * 1000000 + t.tv_usec;
    };
    return std::chrono::microseconds(us(usage.ru_utime) + us(usage.ru_stime));
#endif
}

/// The threads of this process, or 0 where the system does not tell.
inline std::size_t process_thread_count() {
#if defined(__APPLE__)
    thread_act_array_t list = nullptr;
    mach_msg_type_number_t count = 0;
    if (task_threads(mach_task_self(), &list, &count) != KERN_SUCCESS) return 0;
    for (mach_msg_type_number_t i = 0; i < count; ++i)
        mach_port_deallocate(mach_task_self(), list[i]);
    vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(list),
                  count * sizeof(thread_act_t));
    return count;
#elif defined(__linux__)
    std::size_t n = 0;
    if (DIR* d = ::opendir("/proc/self/task")) {
        while (const dirent* e = ::readdir(d))
            if (e->d_name[0] != '.') ++n;
        ::closedir(d);
    }
    return n;
#elif defined(_WIN32)
    const HANDLE all = ::CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0);
    REQUIRE(all != INVALID_HANDLE_VALUE);
    THREADENTRY32 entry{};
    entry.dwSize = sizeof(entry);
    std::size_t n = 0;
    for (BOOL has = ::Thread32First(all, &entry); has != 0;
         has = ::Thread32Next(all, &entry))
        n += entry.th32OwnerProcessID == ::GetCurrentProcessId();
    ::CloseHandle(all);
    return n;
#else
    return 0;
#endif
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_PROCESS_USAGE_H
