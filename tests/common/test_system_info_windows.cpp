// SPDX-License-Identifier: MIT
#define DOCTEST_CONFIG_IMPLEMENT
#include <dftracer/utils/common/filesystem_info.h>
#include <dftracer/utils/common/platform_compat.h>
#include <dftracer/utils/common/symbolize.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <windows.h>

#include <algorithm>
#include <coroutine>
#include <cstdlib>
#include <cwchar>

using namespace dftracer::utils;
using common::FilesystemKind;

namespace {

struct Task {
    struct promise_type {
        Task get_return_object() {
            return {std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() {}
        void unhandled_exception() {}
    };
    std::coroutine_handle<promise_type> handle;
};

DFTRACER_UTILS_NOINLINE Task named_coroutine() {
    const std::suspend_always end;
    co_await end;
}

constexpr const wchar_t* PRINT_CPUS = L"--print-cpus";

// The CPUs that a copy of this program sees in `job`, bound to the processors
// of `mask` unless it is 0.
DWORD cpus_of_child(HANDLE job, DWORD_PTR mask) {
    wchar_t program[MAX_PATH];
    REQUIRE(::GetModuleFileNameW(nullptr, program, MAX_PATH) < MAX_PATH);
    wchar_t command[] = L"child --print-cpus";
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    PROCESS_INFORMATION child{};
    REQUIRE(::CreateProcessW(program, command, nullptr, nullptr, FALSE,
                             CREATE_SUSPENDED, nullptr, nullptr, &startup,
                             &child));
    CHECK(::AssignProcessToJobObject(job, child.hProcess));
    if (mask != 0) CHECK(::SetProcessAffinityMask(child.hProcess, mask));
    CHECK(::ResumeThread(child.hThread) == 1);
    CHECK(::WaitForSingleObject(child.hProcess, 20000) == WAIT_OBJECT_0);
    DWORD cpus = 0;
    CHECK(::GetExitCodeProcess(child.hProcess, &cpus));
    ::CloseHandle(child.hThread);
    ::CloseHandle(child.hProcess);
    return cpus;
}

}  // namespace

int main(int argc, char** argv) {
    // It wins over every limit that these cases set.
    ::_putenv_s("DFTRACER_UTILS_HW_CONCURRENCY", "");
    if (argc > 1 && std::wcsstr(::GetCommandLineW(), PRINT_CPUS) != nullptr)
        return static_cast<int>(common::hardware_concurrency());
    return doctest::Context(argc, argv).run();
}

TEST_CASE("a name is found for a coroutine and for a system call") {
    const Task task = named_coroutine();
    CHECK(common::symbolize_function(*static_cast<void**>(
              task.handle.address())) == "named_coroutine");
    task.handle.destroy();
    CHECK(common::symbolize_function(reinterpret_cast<const void*>(
              &::GetCurrentProcessId)) == "GetCurrentProcessId");
}

TEST_CASE("an address with no name gives its library or nothing") {
    const auto* const library =
        reinterpret_cast<const char*>(::GetModuleHandleW(L"ntdll.dll"));
    CHECK(common::symbolize_function(library + 16) == "ntdll.dll+0x10");
    int local = 0;
    CHECK(common::symbolize_function(&local) == "?");
}

TEST_CASE("a path has the kind of its drive") {
    wchar_t folder[MAX_PATH];
    REQUIRE(::GetSystemWindowsDirectoryW(folder, MAX_PATH) != 0);
    const char drive[] = {static_cast<char>(folder[0]), ':', '\\', '\0'};
    CHECK(common::filesystem_kind(drive) == FilesystemKind::Local);
    CHECK(common::find_mountpoint(drive).str() == drive);
    const dstd::String missing = dstd::fmt<"{}dftu_none/a/b">(drive);
    CHECK(common::filesystem_kind(missing) == FilesystemKind::Local);
    CHECK(common::find_mountpoint(missing).str() == drive);
    CHECK(common::has_cluster_flock(drive));
    CHECK(common::filesystem_kind(".") != FilesystemKind::Unknown);
    bool is_listed = false;
    for (const common::MountInfo& mount : common::list_mounts())
        is_listed |= mount.mountpoint.str() == drive &&
                     mount.kind == FilesystemKind::Local;
    CHECK(is_listed);
}

TEST_CASE("a drive that is not there has no kind and no mount point") {
    const DWORD drives = ::GetLogicalDrives();
    char letter = 'Z';
    while (letter > 'A' && (drives >> (letter - 'A') & 1) != 0) --letter;
    for (const dstd::StringView rest : {"\\", "\\a\\b", "a"}) {
        const dstd::String path = dstd::fmt<"{}:{}">(letter, rest);
        CAPTURE(path.c_str());
        CHECK(common::filesystem_kind(path) == FilesystemKind::Unknown);
        CHECK(common::find_mountpoint(path).empty());
    }
}

TEST_CASE("the system does not repair an access that is not aligned") {
    CHECK((::GetErrorMode() & SEM_NOALIGNMENTFAULTEXCEPT) == 0);
}

TEST_CASE("a job and an affinity limit the CPUs") {
    const DWORD online = ::GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    const HANDLE free_job = ::CreateJobObjectW(nullptr, nullptr);
    // This program can have limits of its own.
    const DWORD free_cpus = cpus_of_child(free_job, 0);
    CHECK(free_cpus >= common::hardware_concurrency());
    DWORD_PTR own = 0, all = 0;
    REQUIRE(::GetProcessAffinityMask(::GetCurrentProcess(), &own, &all));
    CHECK(cpus_of_child(free_job, own == 0 ? 1 : own & (~own + 1)) == 1);
    ::CloseHandle(free_job);

    const HANDLE half_job = ::CreateJobObjectW(nullptr, nullptr);
    JOBOBJECT_CPU_RATE_CONTROL_INFORMATION rate{};
    rate.ControlFlags = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE |
                        JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
    rate.CpuRate = 5000;
    REQUIRE(::SetInformationJobObject(
        half_job, JobObjectCpuRateControlInformation, &rate, sizeof(rate)));
    CHECK(cpus_of_child(half_job, 0) == std::min(free_cpus, (online + 1) / 2));
    ::CloseHandle(half_job);
}
