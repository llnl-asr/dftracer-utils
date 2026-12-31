// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_UNIX_PROCESS_H
#define DFTRACER_UTILS_TESTS_MEMORY_UNIX_PROCESS_H

// The calls of Unix that the memory tests make, and what Windows has for them.

#include <signal.h>

#ifndef _WIN32

#include <no_core_dump.h>
#include <pthread.h>
#include <sys/wait.h>
#include <unistd.h>

namespace memory_test {

/// For a process that ends in abort(): doctest would report it as a crash.
inline void default_abort() {
    no_core_dump::disable();
    ::signal(SIGABRT, SIG_DFL);
}

}  // namespace memory_test

#else

#include <process.h>
#include <windows.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <string_view>
#include <thread>

using pid_t = int;
using ssize_t = std::ptrdiff_t;

// A wait status has the signal in the low 7 bits and the exit code above them.
#define WIFSIGNALED(status) (((status) & 0x7f) != 0)
#define WTERMSIG(status) ((status) & 0x7f)
#define WIFEXITED(status) (((status) & 0x7f) == 0)
#define WEXITSTATUS(status) (((status) >> 8) & 0xff)

// No test that forks runs here: ctest leaves out each with "fork" in its name.
inline pid_t fork() { return -1; }
inline pid_t waitpid(pid_t, int*, int) { return -1; }
// Each child has a time limit of its own.
inline unsigned alarm(unsigned) { return 0; }
inline int pause() {
    ::Sleep(INFINITE);
    return -1;
}

inline int setenv(std::string_view name, std::string_view value,
                  int should_replace) {
    const std::string key(name);
    if (should_replace == 0 && std::getenv(key.c_str()) != nullptr) return 0;
    return ::_putenv_s(key.c_str(), std::string(value).c_str());
}
inline int unsetenv(std::string_view name) { return ::setenv(name, "", 1); }

using pthread_t = HANDLE;
inline int pthread_create(pthread_t* thread, const void*, void* (*body)(void*),
                          void* arg) {
    struct Start {
        void* (*body)(void*);
        void* arg;
        HANDLE is_read;
    } start{body, arg, ::CreateEventW(nullptr, TRUE, FALSE, nullptr)};
    *thread = ::CreateThread(
        nullptr, 0,
        [](void* raw) -> DWORD {
            const Start own = *static_cast<Start*>(raw);
            ::SetEvent(own.is_read);
            own.body(own.arg);
            return 0;
        },
        &start, 0, nullptr);
    if (*thread != nullptr) ::WaitForSingleObject(start.is_read, INFINITE);
    ::CloseHandle(start.is_read);
    return *thread != nullptr ? 0 : -1;
}
inline int pthread_join(pthread_t thread, void**) {
    ::WaitForSingleObject(thread, INFINITE);
    return ::CloseHandle(thread) != 0 ? 0 : -1;
}

using pthread_key_t = DWORD;
inline int pthread_key_create(pthread_key_t* key, void (*end)(void*)) {
    *key = ::FlsAlloc(end);
    return *key != FLS_OUT_OF_INDEXES ? 0 : -1;
}
inline int pthread_setspecific(pthread_key_t key, void* value) {
    return ::FlsSetValue(key, value) != 0 ? 0 : -1;
}
inline int pthread_key_delete(pthread_key_t key) {
    return ::FlsFree(key) != 0 ? 0 : -1;
}

namespace memory_test {

// The exit code that stands for an end by abort().
inline constexpr int ABORTED = 134;

inline void default_abort() {
    ::signal(SIGABRT, [](int) { ::_exit(ABORTED); });
}

/// Starts this program again with @p args and gives its wait status. After
/// @p timeout_ms, when not 0, it and all that it started end by SIGKILL (9).
/// @p output gets its standard error; with null it prints nothing.
inline int run_self(std::string_view args, unsigned timeout_ms,
                    std::string* output) {
    constexpr int KILLED = 9;
    char self[4096];
    const DWORD size = ::GetModuleFileNameA(nullptr, self, sizeof(self));
    if (size == 0 || size == sizeof(self)) return -1;
    std::string line = "\"";
    line.append(self, size).append("\" ").append(args);

    SECURITY_ATTRIBUTES inherited{sizeof(inherited), nullptr, TRUE};
    HANDLE from_child = nullptr;
    HANDLE to_us = nullptr;
    if (::CreatePipe(&from_child, &to_us, &inherited, 0) == 0) return -1;
    ::SetHandleInformation(from_child, HANDLE_FLAG_INHERIT, 0);
    HANDLE nothing = ::CreateFileW(L"NUL", GENERIC_READ | GENERIC_WRITE,
                                   FILE_SHARE_READ | FILE_SHARE_WRITE,
                                   &inherited, OPEN_EXISTING, 0, nullptr);
    STARTUPINFOA startup{};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = nothing;
    startup.hStdOutput =
        output != nullptr ? ::GetStdHandle(STD_OUTPUT_HANDLE) : nothing;
    startup.hStdError = output != nullptr ? to_us : nothing;

    // Ends what the child started too, which can hold the pipe open.
    HANDLE job = ::CreateJobObjectW(nullptr, nullptr);
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
    limits.BasicLimitInformation.LimitFlags =
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    ::SetInformationJobObject(job, JobObjectExtendedLimitInformation, &limits,
                              sizeof(limits));
    PROCESS_INFORMATION child{};
    const bool is_started =
        ::CreateProcessA(nullptr, line.data(), nullptr, nullptr, TRUE,
                         CREATE_SUSPENDED, nullptr, nullptr, &startup,
                         &child) != 0;
    ::CloseHandle(to_us);
    ::CloseHandle(nothing);
    int status = -1;
    if (is_started) {
        ::AssignProcessToJobObject(job, child.hProcess);
        ::ResumeThread(child.hThread);
        std::thread reader([&] {
            char chunk[512];
            DWORD got = 0;
            while (::ReadFile(from_child, chunk, sizeof(chunk), &got,
                              nullptr) != 0) {
                if (output == nullptr) continue;
                for (const char c : std::string_view(chunk, got))
                    if (c != '\r') output->push_back(c);
            }
        });
        const bool is_done =
            ::WaitForSingleObject(child.hProcess,
                                  timeout_ms != 0 ? timeout_ms : INFINITE) ==
            WAIT_OBJECT_0;
        DWORD code = 0;
        ::GetExitCodeProcess(child.hProcess, &code);
        ::CloseHandle(job);
        job = nullptr;
        reader.join();
        // A system error such as an access violation has the high bits set.
        status = !is_done          ? KILLED
                 : code == ABORTED ? SIGABRT
                 : code > 0xff     ? SIGSEGV
                                   : static_cast<int>(code) << 8;
        ::CloseHandle(child.hThread);
        ::CloseHandle(child.hProcess);
    }
    if (job != nullptr) ::CloseHandle(job);
    ::CloseHandle(from_child);
    return status;
}

}  // namespace memory_test

#endif

#endif  // DFTRACER_UTILS_TESTS_MEMORY_UNIX_PROCESS_H
