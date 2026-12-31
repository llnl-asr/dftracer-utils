// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_CHILD_H
#define DFTRACER_UTILS_TESTS_MEMORY_CHILD_H

#include <dftracer/utils/common/platform_compat.h>
#include <doctest/doctest.h>
#include <unix_process.h>

#ifdef _WIN32
#include <cstdint>
#include <cstdlib>
#include <string>
#include <string_view>
#else
#include <fcntl.h>
#endif

namespace memory_test {

#ifndef _WIN32

template <class Body>
int run_in_fork(Body body, unsigned seconds) {
    const unsigned outer = seconds != 0 ? ::alarm(seconds + 10) : 0;
    pid_t pid = ::fork();
    if (pid == 0) {
        if (seconds != 0) ::alarm(seconds);
        int null = ::open("/dev/null", O_WRONLY);
#ifndef DFTRACER_UTILS_TSAN_ENABLED
        ::dup2(null, STDERR_FILENO);
#endif
        ::dup2(null, STDOUT_FILENO);
        unix_process::default_abort();
        body();
        ::_exit(0);
    }
    int status = -1;
    ::waitpid(pid, &status, 0);
    if (seconds != 0) ::alarm(outer);
    return status;
}

/// The wait status of a forked child that runs @p body with its output
/// discarded, or -1 when the fork fails. ThreadSanitizer keeps its error
/// output, which has the report. The child leaves with _exit, so the exit check
/// does not run there. With @p seconds a child that hangs ends by SIGALRM, and
/// so does this process a little later when the fork or the wait hangs.
inline int run_in_child(void (*body)(), unsigned seconds = 0) {
    return run_in_fork(body, seconds);
}

/// Gives @p body @p value. Windows has no fork, so there a body sees nothing
/// else of its parent.
inline int run_in_child(void (*body)(int value), int value,
                        unsigned seconds = 0) {
    return run_in_fork([=] { body(value); }, seconds);
}

#else

inline constexpr const char* BODY_ENV = "DFTRACER_UTILS_CHILD_BODY";
inline constexpr const char* VALUE_ENV = "DFTRACER_UTILS_CHILD_VALUE";

inline std::uintptr_t program_base() {
    return reinterpret_cast<std::uintptr_t>(::GetModuleHandleW(nullptr));
}

// The new process finds @p body by its place in the program.
inline int run_in_new_process(std::uintptr_t body, std::string_view value,
                              unsigned seconds) {
    constexpr unsigned MOST_SECONDS = 60;
    ::setenv(BODY_ENV, std::to_string(body - program_base()).c_str(), 1);
    if (value.empty())
        ::unsetenv(VALUE_ENV);
    else
        ::setenv(VALUE_ENV, value, 1);
    const std::string_view args[] = {"--test-case=the body of a child",
                                     "--no-skip"};
    const int status = unix_process::run_program(
        dftracer::utils::dstd::internal::program_path(), args,
        (seconds != 0 ? seconds : MOST_SECONDS) * 1000,
        unix_process::Stream::Nothing, unix_process::Stream::Nothing,
        static_cast<dftracer::utils::dstd::String*>(nullptr));
    ::unsetenv(BODY_ENV);
    return status;
}

inline int run_in_child(void (*body)(), unsigned seconds = 0) {
    return run_in_new_process(reinterpret_cast<std::uintptr_t>(body), "",
                              seconds);
}

inline int run_in_child(void (*body)(int value), int value,
                        unsigned seconds = 0) {
    return run_in_new_process(reinterpret_cast<std::uintptr_t>(body),
                              std::to_string(value), seconds);
}

TEST_CASE("the body of a child" * doctest::skip()) {
    const char* const place = std::getenv(BODY_ENV);
    REQUIRE(place != nullptr);
    const std::uintptr_t body =
        program_base() + std::strtoull(place, nullptr, 10);
    const char* const value = std::getenv(VALUE_ENV);
    unix_process::default_abort();
    if (value == nullptr) {
        reinterpret_cast<void (*)()>(body)();
    } else {
        reinterpret_cast<void (*)(int)>(body)(std::atoi(value));
    }
    ::_exit(0);
}

#endif

/// The exit code in a wait status, 128 and the signal for a child that one
/// ended, or -1 for neither.
inline int exit_code(int status) {
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1;
}

}  // namespace memory_test

#endif  // DFTRACER_UTILS_TESTS_MEMORY_CHILD_H
