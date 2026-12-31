// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_CHILD_PROCESS_H
#define DFTRACER_UTILS_TESTS_CHILD_PROCESS_H

#include <dftracer/utils/common/env.h>
#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <memory/fresh_process.h>
#include <unix_process.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iterator>
#include <thread>

namespace dftu_utils_test {

#ifdef _WIN32
inline constexpr const char* CHILD_CALL_ENV = "DFTU_TEST_CHILD_CALL";

/// What status_in_child() gave so far in the current test case.
struct EarlierCalls {
    const doctest::TestCaseData* in_case = nullptr;
    std::size_t count = 0;
    int statuses[64];
};

inline EarlierCalls& earlier_calls() {
    static EarlierCalls s_calls;
    const auto* current = doctest::getContextOptions()->currentTest;
    if (s_calls.in_case != current) s_calls.count = 0;
    s_calls.in_case = current;
    return s_calls;
}

/// Starts the current test case again, for the call after @p earlier.
inline int run_case_to_call(const EarlierCalls& earlier, unsigned limit_s) {
    dftracer::utils::dstd::String filter = "--test-case=";
    for (const char* c = earlier.in_case->m_name; *c != '\0'; ++c) {
        if (*c == ',' || *c == '\\') filter.push_back('\\');
        // doctest cannot escape a '*', and '?' takes one character.
        filter.push_back(*c == '*' ? '?' : *c);
    }
    dftracer::utils::dstd::String statuses = "after";
    for (std::size_t i = 0; i < earlier.count; ++i)
        dftracer::utils::dstd::fmt_append<" {}">(statuses, earlier.statuses[i]);
    const dftracer::utils::dstd::StringView args[] = {filter, "--no-skip"};
    ::setenv(CHILD_CALL_ENV, statuses, 1);
    const int status = unix_process::run_program(
        dftracer::utils::dstd::internal::program_path(), args, limit_s * 1000,
        unix_process::Stream::Nothing, unix_process::Stream::Nothing,
        static_cast<dftracer::utils::dstd::String*>(nullptr));
    ::unsetenv(CHILD_CALL_ENV);
    return status;
}

/// The status that @p text has for the call after @p earlier, or nothing when
/// that is the call to run.
inline dftracer::utils::dstd::Optional<int> replayed_status(
    const EarlierCalls& earlier, dftracer::utils::dstd::StringView text) {
    std::size_t at = text.find(' ');
    for (std::size_t i = 0; i < earlier.count; ++i) at = text.find(' ', at + 1);
    if (at == text.npos) return dftracer::utils::dstd::nullopt;
    const auto word = text.substr(at + 1);
    const auto status =
        dftracer::utils::dstd::from_chars<int>(word.substr(0, word.find(' ')));
    REQUIRE(status.has_value());
    return *status;
}
#endif

/// Runs @p body in a process of its own that exits with what it returns, and
/// gives the wait status. Unix forks. Windows starts the current test case
/// again, where the calls before this one give what they gave here, and runs
/// @p body, so the child has no state of this process.
template <class Body>
int status_in_child(Body body, unsigned limit_s = 60) {
#ifdef _WIN32
    EarlierCalls& earlier = earlier_calls();
    REQUIRE(earlier.count < std::size(earlier.statuses));
    const auto replay =
        dftracer::utils::common::Env::get<dftracer::utils::dstd::StringView>(
            CHILD_CALL_ENV);
    int status = 0;
    if (!replay) {
        status = run_case_to_call(earlier, limit_s);
    } else if (const auto known = replayed_status(earlier, *replay)) {
        status = *known;
    } else {
        ::unsetenv(CHILD_CALL_ENV);
        unix_process::default_abort();
        ::_exit(body());
    }
    earlier.statuses[earlier.count++] = status;
    return status;
#else
    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);
    if (pid == 0) {
        ::alarm(limit_s);
        ::_exit(body());
    }
    int status = -1;
    REQUIRE(::waitpid(pid, &status, 0) == pid);
    return status;
#endif
}

/// The id of another process that runs.
inline std::uint64_t running_process() {
#ifdef _WIN32
    // The System process, which runs as long as Windows does.
    return 4;
#else
    return static_cast<std::uint64_t>(::getppid());
#endif
}

/// The id of a process that ended.
inline std::uint64_t ended_process() {
#ifdef _WIN32
    const dftracer::utils::dstd::StringView args[] = {"/c", "exit"};
    unix_process::Program child;
    REQUIRE(child.start("cmd", args));
    REQUIRE(child.ends_within(INFINITE));
    return child.id();
#else
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) ::_exit(0);
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    return static_cast<std::uint64_t>(child);
#endif
}

/// The number of this process among those that count in the folder @p dir.
inline int take_number(dftracer::utils::dstd::PathView dir) {
    for (int n = 0;; ++n) {
        const auto made = dftracer::utils::dstd::fs::create_directory(
            dir / dftracer::utils::dstd::to_string(n));
        REQUIRE(made.has_value());
        if (*made) return n;
    }
}

/// Waits until some process has the number @p n in the folder @p dir. False
/// when none has it after @p limit.
[[nodiscard]] inline bool wait_for_number(
    dftracer::utils::dstd::PathView dir, int n,
    std::chrono::seconds limit = std::chrono::seconds(60)) {
    const dftracer::utils::dstd::Path taken =
        dir / dftracer::utils::dstd::to_string(n);
    const auto deadline = dftracer::utils::dstd::steady_now() + limit;
    while (!dftracer::utils::dstd::fs::exists(taken).value_or(false)) {
        if (dftracer::utils::dstd::steady_now() > deadline) return false;
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    return true;
}

/// Processes that run the skipped test case @p test_case at the same time. They
/// end with this object.
class ChildProcesses {
   public:
    ChildProcesses(dftracer::utils::dstd::StringView test_case, int count,
                   int timeout_ms) {
        for (int i = 0; i < count; ++i)
            running_.emplace_back(test_case, timeout_ms);
    }

    /// Waits for all of them and checks that each ended well.
    void join() {
        for (fresh_process::Process& child : running_) {
            const fresh_process::Result result = child.wait();
            CAPTURE(result.status);
            CHECK(result.ok());
        }
        running_.clear();
    }

   private:
    dftracer::utils::dstd::Vector<fresh_process::Process> running_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_CHILD_PROCESS_H
