// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H
#define DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H

#include <dftracer/utils/dstd/clock.h>
#include <memory/unix_process.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>

#if defined(_WIN32)
#include <io.h>
#else
#include <poll.h>
#endif
#if defined(__APPLE__)
#include <mach-o/dyld.h>
#elif defined(__EMSCRIPTEN__)
#include <emscripten.h>
#endif

namespace fresh_process {

/// What announce() writes: a byte that no test prints.
inline constexpr char ANNOUNCED = '\x06';

#if !defined(_WIN32)
inline std::string self_path() {
    char buffer[4096];
#if defined(__APPLE__)
    auto size = static_cast<std::uint32_t>(sizeof(buffer));
    if (_NSGetExecutablePath(buffer, &size) != 0) return {};
    return buffer;
#else
    ssize_t n = ::readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
    if (n <= 0) return {};
    buffer[n] = '\0';
    return buffer;
#endif
}
#endif

struct Result {
    int status = 0;
    bool announced = false;
    /// What the process wrote to standard error. run() also copies it to this
    /// process's standard error.
    std::string output;

    bool ok() const {
        int copy = status;
        return announced && WIFEXITED(copy) && WEXITSTATUS(copy) == 0;
    }

    /// The process ran the case, ended by SIGABRT and wrote @p text.
    bool aborted_with(std::string_view text) const {
        int copy = status;
        return announced && WIFSIGNALED(copy) && WTERMSIG(copy) == SIGABRT &&
               output.find(text) != std::string::npos;
    }
};

/// Called first by a test case that run() starts. doctest exits with 0 when no
/// test case matches the name, and this tells run() that the case really ran.
inline void announce() {
#if !defined(_WIN32)
    no_core_dump::disable();
#endif
    // Raw read: the memory tests link no common, and this runs before the
    // exact counters of a fresh process, where an allocation would show.
    const char* fd = std::getenv("DFTRACER_UTILS_FRESH_PROCESS_FD");
    if (fd == nullptr) return;
    char byte = ANNOUNCED;
#if defined(_WIN32)
    (void)::_write(std::atoi(fd), &byte, 1);
#else
    ssize_t written = ::write(std::atoi(fd), &byte, 1);
    (void)written;
#endif
}

/// Like announce(), for a case that ends in abort().
inline void announce_abort() {
    announce();
    memory_test::default_abort();
}

#if defined(__EMSCRIPTEN__) || defined(_WIN32)
// The announced byte came with the output.
inline void take_announced(Result& result) {
    if (const auto at = result.output.find(ANNOUNCED);
        at != std::string::npos) {
        result.announced = true;
        result.output.erase(at, 1);
    }
    std::fputs(result.output.c_str(), stderr);
}
#endif

#if defined(__EMSCRIPTEN__)

EM_JS_DEPS(fresh_process, "$UTF8ToString,$stringToUTF8");

/// As below, in a new Node process. An abort there exits with 1, so the status
/// comes from the text that Emscripten writes. That text goes to a file,
/// because a write to a full pipe does not wait there and the text is lost.
/// Node can hang at its exit after an abort, so there is always a timeout, and
/// the text of the abort counts more than the kill.
inline Result run(std::string_view test_case, int timeout_ms = 0) {
    constexpr int DEFAULT_TIMEOUT_MS = 300'000;
    if (timeout_ms <= 0) timeout_ms = DEFAULT_TIMEOUT_MS;
    std::string filter = "--test-case=";
    filter.append(test_case);
    std::string env;
    for (char** entry = environ; *entry != nullptr; ++entry) {
        env += *entry;
        env += '\n';
    }
    env += "DFTRACER_UTILS_FRESH_PROCESS_FD=2";
    Result result;
    result.output.resize(std::size_t{1} << 22);
    // clang-format off
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdollar-in-identifier-extension"
    EM_ASM({
        const env = {};
        for (const entry of UTF8ToString($1).split("\n")) {
            const at = entry.indexOf("=");
            if (at > 0) env[entry.slice(0, at)] = entry.slice(at + 1);
        }
        const fs = require("node:fs");
        const file = require("node:os").tmpdir() + "/stderr-" + process.pid;
        const fd = fs.openSync(file, "w");
        const child = require("node:child_process").spawnSync(
            process.execPath, [process.argv[1], UTF8ToString($0), "--no-skip"],
            { env, stdio: ["ignore", "inherit", fd], timeout: $2,
              killSignal: "SIGKILL" });
        fs.closeSync(fd);
        const text = fs.readFileSync(file, "utf8");
        fs.rmSync(file);
        const aborted = text.includes("Aborted(");
        HEAP32[$3 / 4] = aborted ? 6 : child.signal ? 9 : child.status << 8;
        stringToUTF8(text, $4, $5);
    }, filter.c_str(), env.c_str(), timeout_ms, &result.status,
       result.output.data(), static_cast<int>(result.output.size()));
#pragma clang diagnostic pop
    // clang-format on
    result.output.resize(result.output.find('\0'));
    take_announced(result);
    return result;
}

#elif defined(_WIN32)

/// As below, with the announced byte in the standard error.
inline Result run(std::string_view test_case, int timeout_ms = 0) {
    std::string args = "\"--test-case=";
    args.append(test_case).append("\" --no-skip");
    ::setenv("DFTRACER_UTILS_FRESH_PROCESS_FD", "2", 1);
    Result result;
    result.status = memory_test::run_self(
        args, static_cast<unsigned>(timeout_ms), &result.output);
    take_announced(result);
    return result;
}

#else

/// Runs one test case of this binary that is skipped by default in a new
/// process, so it starts with no heap, cache or thread state from the tests
/// that ran before it.
inline Result run(std::string_view test_case, int timeout_ms = 0) {
    std::string self = self_path();
    std::string filter = "--test-case=";
    filter.append(test_case);
    int fds[2];
    int err[2];
    Result result;
    if (::pipe(fds) != 0) return result;
    if (::pipe(err) != 0) {
        ::close(fds[0]);
        ::close(fds[1]);
        return result;
    }
    pid_t pid = ::fork();
    if (pid == 0) {
        no_core_dump::disable();
        ::close(fds[0]);
        ::close(err[0]);
        ::dup2(err[1], STDERR_FILENO);
        ::close(err[1]);
        ::setenv("DFTRACER_UTILS_FRESH_PROCESS_FD",
                 std::to_string(fds[1]).c_str(), 1);
        ::execl(self.c_str(), self.c_str(), filter.c_str(), "--no-skip",
                static_cast<char*>(nullptr));
        ::_exit(127);
    }
    ::close(fds[1]);
    ::close(err[1]);
    // A timeout bounds the read as well as the wait, so a hung child that
    // keeps its stderr open fails the test instead of hanging it.
    const auto deadline = dftracer::utils::dstd::steady_now() +
                          std::chrono::milliseconds(timeout_ms);
    bool timed_out = false;
    char chunk[512];
    for (;;) {
        int wait_ms = -1;
        if (timeout_ms > 0) {
            const auto left =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline - dftracer::utils::dstd::steady_now());
            if (left.count() <= 0) {
                timed_out = true;
                break;
            }
            wait_ms = static_cast<int>(left.count());
        }
        pollfd pfd{err[0], POLLIN, 0};
        const int ready = ::poll(&pfd, 1, wait_ms);
        if (ready < 0 && errno == EINTR) continue;
        if (ready == 0) {
            timed_out = true;
            break;
        }
        const ssize_t got = ::read(err[0], chunk, sizeof(chunk));
        if (got <= 0) break;
        result.output.append(chunk, static_cast<std::size_t>(got));
    }
    ::close(err[0]);
    std::fputs(result.output.c_str(), stderr);
    while (!timed_out && timeout_ms > 0 &&
           ::waitpid(pid, &result.status, WNOHANG) == 0) {
        if (dftracer::utils::dstd::steady_now() >= deadline) {
            timed_out = true;
            break;
        }
        ::usleep(10000);
    }
    if (timed_out || timeout_ms <= 0) {
        if (timed_out) ::kill(pid, SIGKILL);
        ::waitpid(pid, &result.status, 0);
    }
    char byte = 0;
    result.announced = ::read(fds[0], &byte, 1) == 1;
    ::close(fds[0]);
    return result;
}

#endif

}  // namespace fresh_process

#endif  // DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H
