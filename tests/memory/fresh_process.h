// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H
#define DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H

#include <dftracer/utils/dstd/clock.h>
#include <dftracer/utils/dstd/optional.h>
#include <unix_process.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if defined(_WIN32)
#include <io.h>
#else
#include <fcntl.h>
#include <poll.h>
#endif
#if defined(__APPLE__)
#include <mach-o/dyld.h>
#elif defined(__EMSCRIPTEN__)
#include <emscripten.h>
#endif

#if !defined(_WIN32) && !defined(__EMSCRIPTEN__)
extern char** environ;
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
    unix_process::default_abort();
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

/// As below, but it has ended when the constructor returns.
class Process {
   public:
    explicit Process(std::string_view test_case, int timeout_ms = 0)
        : result_(run(test_case, timeout_ms)) {}
    Result wait() { return std::move(result_); }

   private:
    Result result_;
};

#elif defined(_WIN32)

/// As below, with the announced byte in the standard error.
class Process {
   public:
    explicit Process(std::string_view test_case, int timeout_ms = 0)
        : timeout_ms_(timeout_ms),
          started_(dftracer::utils::dstd::steady_now()) {
        const std::string filter =
            std::string("--test-case=").append(test_case);
        const std::string_view args[] = {filter, "--no-skip"};
        ::setenv("DFTRACER_UTILS_FRESH_PROCESS_FD", "2", 1);
        program_.start(dftracer::utils::dstd::internal::program_path(), args,
                       unix_process::Stream::Ours,
                       unix_process::Stream::Captured);
        ::unsetenv("DFTRACER_UTILS_FRESH_PROCESS_FD");
    }

    Result wait() {
        const auto used = std::chrono::duration_cast<std::chrono::milliseconds>(
            dftracer::utils::dstd::steady_now() - started_);
        // 0 is no limit.
        const auto left = std::max<std::int64_t>(timeout_ms_ - used.count(), 1);
        Result result;
        result.status = program_.wait(
            timeout_ms_ > 0 ? static_cast<unsigned>(left) : 0, &result.output);
        take_announced(result);
        return result;
    }

   private:
    unix_process::CapturedProgram program_;
    int timeout_ms_;
    decltype(dftracer::utils::dstd::steady_now()) started_;
};

#else

/// One test case of this binary that is skipped by default, in a new process,
/// so it starts with no heap, cache or thread state from the tests that ran
/// before it. An object that ends before wait() kills it.
class Process {
   public:
    /// A process that runs longer than @p timeout_ms, when not 0, is killed.
    explicit Process(std::string_view test_case, int timeout_ms = 0)
        : has_limit_(timeout_ms > 0),
          deadline_(dftracer::utils::dstd::steady_now() +
                    std::chrono::milliseconds(timeout_ms)) {
        constexpr std::string_view FD_ENV = "DFTRACER_UTILS_FRESH_PROCESS_FD=";
        int announced[2];
        int err[2];
        if (!make_pipe(announced)) return;
        announced_ = announced[0];
        if (!make_pipe(err)) {
            ::close(announced[1]);
            return;
        }
        err_ = err[0];
        // The child of a process with threads may not allocate.
        std::string self = self_path();
        std::string filter = std::string("--test-case=").append(test_case);
        std::string no_skip = "--no-skip";
        std::string fd =
            std::string(FD_ENV).append(std::to_string(announced[1]));
        char* const args[] = {self.data(), filter.data(), no_skip.data(),
                              nullptr};
        std::vector<char*> env;
        for (char** entry = environ; *entry != nullptr; ++entry)
            if (!std::string_view(*entry).starts_with(FD_ENV))
                env.push_back(*entry);
        env.push_back(fd.data());
        env.push_back(nullptr);
        pid_ = ::fork();
        if (pid_ == 0) {
            no_core_dump::disable();
            ::dup2(err[1], STDERR_FILENO);
            ::fcntl(announced[1], F_SETFD, 0);
            ::execve(self.c_str(), args, env.data());
            ::_exit(127);
        }
        ::close(announced[1]);
        ::close(err[1]);
    }
    Process(Process&& other) noexcept
        : pid_(std::exchange(other.pid_, -1)),
          announced_(std::exchange(other.announced_, -1)),
          err_(std::exchange(other.err_, -1)),
          has_limit_(other.has_limit_),
          deadline_(other.deadline_) {}
    Process& operator=(Process&&) = delete;
    ~Process() {
        if (pid_ > 0) {
            ::kill(pid_, SIGKILL);
            reap(0);
        }
        if (announced_ >= 0) ::close(announced_);
        if (err_ >= 0) ::close(err_);
    }

    Result wait() {
        Result result;
        if (pid_ <= 0) {
            result.status = -1;
            return result;
        }
        // The limit bounds the read as well as the wait, so a hung child that
        // keeps its stderr open fails the test instead of hanging it.
        const bool is_late = !read_output(result.output);
        std::fputs(result.output.c_str(), stderr);
        dftracer::utils::dstd::Optional<int> status;
        if (!is_late && has_limit_)
            while (!(status = reap(WNOHANG)) && left_ms() > 0) ::usleep(10000);
        if (!status && has_limit_) ::kill(pid_, SIGKILL);
        if (!status) status = reap(0);
        result.status = *status;
        pid_ = -1;
        char byte = 0;
        result.announced = ::read(announced_, &byte, 1) == 1;
        return result;
    }

   private:
    /// A pipe that no other program inherits.
    static bool make_pipe(int* ends) {
        if (::pipe(ends) != 0) return false;
        ::fcntl(ends[0], F_SETFD, FD_CLOEXEC);
        ::fcntl(ends[1], F_SETFD, FD_CLOEXEC);
        return true;
    }

    /// The wait status, -1 when the call fails, or nothing while the process
    /// runs and @p flags has WNOHANG.
    dftracer::utils::dstd::Optional<int> reap(int flags) const {
        int status = 0;
        pid_t got = 0;
        do got = ::waitpid(pid_, &status, flags);
        while (got < 0 && errno == EINTR);
        if (got == 0) return {};
        return got == pid_ ? status : -1;
    }

    int left_ms() const {
        return static_cast<int>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline_ - dftracer::utils::dstd::steady_now())
                .count());
    }

    /// False when the time is over before the end of the output.
    bool read_output(std::string& output) const {
        char chunk[512];
        for (;;) {
            const int wait_ms = has_limit_ ? left_ms() : -1;
            if (has_limit_ && wait_ms <= 0) return false;
            pollfd ready{err_, POLLIN, 0};
            const int count = ::poll(&ready, 1, wait_ms);
            if (count < 0 && errno == EINTR) continue;
            if (count == 0) return false;
            const ssize_t got = ::read(err_, chunk, sizeof(chunk));
            if (got < 0 && errno == EINTR) continue;
            if (got <= 0) return true;
            output.append(chunk, static_cast<std::size_t>(got));
        }
    }

    pid_t pid_ = -1;
    int announced_ = -1;
    int err_ = -1;
    bool has_limit_;
    decltype(dftracer::utils::dstd::steady_now()) deadline_;
};

#endif

#if !defined(__EMSCRIPTEN__)
/// Runs one skipped test case of this binary in a new process to its end.
inline Result run(std::string_view test_case, int timeout_ms = 0) {
    return Process(test_case, timeout_ms).wait();
}
#endif

}  // namespace fresh_process

#endif  // DFTRACER_UTILS_TESTS_MEMORY_FRESH_PROCESS_H
