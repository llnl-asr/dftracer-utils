// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_PROCESS_RESULT_H
#define DFTRACER_UTILS_TESTS_BINARIES_PROCESS_RESULT_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <unix_process.h>
#ifndef _WIN32
#include <sys/resource.h>
#endif

#include <cstdint>
#include <string>

namespace dftu_utils_test {

/// What a captured run keeps of the child's output.
enum class Capture { Stdout, StdoutAndStderr, Stderr };

/// The outcome of a captured run. `exit_code` is -1 when the child did not
/// exit normally, `signal` the signal that ended it, or 0.
struct ProcessResult {
    int exit_code = -1;
    int signal = 0;
    dftracer::utils::dstd::String text;
    /// The most memory that the child held.
    std::uint64_t peak_bytes = 0;
};

/// Run `binary` with `args`, capturing the output `capture` names. The output
/// is read to EOF before the wait, so a child that writes more than a pipe
/// buffer does not deadlock.
inline ProcessResult run_process_result(
    dftracer::utils::dstd::CStringView binary,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> args,
    Capture capture) {
    ProcessResult result;
#ifdef _WIN32
    using unix_process::Stream;
    const int status = unix_process::run_program(
        binary, args, 0,
        capture != Capture::Stderr ? Stream::Captured : Stream::Ours,
        capture != Capture::Stdout ? Stream::Captured : Stream::Ours,
        &result.text, &result.peak_bytes);
#else
    int fds[2];
    if (::pipe(fds) != 0) return result;

    dftracer::utils::dstd::Vector<const char*> argv;
    argv.push_back(binary.c_str());
    for (const auto& a : args) argv.push_back(a.c_str());
    argv.push_back(nullptr);

    pid_t pid = ::fork();
    if (pid < 0) {
        ::close(fds[0]);
        ::close(fds[1]);
        return result;
    }
    if (pid == 0) {
        ::close(fds[0]);
        if (capture != Capture::Stderr) ::dup2(fds[1], STDOUT_FILENO);
        if (capture != Capture::Stdout) ::dup2(fds[1], STDERR_FILENO);
        ::close(fds[1]);
        ::execv(binary.c_str(), const_cast<char* const*>(argv.data()));
        ::_exit(127);
    }

    ::close(fds[1]);
    // Drain to EOF before waiting: a child writing more than one pipe buffer
    // blocks until it is read, so waiting first would deadlock.
    char buf[4096];
    ssize_t n;
    while ((n = ::read(fds[0], buf, sizeof(buf))) > 0)
        result.text.append(buf, static_cast<std::size_t>(n));
    ::close(fds[0]);

    int status = 0;
    struct rusage used{};
    ::wait4(pid, &status, 0, &used);
    result.peak_bytes = static_cast<std::uint64_t>(used.ru_maxrss);
#if !defined(__APPLE__)
    result.peak_bytes *= 1024;
#endif
#endif
    result.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    result.signal = WIFSIGNALED(status) ? WTERMSIG(status) : 0;
    return result;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_PROCESS_RESULT_H
