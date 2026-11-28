// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_BENCHMARKS_BENCH_CHILD_H
#define DFTRACER_UTILS_BENCHMARKS_BENCH_CHILD_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstddef>

namespace dftu::bench {

struct ChildRun {
    /// Everything the child wrote to stdout.
    dftracer::utils::dstd::String out;
    /// Peak resident set of the child, in MiB.
    double rss_mib;
};

/// Runs the program `args[0]` with the arguments `args` in a child process.
/// Empty when it cannot start or does not exit with 0.
inline dftracer::utils::dstd::Optional<ChildRun> run_child_process(
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::CStringView>
        args) {
    dftracer::utils::dstd::Vector<char*> argv;
    for (const dftracer::utils::dstd::CStringView arg : args) {
        argv.push_back(const_cast<char*>(arg.c_str()));
    }
    argv.push_back(nullptr);
    int fds[2];
    if (::pipe(fds) != 0) return dftracer::utils::dstd::nullopt;
    pid_t pid = ::fork();
    if (pid == 0) {
        ::close(fds[0]);
        ::dup2(fds[1], STDOUT_FILENO);
        ::close(fds[1]);
        ::execv(argv[0], argv.data());
        ::_exit(127);
    }
    ::close(fds[1]);
    ChildRun child{};
    char buffer[256];
    ssize_t n;
    while ((n = ::read(fds[0], buffer, sizeof(buffer))) > 0) {
        child.out.append(buffer, static_cast<std::size_t>(n));
    }
    ::close(fds[0]);
    int status = 0;
    struct rusage usage{};
    ::wait4(pid, &status, 0, &usage);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        return dftracer::utils::dstd::nullopt;
    }
#if defined(__APPLE__)
    const double rss_bytes = static_cast<double>(usage.ru_maxrss);
#else
    const double rss_bytes = static_cast<double>(usage.ru_maxrss) * 1024.0;
#endif
    child.rss_mib = rss_bytes / (1024.0 * 1024.0);
    return child;
}

}  // namespace dftu::bench

#endif  // DFTRACER_UTILS_BENCHMARKS_BENCH_CHILD_H
