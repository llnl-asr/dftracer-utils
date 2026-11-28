// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_READ_CHILD_H
#define DFTRACER_UTILS_TESTS_READ_CHILD_H

#include <dftracer/utils/dstd/string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cstddef>

namespace dftu_utils_test {

/// Reads `fd`, the read end of a pipe from the child `pid`, to its end, closes
/// it and waits for the child; `status` gets the wait status. The read ends
/// before the wait, so a child that fills the pipe does not deadlock.
inline dftracer::utils::dstd::String read_child(int fd, pid_t pid,
                                                int& status) {
    dftracer::utils::dstd::String text;
    char buffer[4096];
    ssize_t n;
    while ((n = ::read(fd, buffer, sizeof(buffer))) > 0)
        text.append(buffer, static_cast<std::size_t>(n));
    ::close(fd);
    ::waitpid(pid, &status, 0);
    return text;
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_READ_CHILD_H
