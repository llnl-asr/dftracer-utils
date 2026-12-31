// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_SCOPED_FD_H
#define DFTRACER_UTILS_DSTD_SCOPED_FD_H

#include <unistd.h>

namespace dftracer::utils::dstd {

/// Move-only owner of a raw file descriptor of Unix that closes it on
/// destruction. reset() closes any current fd before taking the new one, so a
/// descriptor is closed exactly once across move, reset and destroy.
struct ScopedFd {
    int value = -1;

    ScopedFd() = default;
    explicit ScopedFd(int fd) noexcept : value(fd) {}

    ScopedFd(const ScopedFd&) = delete;
    ScopedFd& operator=(const ScopedFd&) = delete;

    ScopedFd(ScopedFd&& other) noexcept : value(other.value) {
        other.value = -1;
    }

    ScopedFd& operator=(ScopedFd&& other) noexcept {
        if (this != &other) {
            reset(other.value);
            other.value = -1;
        }
        return *this;
    }

    ~ScopedFd() { reset(); }

    /// Closes the current fd, if any, and adopts @p fd.
    void reset(int fd = -1) noexcept {
        if (value >= 0) ::close(value);
        value = fd;
    }

    int release() noexcept {
        const int fd = value;
        value = -1;
        return fd;
    }

    int get() const noexcept { return value; }
    bool valid() const noexcept { return value >= 0; }
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_SCOPED_FD_H
