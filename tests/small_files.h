// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SMALL_FILES_H
#define DFTRACER_UTILS_TESTS_SMALL_FILES_H

#include <dftracer/utils/common/error.h>
#include <doctest/doctest.h>

#ifdef _WIN32
#include <disk_room.h>

#include <cstdint>
#else
#include <signal.h>
#include <sys/resource.h>
#endif

#include <cerrno>

namespace dftu_utils_test {

#ifdef _WIN32

using rlim_t = std::uint64_t;

/// What a write past the limit gives.
inline constexpr int PAST_LIMIT_ERRNO = ENOSPC;
inline constexpr dftracer::utils::common::ErrorCode PAST_LIMIT_CODE =
    dftracer::utils::common::ErrorCode::NoSpace;
inline constexpr const char* PAST_LIMIT_TEXT = "No space left on device";
/// Whether a write that crosses the limit moves the bytes before it.
inline constexpr bool WRITES_UP_TO_LIMIT = false;

// Windows has no limit for a file, so the disk takes `bytes` more instead.
struct SmallFiles {
    DiskRoom room;
    explicit SmallFiles(rlim_t bytes)
        : room(static_cast<std::int64_t>(bytes)) {}
};

#else

/// What a write past the limit gives.
inline constexpr int PAST_LIMIT_ERRNO = EFBIG;
inline constexpr dftracer::utils::common::ErrorCode PAST_LIMIT_CODE =
    dftracer::utils::common::ErrorCode::Io;
inline constexpr const char* PAST_LIMIT_TEXT = "File too large";
/// Whether a write that crosses the limit moves the bytes before it.
inline constexpr bool WRITES_UP_TO_LIMIT = true;

// No file of this process grows past `bytes` until the guard ends.
struct SmallFiles {
    rlimit before{};
    struct sigaction action{};
    explicit SmallFiles(rlim_t bytes) {
        REQUIRE(::getrlimit(RLIMIT_FSIZE, &before) == 0);
        rlimit small = before;
        small.rlim_cur = bytes;
        struct sigaction ignored{};
        ignored.sa_handler = SIG_IGN;
        REQUIRE(::sigaction(SIGXFSZ, &ignored, &action) == 0);
        const bool is_limited = ::setrlimit(RLIMIT_FSIZE, &small) == 0;
        if (!is_limited) ::sigaction(SIGXFSZ, &action, nullptr);
        REQUIRE(is_limited);
    }
    ~SmallFiles() {
        ::setrlimit(RLIMIT_FSIZE, &before);
        ::sigaction(SIGXFSZ, &action, nullptr);
    }
    SmallFiles(const SmallFiles&) = delete;
    SmallFiles& operator=(const SmallFiles&) = delete;
};

#endif

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SMALL_FILES_H
