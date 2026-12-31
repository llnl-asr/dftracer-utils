// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FEW_FILES_H
#define DFTRACER_UTILS_TESTS_FEW_FILES_H

// Windows sets no limit on the open files of a process, so a case that needs
// one stays out there.
#ifndef _WIN32

#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <unix_process.h>

#include <algorithm>
#include <cstdint>

namespace dftu_utils_test {

// UBSan needs a pipe to look at an object, so it reports good ones when no file
// can be opened. A case that leaves none is skipped there.
#ifdef DFTRACER_UTILS_TEST_UBSAN
inline constexpr bool NO_FILES_BLIND_UBSAN = true;
#else
inline constexpr bool NO_FILES_BLIND_UBSAN = false;
#endif

// No more than count() files can be open while this lives: `most`, or fewer
// when the process may not have so many.
class FewFiles {
   public:
    explicit FewFiles(rlim_t most = 256) {
        REQUIRE(::getrlimit(RLIMIT_NOFILE, &old_) == 0);
        rlimit low = old_;
        low.rlim_cur = std::min<rlim_t>(old_.rlim_max, most);
        REQUIRE(::setrlimit(RLIMIT_NOFILE, &low) == 0);
        count_ = static_cast<std::int64_t>(low.rlim_cur);
    }
    ~FewFiles() {
        for (const int fd : held_) ::close(fd);
        ::setrlimit(RLIMIT_NOFILE, &old_);
    }
    FewFiles(const FewFiles&) = delete;
    FewFiles& operator=(const FewFiles&) = delete;

    std::int64_t count() const { return count_; }
    // The files that can still be opened now.
    std::int64_t free_count() const {
        std::int64_t free = 0;
        for (std::int64_t fd = 0; fd < count_; ++fd)
            if (::fcntl(static_cast<int>(fd), F_GETFD) == -1) ++free;
        return free;
    }
    // Opens files until `left` more can be opened, and keeps them.
    void leave(std::int64_t left) {
        while (free_count() > left) {
            const int fd = ::open("/dev/null", O_RDONLY);
            REQUIRE(fd != -1);
            held_.push_back(fd);
        }
    }

   private:
    rlimit old_{};
    dftracer::utils::dstd::Vector<int> held_;
    std::int64_t count_ = 0;
};

}  // namespace dftu_utils_test

#endif

#endif  // DFTRACER_UTILS_TESTS_FEW_FILES_H
