// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_NO_FILE_GROWTH_H
#define DFTRACER_UTILS_TESTS_NO_FILE_GROWTH_H

#include <signal.h>
#include <sys/resource.h>

#include <cstddef>

// Until it ends, a write past `bytes` of any file of the process fails with
// EFBIG, as one on a full disk fails with ENOSPC. Only for a fresh process.
struct NoFileGrowth {
    explicit NoFileGrowth(std::size_t bytes) {
        ::signal(SIGXFSZ, SIG_IGN);
        ::getrlimit(RLIMIT_FSIZE, &before_);
        rlimit limit = before_;
        limit.rlim_cur = static_cast<rlim_t>(bytes);
        ::setrlimit(RLIMIT_FSIZE, &limit);
    }
    ~NoFileGrowth() { ::setrlimit(RLIMIT_FSIZE, &before_); }
    NoFileGrowth(const NoFileGrowth&) = delete;
    NoFileGrowth& operator=(const NoFileGrowth&) = delete;

   private:
    rlimit before_{};
};

#endif  // DFTRACER_UTILS_TESTS_NO_FILE_GROWTH_H
