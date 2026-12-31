// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H
#define DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <doctest/doctest.h>
#if defined(_WIN32)
#include <dftracer/utils/dstd/os_windows.h>
#include <direct.h>
#else
#include <unix_process.h>
#endif

namespace dftu_utils_test {

/// The working directory of the process while it lives.
class WorkingDirectory {
   public:
    explicit WorkingDirectory(const dftracer::utils::dstd::Path& path)
        : before_(dftracer::utils::dstd::fs::current_path().value()) {
        REQUIRE(change_to(path) == 0);
    }
    WorkingDirectory(const WorkingDirectory&) = delete;
    WorkingDirectory& operator=(const WorkingDirectory&) = delete;
    ~WorkingDirectory() { CHECK(change_to(before_) == 0); }

   private:
    static int change_to(const dftracer::utils::dstd::Path& path) {
#if defined(_WIN32)
        return ::_wchdir(
            dftracer::utils::dstd::internal::WidePath(path.str()).c_str());
#else
        return ::chdir(path.c_str());
#endif
    }

    dftracer::utils::dstd::Path before_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H
