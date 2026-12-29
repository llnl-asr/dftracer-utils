// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H
#define DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <doctest/doctest.h>
#include <unistd.h>

namespace dftu_utils_test {

/// The working directory of the process while it lives.
class WorkingDirectory {
   public:
    explicit WorkingDirectory(const dftracer::utils::dstd::Path& path)
        : before_(dftracer::utils::dstd::fs::current_path().value()) {
        REQUIRE(::chdir(path.c_str()) == 0);
    }
    WorkingDirectory(const WorkingDirectory&) = delete;
    WorkingDirectory& operator=(const WorkingDirectory&) = delete;
    ~WorkingDirectory() { CHECK(::chdir(before_.c_str()) == 0); }

   private:
    dftracer::utils::dstd::Path before_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_WORKING_DIRECTORY_H
