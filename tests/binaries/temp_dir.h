// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_BINARIES_TEMP_DIR_H
#define DFTRACER_UTILS_TESTS_BINARIES_TEMP_DIR_H

#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <doctest/doctest.h>
#include <testing_utilities.h>

namespace dftu_utils_test {

/// A fresh folder for one test case, removed with the object.
class TempDir {
   public:
    explicit TempDir(dftracer::utils::dstd::StringView tag)
        : path_(make_unique_test_path(tag)) {
        REQUIRE(
            dftracer::utils::dstd::fs::create_directories(path_).has_value());
    }
    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
    ~TempDir() { dftracer::utils::dstd::fs::remove_all(path_).discard(); }

    const dftracer::utils::dstd::Path& path() const { return path_; }
    /// `name` resolved inside the folder.
    dftracer::utils::dstd::String file(
        dftracer::utils::dstd::StringView name) const {
        return dftracer::utils::dstd::String((path_ / name).str());
    }

   private:
    dftracer::utils::dstd::Path path_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_BINARIES_TEMP_DIR_H
