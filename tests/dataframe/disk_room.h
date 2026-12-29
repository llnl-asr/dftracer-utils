// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_DISK_ROOM_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_DISK_ROOM_H

// A disk that fills up and a spill directory of a test's own. For builds with
// DFTRACER_UTILS_TEST_PROBES.

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <disk_room.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <testing_utilities.h>

namespace dftu_utils_test {

struct SpillDir {
    dftracer::utils::dstd::TempDir dir;
    ScopedEnv var;
    SpillDir()
        : dir(make_temp_dir("dftu_full_disk_",
                            dftracer::utils::dstd::fs::temp_directory())),
          var(dftracer::utils::common::constants::SPILL_DIR_ENV, dir.path()) {}
    SpillDir(const SpillDir&) = delete;
    SpillDir& operator=(const SpillDir&) = delete;
};

inline void check_full(const dftracer::utils::dstd::Error& error,
                       const SpillDir& dir) {
    const dftracer::utils::dstd::String text(error.message());
    INFO("error " << dftracer::utils::dstd::StringView(text));
    CHECK(error.is(dftracer::utils::dstd::Condition::NoSpace));
    CHECK(text.find("No space left on device") !=
          dftracer::utils::dstd::String::npos);
    CHECK(text.find(dir.dir.path().str()) !=
          dftracer::utils::dstd::String::npos);
    CHECK(text.find(dftracer::utils::common::constants::SPILL_DIR_ENV) !=
          dftracer::utils::dstd::String::npos);
}

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_DISK_ROOM_H
