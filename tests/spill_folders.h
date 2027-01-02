// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_SPILL_FOLDERS_H
#define DFTRACER_UTILS_TESTS_SPILL_FOLDERS_H

// Two spill folders that fill up when a test says so. For builds with
// DFTRACER_UTILS_TEST_PROBES.

#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/spill_dir_internal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/function.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/temp_dir.h>
#include <doctest/doctest.h>
#include <scoped_env.h>
#include <testing_utilities.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>

namespace dftu_utils_test {

class SpillFolders {
   public:
    // One folder. A file in it takes `room` bytes, and a write past them fails
    // with `error`, both when they are not negative.
    struct Folder {
        dftracer::utils::dstd::Path path;
        std::uint64_t disk = 0;
        std::atomic<std::int64_t> room{-1};
        std::atomic<int> error{ENOSPC};
        std::atomic<std::int64_t> free{std::int64_t{1} << 40};
        std::atomic<int> writes{0};
        std::atomic<int> refused{0};
        // The errno of each call of a kind, or 0, and how many there were.
        std::atomic<int> create_error{0};
        std::atomic<int> cut_error{0};
        std::atomic<int> close_error{0};
        std::atomic<int> map_error{0};
        std::atomic<int> creates{0};
        std::atomic<int> closes{0};
    };

    SpillFolders()
        : SpillFolders(dftracer::utils::dstd::fs::temp_directory()) {}
    explicit SpillFolders(dftracer::utils::dstd::PathView parent)
        : dir_(make_temp_dir("dftu_folders_", parent)),
          var_(dftracer::utils::common::constants::SPILL_DIR_ENV,
               dftracer::utils::dstd::fmt<"{}:{}">((dir_.path() / "a").str(),
                                                   (dir_.path() / "b").str())) {
        first.path = dir_.path() / "a";
        second.path = dir_.path() / "b";
        first.disk = 1;
        second.disk = 2;
        REQUIRE(self_ == nullptr);
        self_ = this;
        dftracer::utils::common::detail::g_spill_fakes.store(&FAKES);
    }
    ~SpillFolders() {
        dftracer::utils::common::detail::g_spill_fakes.store(nullptr);
        self_ = nullptr;
    }
    SpillFolders(const SpillFolders&) = delete;
    SpillFolders& operator=(const SpillFolders&) = delete;

    Folder first;
    Folder second;
    // Runs when a file is made, before its first write.
    dftracer::utils::dstd::Function<void()> on_create;

   private:
    static Folder& of(dftracer::utils::dstd::PathView dir) {
        return dir.str() == self_->first.path.str() ? self_->first
                                                    : self_->second;
    }
    static std::int64_t free_of(dftracer::utils::dstd::PathView dir) {
        return of(dir).free.load();
    }
    static std::uint64_t disk_of(dftracer::utils::dstd::PathView dir) {
        return of(dir).disk;
    }
    static int write_of(dftracer::utils::dstd::PathView dir,
                        std::uint64_t end) {
        Folder& folder = of(dir);
        ++folder.writes;
        const std::int64_t room = folder.room.load();
        if (room < 0 || end <= static_cast<std::uint64_t>(room)) return 0;
        ++folder.refused;
        return folder.error.load();
    }

    static int step_of(dftracer::utils::common::detail::SpillStep step,
                       dftracer::utils::dstd::PathView dir) {
        using Step = dftracer::utils::common::detail::SpillStep;
        Folder& folder = of(dir);
        switch (step) {
            case Step::Create:
                ++folder.creates;
                if (self_->on_create) self_->on_create();
                return folder.create_error.load();
            case Step::Cut:
                return folder.cut_error.load();
            case Step::Close:
                ++folder.closes;
                return folder.close_error.load();
            case Step::Map:
                return folder.map_error.load();
        }
        return 0;
    }

    static constexpr dftracer::utils::common::detail::SpillFakes FAKES{
        &free_of, &disk_of, &write_of, &step_of};
    static inline SpillFolders* self_ = nullptr;

    dftracer::utils::dstd::TempDir dir_;
    ScopedEnv var_;
};

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_SPILL_FOLDERS_H
