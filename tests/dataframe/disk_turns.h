// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H

#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/ops/group_by.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/settings.h>

#include <cstdint>

namespace dftracer::utils::dataframe::test_types {

// Allows one disk run between two folds in memory: a run in every refused room
// of a cap sweep wrote over 100 GB.
class DiskTurns {
   public:
    // Runs `op(disk)`, where `disk` says whether a refusal may go to disk.
    template <class Op>
    dstd::Result<DataFrame> run(Op&& op) {
        const std::uint64_t before = ops::group_columns_runs();
        dstd::Result<DataFrame> result = op(takes_disk());
        if (ops::group_columns_runs() != before)
            has_run_ = true;
        else if (result)
            has_run_ = false;
        return result;
    }

   private:
    bool takes_disk() const {
        // The system heap of the sanitizer builds lets a disk run start in
        // rooms where it needs minutes.
        if (memory::detail::active_backend() == memory::Backend::System)
            return false;
        return !has_run_;
    }

    bool has_run_ = false;
};

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_DISK_TURNS_H
