// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_FILE_FAULTS_H
#define DFTRACER_UTILS_TESTS_FILE_FAULTS_H

#include <dftracer/utils/dstd/file_probe.h>

#include <cstdint>

namespace dftu_utils_test {

using dftracer::utils::dstd::detail::FileCall;
using dftracer::utils::dstd::detail::FileFault;

#if DFTRACER_UTILS_TEST_PROBES
/// The fault of one call. The guard drops it when no call took it.
class PlannedFault {
   public:
    PlannedFault(FileCall call, FileFault fault, std::uint32_t skip = 0,
                 void (*before)() = nullptr)
        : call_(call) {
        dftracer::utils::dstd::detail::plan_file_fault(call, fault, skip,
                                                       before);
    }
    ~PlannedFault() { was_taken(); }
    PlannedFault(const PlannedFault&) = delete;
    PlannedFault& operator=(const PlannedFault&) = delete;

    /// Whether a call took the fault. No later call takes it.
    bool was_taken() {
        return dftracer::utils::dstd::detail::drop_file_fault(call_);
    }

   private:
    FileCall call_;
};

/// While one lives, one of three writes of File and fs is interrupted and one
/// is short.
class CutWrites {
   public:
    CutWrites() { dftracer::utils::dstd::detail::cut_writes(true); }
    ~CutWrites() { end(); }
    CutWrites(const CutWrites&) = delete;
    CutWrites& operator=(const CutWrites&) = delete;

    /// Ends the cuts and gives the number of short writes.
    std::uint32_t end() {
        return dftracer::utils::dstd::detail::cut_writes(false);
    }
};
#endif

}  // namespace dftu_utils_test

#endif  // DFTRACER_UTILS_TESTS_FILE_FAULTS_H
