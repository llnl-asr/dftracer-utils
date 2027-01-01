// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_LABEL_CACHE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_LABEL_CACHE_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>

#include <atomic>
#include <mutex>

namespace dftracer::utils::dataframe {

class LabelIndex;

/// Builds a value on its first use, once even when several threads use it at
/// the same time: the others wait. A build that gives an error does not count,
/// so the next use builds again.
class BuildOnce {
   public:
    /// Runs `build()`, a dstd::Result<void>, unless one succeeded before.
    template <class Build>
    dstd::Result<void> run(Build&& build) {
        if (is_built_.load(std::memory_order_acquire)) return {};
        const std::lock_guard<std::mutex> lock(mutex_);
        if (is_built_.load(std::memory_order_relaxed)) return {};
        dstd::Result<void> made = build();
        if (made) is_built_.store(true, std::memory_order_release);
        return made;
    }

   private:
    std::mutex mutex_;
    std::atomic<bool> is_built_{false};
};

/// The lookup structure of one set of row labels, built on the first lookup.
/// No one writes `index` once `once` built it.
struct LabelCache {
    BuildOnce once;
    dstd::SharedPtr<const LabelIndex> index;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_LABEL_CACHE_H
