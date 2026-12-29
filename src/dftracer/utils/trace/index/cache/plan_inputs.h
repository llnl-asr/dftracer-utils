// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_CACHE_PLAN_INPUTS_H
#define DFTRACER_UTILS_TRACE_INDEX_CACHE_PLAN_INPUTS_H

// How a cache signature reads the inputs of a view plan. Internal to the
// cache stores; not installed.

#include <dftracer/utils/dstd/map.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>

#include <algorithm>
#include <functional>
#include <type_traits>

namespace dftracer::utils::trace::index::cache {

/// The files of a view plan in path order, so a signature does not depend on
/// the order the files were given. The pointers borrow @p plan.
template <class Plan>
auto files_by_path(const Plan& plan) {
    using File = std::decay_t<decltype(plan.files.front())>;
    dstd::Vector<const File*> files;
    files.reserve(plan.files.size());
    for (const auto& f : plan.files) files.push_back(&f);
    std::sort(files.begin(), files.end(),
              [](auto* a, auto* b) { return a->file_path < b->file_path; });
    return files;
}

/// Index snapshots opened once per index root.
class PlanSnapshots {
   public:
    /// The snapshot of the index that holds @p file; null when the file has no
    /// index path. An error when the index is there and cannot be opened, which
    /// says nothing about the file. Valid while this object lives.
    template <class File>
    dstd::Result<const trace::index::Snapshot*> open(const File& file) {
        if (file.index_path.empty()) return nullptr;
        auto it = snaps_.find(file.index_path);
        if (it == snaps_.end())
            it =
                snaps_
                    .emplace(file.index_path,
                             trace::index::plan::open_snapshot(file.index_path))
                    .first;
        if (!it->second.has_value()) return it->second.error();
        return &*it->second;
    }

   private:
    dstd::Map<dstd::Path, dstd::Result<trace::index::Snapshot>> snaps_;
};

}  // namespace dftracer::utils::trace::index::cache

#endif  // DFTRACER_UTILS_TRACE_INDEX_CACHE_PLAN_INPUTS_H
