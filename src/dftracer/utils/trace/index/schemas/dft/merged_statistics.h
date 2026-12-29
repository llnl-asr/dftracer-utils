// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_MERGED_STATISTICS_H
#define DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_MERGED_STATISTICS_H

#include <dftracer/utils/trace/index/schemas/dft/statistics.h>
#include <dftracer/utils/trace/index/tables.h>

namespace dftracer::utils::trace::index::schemas::dft {

/// Adds the count granules of `path` ("cat", "name" or "pid_tid") of the
/// `counts` kind into `into`. The caller checks that the extension is current.
/// False when they do not cover the `events` data events of the file, as a
/// chunk has no counts or damaged ones. `into` is then only a part.
dstd::Result<bool> add_path_counts(const Snapshot& snapshot,
                                   const FileRef& file, dstd::StringView path,
                                   std::uint64_t events,
                                   dstd::StringViewMap<std::uint64_t>& into);

/// The file's chunk statistics merged, with the category, name and pid:tid
/// counts of the `counts` kind. A count map is empty when the index does not
/// have the counts of every chunk. Nullopt when the file has no statistics.
dstd::Result<dstd::Optional<MergedStatisticsResult>> merged_statistics(
    const Snapshot& snapshot, const FileRef& file);

}  // namespace dftracer::utils::trace::index::schemas::dft

#endif  // DFTRACER_UTILS_TRACE_INDEX_SCHEMAS_DFT_MERGED_STATISTICS_H
