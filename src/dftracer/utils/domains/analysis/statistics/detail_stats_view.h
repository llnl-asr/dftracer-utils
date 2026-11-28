// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_DETAIL_STATS_VIEW_H
#define DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_DETAIL_STATS_VIEW_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/analysis/statistics/detailed_statistics.h>
#include <dftracer/utils/domains/analysis/statistics/view_source.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/views/view.h>

#include <cstddef>

namespace dftracer::utils::duql {
class Query;
}

namespace dftracer::utils::domains::analysis::statistics {

/// What a @ref DetailStatsView collection needs: the group-by dimensions, the
/// optional name/category event filters, and an optional query that prunes
/// chunks in the scan. Pointers are borrowed and must outlive the collect()
/// call.
struct DetailNeeds {
    const dstd::Vector<dstd::String>* group_by = nullptr;
    const dstd::Vector<dstd::String>* filter_names = nullptr;
    const dstd::Vector<dstd::String>* filter_categories = nullptr;
    const duql::Query* query = nullptr;  ///< chunk pruning; null = scan all
    std::size_t slot_count = 0;  ///< parallel scan width; 0 = a small default
};

/// A detailed-statistics view over one or more trace files: the per-group
/// duration/I/O distribution report expressed as a fold over a View's
/// index-pruned parallel scan. Holds a source, not a materialized result.
class DetailStatsView : public ViewSource<DetailStatsView> {
   public:
    /// Fold the scan into a @ref DetailedStatistics, honoring the group-by and
    /// name/category filters. chunks_scanned/chunks_skipped/events_scanned are
    /// filled from the scan stats.
    coro::CoroTask<dstd::Result<DetailedStatistics>> collect(
        const DetailNeeds& needs) const;
};

}  // namespace dftracer::utils::domains::analysis::statistics

#endif  // DFTRACER_UTILS_DOMAINS_ANALYSIS_STATISTICS_DETAIL_STATS_VIEW_H
