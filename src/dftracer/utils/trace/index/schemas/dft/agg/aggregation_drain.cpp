// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_drain.h>

#include <algorithm>

namespace dftracer::utils::trace::index::schemas::dft::agg {

coro::CoroTask<dstd::Result<void>> merge_aggregation_folds(
    dstd::Span<const AggFoldOutput> outputs, const trace::index::Index& index) {
    std::uint64_t min_bucket = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t max_bucket = 0;
    for (const auto& out : outputs) {
        min_bucket = std::min(min_bucket, out.min_time_bucket);
        max_bucket = std::max(max_bucket, out.max_time_bucket);
    }

    // min == UINT64_MAX is the only "no events seen" sentinel. A real bucket
    // range can be [0, 0] (relative time, first bucket).
    if (min_bucket == std::numeric_limits<std::uint64_t>::max() ||
        min_bucket > max_bucket)
        co_return dstd::Result<void>{};
    auto snapshot = index.snapshot();
    if (!snapshot) co_return snapshot.error();
    auto stored = tier::read_time_bounds(*snapshot);
    if (!stored) co_return stored.error();
    if (*stored) {
        min_bucket = std::min(min_bucket, (*stored)->min_bucket);
        max_bucket = std::max(max_bucket, (*stored)->max_bucket);
    }
    const tier::TimeBounds bounds{min_bucket, max_bucket};
    co_return co_await tier::write_time_bounds(index, bounds);
}

}  // namespace dftracer::utils::trace::index::schemas::dft::agg
