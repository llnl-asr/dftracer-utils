// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_BUILD_AGGREGATION_RUN_H
#define DFTRACER_UTILS_TRACE_INDEX_BUILD_AGGREGATION_RUN_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>

#include <utility>

namespace dftracer::utils::trace::index::build {

// The arguments of each function here must outlive its task.

/// Give `factory` to IndexBuildBatchConfig::agg_fold_factory, then call
/// finish_aggregation with the build's result.
struct AggRun {
    AggRun(dstd::Path path, IndexBuildBatchConfig::AggFoldFactory agg_factory);

    dstd::Path index_path;
    IndexBuildBatchConfig::AggFoldFactory factory;
};

/// An error when the index cannot be opened or its aggregation config cannot
/// be written.
coro::CoroTask<dstd::Result<AggRun>> start_aggregation(
    dstd::PathView index_path,
    const trace::index::schemas::dft::agg::AggregationConfig& config);

coro::CoroTask<dstd::Result<void>> finish_aggregation(
    const AggRun& run, const IndexBuildBatchResult& batch);

/// Removes the tier of the index at @p index_path, so the next build does not
/// merge onto rows of other settings.
coro::CoroTask<dstd::Result<void>> clear_aggregation(dstd::PathView index_path);

/// Removes the aggregation rows of @p files, trace paths of the index at
/// @p index_path, and no other file's rows or the index-wide records. A
/// forced build of some files uses it, so a trace folder that shares the
/// index keeps its tier.
coro::CoroTask<dstd::Result<void>> clear_aggregation_files(
    dstd::PathView index_path, dstd::Span<const dstd::Path> files);

}  // namespace dftracer::utils::trace::index::build

#endif  // DFTRACER_UTILS_TRACE_INDEX_BUILD_AGGREGATION_RUN_H
