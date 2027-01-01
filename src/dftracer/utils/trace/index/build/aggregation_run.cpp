// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_drain.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/index/tables.h>

namespace dftracer::utils::trace::index::build {

AggRun::AggRun(dstd::Path path,
               IndexBuildBatchConfig::AggFoldFactory agg_factory)
    : index_path(std::move(path)), factory(std::move(agg_factory)) {}

coro::CoroTask<dstd::Result<AggRun>> start_aggregation(
    dstd::PathView index_path,
    const trace::index::schemas::dft::agg::AggregationConfig& config) {
    auto target = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!target) co_return target.error();
    auto snapshot = target->snapshot();
    if (!snapshot) co_return snapshot.error();
    auto serving = trace::index::schemas::dft::agg::tier::serving_config(
        *snapshot, config);
    if (!serving) co_return serving.error();
    const auto stored =
        trace::index::schemas::dft::agg::tier::make_config(*serving);
    const auto written =
        co_await trace::index::schemas::dft::agg::tier::write_config(*target,
                                                                     stored);
    if (!written) co_return written.error();
    auto cfg =
        dstd::make_shared<trace::index::schemas::dft::agg::AggregationConfig>(
            std::move(*serving));
    auto factory = [cfg](dftracer::utils::dstd::StringIntern& build_intern) {
        return dstd::make_unique<
            trace::index::schemas::dft::agg::AggregationFold>(build_intern,
                                                              *cfg);
    };
    co_return AggRun(dstd::Path(index_path), std::move(factory));
}

coro::CoroTask<dstd::Result<void>> finish_aggregation(
    const AggRun& run, const IndexBuildBatchResult& batch) {
    auto target = trace::index::Index::open(
        trace::index::normalize_index_root(run.index_path));
    if (!target) co_return target.error();
    co_return co_await trace::index::schemas::dft::agg::merge_aggregation_folds(
        batch.agg_outputs, *target);
}

coro::CoroTask<dstd::Result<void>> clear_aggregation(
    dstd::PathView index_path) {
    DFTRACER_UTILS_LOG_INFO("Clearing the aggregation tier of {}",
                            index_path.str());
    auto target = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!target) co_return target.error();
    co_return co_await trace::index::schemas::dft::agg::tier::clear(*target);
}

coro::CoroTask<dstd::Result<void>> clear_aggregation_files(
    dstd::PathView index_path, dstd::Span<const dstd::Path> files) {
    DFTRACER_UTILS_LOG_INFO("Clearing the aggregation rows of {} files in {}",
                            files.size(), index_path.str());
    auto target = trace::index::Index::open(
        trace::index::normalize_index_root(index_path));
    if (!target) co_return target.error();
    dstd::Vector<dstd::String> logical;
    logical.reserve(files.size());
    for (const dstd::Path& file : files)
        logical.push_back(fileio::get_logical_path(file));
    dstd::Vector<dstd::StringView> views(logical.begin(), logical.end());
    co_return co_await trace::index::schemas::dft::agg::tier::clear_files(
        *target, views);
}

}  // namespace dftracer::utils::trace::index::build
