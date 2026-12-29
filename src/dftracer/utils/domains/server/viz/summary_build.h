// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_BUILD_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_BUILD_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/server/trace_index.h>
#include <dftracer/utils/domains/server/viz_summary.h>
#include <dftracer/utils/dstd/pair.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/views/view.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::domains::server {

// Return the trace's activity summary (the mipmap over the whole trace),
// building it on first use. Concurrent callers wait for the in-flight build.
coro::CoroTask<dstd::Result<const VizSummary*>> ensure_viz_summary(
    TraceIndex& index);

// The times between the runs that @p spans, each a begin and an end, merge
// into.
dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> gaps_between(
    dstd::Vector<dstd::Pair<std::uint64_t, std::uint64_t>> spans);

dstd::Result<duql::Query> parsed_query(dstd::StringView text);

// Collect the raw text of every event that @p v yields, over @p slots
// parallel folds, in no set order.
coro::CoroTask<dstd::Result<dstd::Vector<dstd::String>>> collect_records(
    const trace::views::View& v, std::size_t slots);

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_SUMMARY_BUILD_H
