// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_HANDLERS_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_HANDLERS_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/domains/server/http_request.h>
#include <dftracer/utils/domains/server/http_response.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

namespace dftracer::utils::domains::server {

class QueryParams;
class TraceIndex;
struct TraceFields;

// Client viewport width (px) bounds, shared by the events and density endpoints
// to size the ~1px sub-pixel fold cutoff.
static constexpr int DEFAULT_VIEWPORT_WIDTH = 1920;
static constexpr int MIN_VIEWPORT_WIDTH = 320;
static constexpr int MAX_VIEWPORT_WIDTH = 8192;

using VizHandler = coro::CoroTask<HttpResponse>(const HttpRequest&,
                                                const QueryParams&,
                                                TraceIndex&);
VizHandler handle_viz_events, handle_viz_stats, handle_viz_calltree,
    handle_viz_histogram, handle_viz_density, handle_viz_counters,
    handle_viz_proctree, handle_viz_layers, handle_viz_columns,
    handle_prov_graph, handle_viz_breaks, handle_viz_untimed;

// Shared across the events and density endpoints: the summary is unfiltered, so
// any server-side predicate forces a live scan (pid/tid select whole lanes and
// stay eligible); append_app_spans injects the summary's cached app spans.
bool viz_summary_eligible(const QueryParams& params, const TraceFields& fields);
coro::CoroTask<dstd::Result<void>> append_app_spans(
    dstd::Vector<dstd::String>& out, TraceIndex& index, double begin,
    double end, const QueryParams& params, const TraceFields& fields);

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_HANDLERS_H
