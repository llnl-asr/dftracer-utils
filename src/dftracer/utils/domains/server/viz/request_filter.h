// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_VIZ_REQUEST_FILTER_H
#define DFTRACER_UTILS_DOMAINS_SERVER_VIZ_REQUEST_FILTER_H

#include <dftracer/utils/domains/server/router.h>
#include <dftracer/utils/domains/server/viz/record_event.h>
#include <dftracer/utils/trace/views/view_definition.h>

namespace dftracer::utils::domains::server {

/// The query of a viz request: the time range and each lane, filter, `pid`,
/// `tid`, `cat` and `duql` of `params`. A value that makes no filter matches
/// nothing. A path schema's records carry their time in their own unit, so a
/// caller windows them with View::time_range, not with the range here.
trace::views::ViewDefinition build_viz_view(const QueryParams& params,
                                            double begin, double end,
                                            double min_dur,
                                            const TraceFields& fields);

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_VIZ_REQUEST_FILTER_H
