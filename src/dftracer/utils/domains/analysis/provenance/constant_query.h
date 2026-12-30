// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_ANALYSIS_PROVENANCE_CONSTANT_QUERY_H
#define DFTRACER_UTILS_DOMAINS_ANALYSIS_PROVENANCE_CONSTANT_QUERY_H

#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/duql/query.h>

namespace dftracer::utils::domains::analysis::provenance {

/// Parses a query text that is part of the code. A text that does not parse
/// is a bug of the caller and ends the process.
duql::Query constant_query(dstd::StringView text);

}  // namespace dftracer::utils::domains::analysis::provenance

#endif  // DFTRACER_UTILS_DOMAINS_ANALYSIS_PROVENANCE_CONSTANT_QUERY_H
