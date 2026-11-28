// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_INDEX_PRUNE_CANDIDATES_H
#define DFTRACER_UTILS_TESTS_TRACE_INDEX_PRUNE_CANDIDATES_H

#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <doctest/doctest.h>

#include <cstdint>

namespace prune_candidates {

// The chunks that survive pruning `trace` of the index at `index_path` with the
// duql text `query`.
inline dftracer::utils::dstd::Vector<std::uint64_t> of(
    dftracer::utils::dstd::CStringView index_path,
    dftracer::utils::dstd::CStringView trace,
    dftracer::utils::dstd::StringView query) {
    auto q = dftracer::utils::duql::Query::from_string(query);
    REQUIRE(q.has_value());
    const auto pruned = dftracer::utils::trace::index::plan::prune_file(
                            {dftracer::utils::dstd::String(index_path),
                             dftracer::utils::dstd::String(trace), &*q, nullptr,
                             dftracer::utils::dstd::nullopt})
                            .get();
    REQUIRE(pruned.has_value());
    return pruned->candidates;
}

}  // namespace prune_candidates

#endif
