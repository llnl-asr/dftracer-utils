// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_READER_BUILT_INDEXER_H
#define DFTRACER_UTILS_TESTS_TRACE_READER_BUILT_INDEXER_H

#include <checkpoint_indexer_helpers.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/path.h>
#include <doctest/doctest.h>

#include <cstdint>

namespace built_indexer_helpers {

// An indexer for `gz_path` whose index is built.
inline auto built_indexer(dftracer::utils::dstd::PathView gz_path,
                          dftracer::utils::dstd::PathView index_path,
                          std::uint64_t checkpoint_size, bool force = false) {
    auto indexer = dftu_utils_test::create_indexer(gz_path, index_path,
                                                   checkpoint_size, force);
    REQUIRE(indexer != nullptr);
    dftu_utils_test::build_indexer(*indexer);
    return indexer;
}

}  // namespace built_indexer_helpers

#endif
