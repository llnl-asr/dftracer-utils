// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_SPLIT_MERGE_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_SPLIT_MERGE_H

// A group aggregation done two ways: in one pass, and in two chunks whose
// second partial goes through its spill blob before the merge.

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>
#include <task_result.h>

#include <cstdint>

namespace dftracer::utils::dataframe::test_types {

/// All rows of `key` and `vals` accumulated in one state, finalized by `k`.
inline DataFrame accumulated_whole(dstd::Span<const AggSpec> specs,
                                   const Series& key,
                                   dstd::Span<const Series* const> vals) {
    auto full =
        dataframe::agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    dftu_utils_test::ok(dataframe::agg_accumulate(*full, key, vals));
    return dftu_utils_test::ok(dataframe::agg_finalize(*full, "k"));
}

/// Rows [0, split) and [split, end) accumulated into two states. The second
/// is rebuilt from its serialized blob, merged into the first, and the merge
/// is finalized by `k`.
inline DataFrame merged_across_blob(dstd::Span<const AggSpec> specs,
                                    const Series& key,
                                    dstd::Span<const Series* const> vals,
                                    std::int64_t split, std::int64_t end) {
    auto first =
        dataframe::agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    dftu_utils_test::ok(dataframe::agg_accumulate(*first, key, vals, 0, split));
    auto second =
        dataframe::agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    dftu_utils_test::ok(
        dataframe::agg_accumulate(*second, key, vals, split, end));
    auto rebuilt = dftu_utils_test::ok(dataframe::agg_deserialize(
        dftu_utils_test::ok(dataframe::agg_serialize(*second))));
    dftu_utils_test::ok(dataframe::agg_merge(*first, *rebuilt));
    return dftu_utils_test::ok(dataframe::agg_finalize(*first, "k"));
}

/// `c1` grouped by `k1` and `c2` grouped by `k2` into two states, merged.
inline AggStatePtr merged_partials(dstd::Span<const AggSpec> specs,
                                   const Series& k1, const Series& c1,
                                   const Series& k2, const Series& c2) {
    auto s1 =
        dataframe::agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    auto s2 =
        dataframe::agg_new(dstd::Vector<AggSpec>(specs.begin(), specs.end()));
    dstd::Vector<const Series*> v1{&c1}, v2{&c2};
    dftu_utils_test::ok(dataframe::agg_accumulate(*s1, k1, v1));
    dftu_utils_test::ok(dataframe::agg_accumulate(*s2, k2, v2));
    dftu_utils_test::ok(dataframe::agg_merge(*s1, *s2));
    return s1;
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_SPLIT_MERGE_H
