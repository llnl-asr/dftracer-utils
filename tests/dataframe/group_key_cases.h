// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_KEY_CASES_H
#define DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_KEY_CASES_H

// Group-by steps the key type tests share: count rows by a key column of
// another type, merge two partial states, and round-trip a state through its
// spill blob.

#include <dftracer/utils/dataframe/agg.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>
#include <span_list.h>
#include <task_result.h>

#include <cstdint>
#include <cstring>
#include <initializer_list>

namespace dftracer::utils::dataframe::test_types {

inline Series ones_column(std::int64_t rows) {
    const dstd::Vector<std::int64_t> ones(static_cast<std::size_t>(rows), 1);
    return Series::flat_i64(ones.data(), rows);
}

/// Groups `keys` through the C ABI, counting rows, and checks that the groups
/// hold `counts` rows in first-seen order.
inline void check_abi_group_counts(const Series& keys,
                                   std::initializer_list<std::int64_t> counts) {
    REQUIRE(keys.valid());
    const Series values = ones_column(keys.length());
    REQUIRE(values.valid());

    dftu_series* out_keys = nullptr;
    dftu_series* out_values[5] = {};
    std::int32_t n =
        dftu_series_group_by(keys.handle(), values.handle(), DFTU_REDUCE_COUNT,
                             &out_keys, out_values, 5);
    REQUIRE(n == 1);
    REQUIRE(out_keys != nullptr);
    REQUIRE(dftu_series_length(out_keys) ==
            static_cast<std::int64_t>(counts.size()));
    Series got{out_values[0]};
    REQUIRE(got.valid());
    REQUIRE(got.length() == static_cast<std::int64_t>(counts.size()));
    const std::int64_t* c = got.data<std::int64_t>();
    REQUIRE(c != nullptr);
    std::size_t i = 0;
    for (const std::int64_t want : counts) {
        CAPTURE(i);
        CHECK(c[i++] == want);
    }
    dftu_series_free(out_keys);
}

/// `keys` counted by `DataFrame::group_by`; the result has `groups` rows.
inline DataFrame count_by_key(const Series& keys, std::int64_t groups) {
    DataFrame df;
    df.names = dstd::make_shared_strings({"k", "v"});
    df.columns.push_back(keys.share());
    df.columns.push_back(ones_column(keys.length()));
    DataFrame grouped = dftu_utils_test::ok(df.group_by(
        "k",
        dftu_utils_test::span_of<GroupAgg>({GroupAgg{Agg::Count, "v", "n"}})));
    REQUIRE(grouped.num_rows() == groups);
    return grouped;
}

/// A count state over `keys` alone, one row counted per key.
inline AggStatePtr count_state(const Series& keys) {
    const Series values = ones_column(keys.length());
    AggStatePtr st = dataframe::agg_new({AggSpec{AggOp::Count, -1, "n"}});
    dftu_utils_test::ok(
        dataframe::agg_accumulate(*st, dstd::Vector<const Series*>{&keys},
                                  dstd::Vector<const Series*>{&values}));
    return st;
}

/// `k1` and `k2` counted into two states that are merged; the merge has
/// `groups` groups.
inline AggStatePtr merged_count_state(const Series& k1, const Series& k2,
                                      std::int64_t groups) {
    AggStatePtr st1 = count_state(k1);
    AggStatePtr st2 = count_state(k2);
    dftu_utils_test::ok(dataframe::agg_merge(*st1, *st2));
    REQUIRE(dataframe::agg_group_count(*st1) == groups);
    return st1;
}

/// `state` written to its spill blob and read back; the copy has `groups`
/// groups.
inline AggStatePtr spill_round_trip(const AggState& state,
                                    std::int64_t groups) {
    const dstd::String blob =
        dftu_utils_test::ok(dataframe::agg_serialize(state));
    AggStatePtr back = dftu_utils_test::ok(dataframe::agg_deserialize(blob));
    REQUIRE(dataframe::agg_group_count(*back) == groups);
    return back;
}

/// The key column `k` and the counts `n` of `state`, finalized.
inline DataFrame finalized_counts(const AggState& state, std::int64_t groups) {
    DataFrame out = dftu_utils_test::ok(dataframe::agg_finalize(state, "k"));
    REQUIRE(out.num_rows() == groups);
    return out;
}

/// `keys` counted by `DataFrame::group_by` into `groups` groups; the key
/// column `k` of the result has type `type`.
inline DataFrame count_by_key_of_type(const Series& keys, std::int64_t groups,
                                      TypeId type) {
    DataFrame grouped = count_by_key(keys, groups);
    REQUIRE(grouped.column("k").type() == type);
    return grouped;
}

/// @ref merged_count_state of `k1` and `k2`, round-tripped through its spill
/// blob and finalized; the key column `k` has type `type`.
inline DataFrame merged_spilled_counts(const Series& k1, const Series& k2,
                                       std::int64_t groups, TypeId type) {
    AggStatePtr merged = merged_count_state(k1, k2, groups);
    AggStatePtr back = spill_round_trip(*merged, groups);
    DataFrame out = finalized_counts(*back, groups);
    CHECK(out.column("k").type() == type);
    return out;
}

template <class Key>
struct KeyCount {
    Key key;
    std::int64_t count;
};

/// Checks that row `r` of `out`, whose key is `decode(r)`, holds the count
/// that `expected` lists for that key, and fails on a key it does not list.
template <class Key, class Decode>
void check_group_counts(const DataFrame& out, dstd::StringView what,
                        Decode decode,
                        std::initializer_list<KeyCount<Key>> expected) {
    const std::int64_t* n = out.column("n").data<std::int64_t>();
    REQUIRE(n != nullptr);
    CAPTURE(what);
    for (std::int64_t r = 0; r < out.num_rows(); ++r) {
        CAPTURE(r);
        const Key key = decode(r);
        CAPTURE(key);
        bool known = false;
        for (const KeyCount<Key>& e : expected) {
            if (!(e.key == key)) continue;
            known = true;
            CHECK(n[r] == e.count);
        }
        if (!known) FAIL("unexpected " << what << " group key: " << key);
    }
}

/// Checks that row `g` of `out` counts the one string key that group `g` of
/// `state` holds, with the counts that `expected` lists for each key.
inline void check_state_key_counts(
    const DataFrame& out, const AggState& state, dstd::StringView what,
    std::initializer_list<KeyCount<dstd::String>> expected) {
    check_group_counts<dstd::String>(
        out, what,
        [&](std::int64_t g) {
            const dstd::Vector<dstd::String> key =
                dataframe::agg_group_key(state, g);
            REQUIRE(key.size() == 1);
            return key[0];
        },
        expected);
}

/// Checks the string-like key column `k` of `out`: row `r` holds the count
/// that `expected` lists for its key.
inline void check_text_group_counts(
    const DataFrame& out, dstd::StringView what,
    std::initializer_list<KeyCount<dstd::String>> expected) {
    const Series keys = out.column("k");
    check_group_counts<dstd::String>(
        out, what,
        [&](std::int64_t r) { return dstd::String(keys.string_at(r)); },
        expected);
}

/// Checks the Decimal key column `k` of `out`, whose cells are `width` bytes
/// wide: its precision and scale, then the count of each key by the low 8
/// bytes of its cell.
inline void check_decimal_group_counts(
    const DataFrame& out, dstd::StringView what, std::int64_t width,
    std::int32_t precision, std::int32_t scale,
    std::initializer_list<KeyCount<std::int64_t>> expected) {
    const Series keys = out.column("k");
    const DataType dt = keys.data_type();
    CHECK(dt.decimal_precision() == precision);
    CHECK(dt.decimal_scale() == scale);
    const std::uint8_t* d = keys.data<std::uint8_t>();
    REQUIRE(d != nullptr);
    check_group_counts<std::int64_t>(
        out, what,
        [&](std::int64_t r) {
            std::int64_t v;
            std::memcpy(&v, d + r * width, 8);
            return v;
        },
        expected);
}

}  // namespace dftracer::utils::dataframe::test_types

#endif  // DFTRACER_UTILS_TESTS_DATAFRAME_GROUP_KEY_CASES_H
