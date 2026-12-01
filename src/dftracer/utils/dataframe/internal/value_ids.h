// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H

#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::dataframe {

/// The rows of a FLAT column, or of a SELECTION with no bitmap of its own
/// over a FLAT column: row `r` is `base` row `idx[r]` (a negative index is a
/// null row), or row `r` when `idx` is null. `base` is null for any other
/// column.
struct FlatRows {
    const dftu_series* base = nullptr;
    const std::int64_t* idx = nullptr;
};

FlatRows flat_rows(const dftu_series& h);

/// Distinct-value ids of a column: `ids[i]` is the id of row `i`, assigned in
/// first-seen row order, and `first[id]` is the first row holding it.
struct ValueIds {
    dstd::Vector<std::int32_t> ids;
    dstd::Vector<std::int64_t> first;
    /// The id of the null rows, -1 when there are none.
    std::int32_t null_id = -1;
};

/// Fills `out` for a column in any layout, comparing rows as the dedupe keys
/// of append_cell do: a null is one value, byte-domain values compare by their
/// bytes, Bool by its bit, other fixed-width values by their raw bytes.
/// Returns false, leaving `out` untouched, for a type with no per-row value.
bool value_ids(const dftu_series& v, ValueIds& out);

/// Ids of the pairs (`comb[i]`, `next[i]`) in first-seen order, replacing
/// `comb`; on entry `first` holds the first row of each id of `comb`, on
/// return the first row of each pair.
void combine_value_ids(dstd::Vector<std::int32_t>& comb,
                       dstd::Span<const std::int32_t> next,
                       dstd::Vector<std::int64_t>& first);

/// The first row of each id of `gid` (ids below `groups`) that occurs, in
/// ascending order: the groups in first-seen order.
dstd::Vector<std::int64_t> first_rows_of_ids(dstd::Span<const std::int32_t> gid,
                                             std::size_t groups);

/// Each of the `n` rows' group over the key columns `keys` into `gid`: rows
/// whose keys are equal as value_ids compares them share an id. Ids lie
/// below `groups` but need not be dense. When they are dense and
/// `first_seen` is given, it gets the first row of each id, as
/// first_rows_of_ids gives it; else it is left empty. False for a column with
/// no per-row value, and with `raw_only_selection` also for a SELECTION key
/// that only the row-by-row ids would take.
bool key_group_ids(dstd::Span<const dftu_series* const> keys, std::int64_t n,
                   dstd::Vector<std::int32_t>& gid, std::size_t& groups,
                   dstd::Vector<std::int64_t>* first_seen = nullptr,
                   bool raw_only_selection = false);

/// Folds key column number `c` of `n` rows into the composite ids `comb` and
/// their first rows `first`. Returns true once every row has its own id, when
/// the remaining columns cannot tell rows apart.
bool add_value_ids_column(const dftu_series& col, std::size_t c, std::int64_t n,
                          dstd::Vector<std::int32_t>& comb,
                          dstd::Vector<std::int64_t>& first);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_VALUE_IDS_H
