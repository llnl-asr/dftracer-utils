// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_QUERY_KEYED_ROWS_H
#define DFTRACER_UTILS_DATAFRAME_QUERY_KEYED_ROWS_H

#include <dftracer/utils/dataframe/internal/value_ids.h>
#include <dftracer/utils/dataframe/lazy/hash_arena.h>
#include <dftracer/utils/dataframe/query/vectorize.h>
#include <dftracer/utils/dstd/hash/xxh3.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/pool.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe::query {

/// Makes `out` the key of row `r` over the FLAT columns `keys`. False when a
/// part has none.
inline dstd::Result<bool> set_row_key(dstd::String& out,
                                      dstd::Span<const Series* const> keys,
                                      std::int64_t r) {
    out.clear();
    for (const Series* const k : keys) {
        DFTRACER_UTILS_TRY(const bool has_key, try_append_cell_key(out, *k, r));
        if (!has_key) return false;
    }
    return true;
}

/// Rows by their key. The rows of key `id` are rows[starts[id]] to
/// rows[starts[id + 1]], ascending.
struct KeyedRows {
    dstd::SharedPtr<lazy_internal::HashArena> ids;
    RowVector starts;
    RowVector rows;

    /// The number of `key`, below 0 for one that no row has.
    std::int64_t id_of(dstd::StringView key) const {
        return ids->find(dstd::hash::xxh3_64(key), key);
    }
};

/// The first `n` rows of the FLAT columns `columns` by key, without the rows
/// that have none and those for which `is_kept(row)`, a Result<bool>, is
/// false.
template <class IsKept>
dstd::Result<KeyedRows> keyed_rows(dstd::Span<const Series* const> columns,
                                   std::size_t n, IsKept&& is_kept) {
    KeyedRows out;
    // The rows can outlive the query that made them.
    out.ids = dstd::make_shared<lazy_internal::HashArena>(memory::root_pool());
    lazy_internal::HashArena& keys = *out.ids;
    IdVector ids;
    DFTRACER_UTILS_TRY_VOID(ids.try_assign(n, -1));
    // The number of rows of each key, below their sum.
    DFTRACER_UTILS_TRY_VOID(out.starts.try_push_back(0));
    dstd::String key;
    for (std::size_t r = 0; r < n; ++r) {
        const auto row = static_cast<std::int64_t>(r);
        DFTRACER_UTILS_TRY(const bool has_key, set_row_key(key, columns, row));
        if (!has_key) continue;
        DFTRACER_UTILS_TRY(const bool kept, is_kept(row));
        if (!kept) continue;
        std::int32_t id = keys.insert(dstd::hash::xxh3_64(key), key);
        if (id == keys.REFUSED) return dstd::no_memory(key.size());
        if (id == keys.NEW) {
            id = static_cast<std::int32_t>(keys.size() - 1);
            DFTRACER_UTILS_TRY_VOID(out.starts.try_push_back(0));
        }
        ids[r] = id;
        ++out.starts[static_cast<std::size_t>(id) + 1];
    }
    for (std::size_t k = 1; k < out.starts.size(); ++k)
        out.starts[k] += out.starts[k - 1];
    DFTRACER_UTILS_TRY_VOID(
        out.rows.try_resize(static_cast<std::size_t>(out.starts[keys.size()])));
    // Each start moves over the rows of its key, to where the next one starts.
    for (std::size_t r = 0; r < n; ++r)
        if (ids[r] >= 0)
            out.rows[static_cast<std::size_t>(
                out.starts[static_cast<std::size_t>(ids[r])]++)] =
                static_cast<std::int64_t>(r);
    for (std::size_t k = keys.size(); k > 0; --k)
        out.starts[k] = out.starts[k - 1];
    out.starts[0] = 0;
    return out;
}

}  // namespace dftracer::utils::dataframe::query

#endif  // DFTRACER_UTILS_DATAFRAME_QUERY_KEYED_ROWS_H
