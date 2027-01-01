// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H

#include <dftracer/utils/dataframe/internal/buffers.h>
#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/parallel.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

// Shared radix-partitioned dedup helpers for the EAGER batch ops, mirroring
// the pattern already proven in the lazy cursors (lazyframe.cpp
// UniqueCursor/IsDupCursor): partition rows by key hash into disjoint
// buckets, each probed by exactly one worker with its own table (no locks),
// then combine. Header-only so eager ops in batch_ops.cpp/select.cpp
// can call it without a new translation unit.
namespace dftracer::utils::dataframe {

/// Fan-out width for the partitioned dedup below.
constexpr std::size_t RADIX_DEDUP_PARTITIONS = 32;

/// Below this row count, the partition/fan-out bookkeeping costs more than the
/// serial hash-set/map it would replace.
constexpr std::int64_t RADIX_DEDUP_MIN_ROWS = 1 << 14;

/// Turns `counts`, how many rows each of `chunks` chunks has for each of
/// `buckets` buckets (chunk by chunk), into the place of each chunk's first row
/// in each bucket: bucket by bucket, and in chunk order within one. Gives the
/// start of each bucket, and the end of the last.
inline dstd::Vector<std::size_t> bucket_starts(dstd::Span<std::size_t> counts,
                                               std::size_t chunks,
                                               std::size_t buckets) {
    dstd::Vector<std::size_t> start(buckets + 1, 0);
    std::size_t total = 0;
    for (std::size_t k = 0; k < buckets; ++k) {
        for (std::size_t c = 0; c < chunks; ++c)
            total += std::exchange(counts[c * buckets + k], total);
        start[k + 1] = total;
    }
    return start;
}

/// The rows of each part, ascending, in one list of `Row`, an integer type.
template <class Row>
struct PartRowsOf {
    /// What a row in no part has.
    static constexpr std::uint16_t NONE =
        std::numeric_limits<std::uint16_t>::max();

    dstd::Span<const Row> of(std::size_t part) const {
        return {rows.data() + starts[part], starts[part + 1] - starts[part]};
    }

    Scratch<Row> rows;
    dstd::Vector<std::size_t> starts;
};
using PartRows = PartRowsOf<std::int64_t>;

/// Puts each row of [0, n) in the part that `part_of(row)` gives, of `parts`.
/// `Row` must hold `n`.
template <class Row = std::int64_t, class PartOf>
dstd::Result<PartRowsOf<Row>> rows_by_part(std::int64_t n, std::size_t parts,
                                           PartOf&& part_of) {
    const auto rows = static_cast<std::size_t>(n);
    DFTRACER_UTILS_TRY(auto part, Scratch<std::uint16_t>::try_make(rows));
    dstd::Vector<std::size_t> place(parts, 0);
    for (std::size_t j = 0; j < rows; ++j) {
        part[j] =
            static_cast<std::uint16_t>(part_of(static_cast<std::int64_t>(j)));
        if (part[j] != PartRows::NONE) ++place[part[j]];
    }
    PartRowsOf<Row> out;
    out.starts = bucket_starts(place, 1, parts);
    DFTRACER_UTILS_TRY(out.rows, Scratch<Row>::try_make(out.starts.back()));
    for (std::size_t j = 0; j < rows; ++j)
        if (part[j] != PartRows::NONE)
            out.rows[place[part[j]]++] = static_cast<Row>(j);
    return out;
}

/// Partitions positions [0, m) by hash(key_of(j)) into
/// `RADIX_DEDUP_PARTITIONS` disjoint buckets and calls `per_bucket(positions)`
/// for each, one worker per bucket. OutOfMemory when the lists of the rows have
/// no room.
template <class Key, class KeyOf, class PerBucket>
dstd::Result<void> radix_for_each_bucket(std::int64_t m, KeyOf&& key_of,
                                         PerBucket&& per_bucket) {
    constexpr std::size_t P = RADIX_DEDUP_PARTITIONS;
    dstd::Hash<Key> hasher;
    // The table of a bucket reads the low bits.
    DFTRACER_UTILS_TRY(
        const PartRows buckets, rows_by_part(m, P, [&](std::int64_t j) {
            return hasher(key_of(j)) >> (64 - std::countr_zero(P));
        }));
    parallel_for(static_cast<std::int64_t>(P), 1,
                 [&](std::int64_t pb, std::int64_t pe) {
                     for (std::int64_t k = pb; k < pe; ++k)
                         per_bucket(buckets.of(static_cast<std::size_t>(k)));
                 });
    return {};
}

/// The occurrence count of the key of each position in [0, m), a table for each
/// bucket. One table below the fan-out threshold.
template <class Key, class KeyOf>
dstd::Result<Scratch<std::int64_t>> radix_counts_by(std::int64_t m,
                                                    KeyOf&& key_of) {
    // Filled first, as the buckets write its rows in no order, and threads that
    // touch new pages at random wait for each other.
    DFTRACER_UTILS_TRY(auto counts, Scratch<std::int64_t>::try_make(
                                        static_cast<std::size_t>(m), 0));
    TaskRefusals refused;
    // Holds the id of each key, then its count. `position(k)` is position k of
    // the `count` ones to count.
    const auto count_keys = [&](std::size_t count, auto position) {
        KeyTable<Key> known;
        dstd::RawBuffer<std::int64_t> seen;
        if (refused.is_set()) return;
        for (std::size_t k = 0; k < count; ++k) {
            const std::int64_t j = position(k);
            const auto next = static_cast<std::int32_t>(seen.size());
            std::int32_t id = known.try_find_or_add(key_of(j), next);
            if (id < 0) {
                if (id == known.REFUSED) refused.keep(known.refusal());
                if (id == known.REFUSED || !refused.push(seen, std::int64_t{0}))
                    return;
                id = next;
            }
            ++seen[static_cast<std::size_t>(id)];
            counts[static_cast<std::size_t>(j)] = id;
        }
        for (std::size_t k = 0; k < count; ++k) {
            std::int64_t& c = counts[static_cast<std::size_t>(position(k))];
            c = seen[static_cast<std::size_t>(c)];
        }
    };
    if (!parallel_backend_installed() || m < RADIX_DEDUP_MIN_ROWS)
        count_keys(static_cast<std::size_t>(m),
                   [](std::size_t k) { return static_cast<std::int64_t>(k); });
    else
        DFTRACER_UTILS_TRY_VOID(radix_for_each_bucket<Key>(
            m, key_of, [&](dstd::Span<const std::int64_t> bucket) {
                count_keys(bucket.size(),
                           [&](std::size_t k) { return bucket[k]; });
            }));
    DFTRACER_UTILS_TRY_VOID(refused.result());
    return counts;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_RADIX_DEDUP_H
