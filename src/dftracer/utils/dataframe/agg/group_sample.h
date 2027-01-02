// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_AGG_GROUP_SAMPLE_H
#define DFTRACER_UTILS_DATAFRAME_AGG_GROUP_SAMPLE_H

#include <dftracer/utils/dataframe/internal/key_view.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/span.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dataframe {

// The groups that some rows of the keys show: all of them, those of one, two
// and three rows, and the rows of the largest.
struct GroupSample {
    std::int64_t rows = 0;
    std::size_t seen = 0;
    std::size_t once = 0;
    std::size_t twice = 0;
    std::size_t thrice = 0;
    std::uint64_t top = 0;
};

// From the rows of each group. A group of none does not count.
GroupSample sample_of(dstd::Span<const std::uint64_t> group_rows);

// Whether a KeyView reads the rows of `c` where they are.
bool reads_in_place(const Series& c);

// What sample_groups() takes for a row: at most four slots of a hash and a
// count.
inline constexpr std::size_t SAMPLE_ROW_BYTES =
    4 * (sizeof(std::uint64_t) + sizeof(std::uint32_t));

// The first `rows` rows of `keys`, whose null cells are one key with
// `null_safe` set.
dstd::Result<GroupSample> sample_groups(dstd::Span<const KeyView> keys,
                                        std::int64_t rows);

// The rows `at` of `keys`, each of a type with an order. Keys that are not read
// in place are gathered first.
dstd::Result<GroupSample> sample_groups(dstd::Span<const Series* const> keys,
                                        dstd::Span<const std::int64_t> at);

// A guess beside busy keys is raised by this much, as it is a low one.
inline constexpr double CLEARLY_MORE = 1.25;

// The groups of `rows` rows like those of `sample`. For the choice of a route,
// where a low guess costs only time.
std::size_t estimate_groups(const GroupSample& sample, std::int64_t rows);

// The same when busy keys can hide many of few rows, or with `is_most` the most
// that are likely. For a budget, which a low guess breaks.
std::size_t estimate_hidden_groups(const GroupSample& sample, std::int64_t rows,
                                   bool is_most);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_AGG_GROUP_SAMPLE_H
