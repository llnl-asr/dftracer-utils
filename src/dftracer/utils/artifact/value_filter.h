// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_VALUE_FILTER_H
#define DFTRACER_UTILS_ARTIFACT_VALUE_FILTER_H

#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// The block of a filter of @p block_count blocks that holds the value of
/// @p hash.
inline std::uint32_t filter_block_of(std::uint64_t hash,
                                     std::uint32_t block_count) {
    return static_cast<std::uint32_t>(((hash >> 32) * block_count) >> 32);
}

/// Whether the filter block at @p block may hold the value of @p hash.
bool filter_block_has(const std::uint8_t* block, std::uint64_t hash);

/// Whether the checksum at the end of the filter row @p row is right.
bool is_whole_filter_row(dstd::ByteView row);

/// The filter of the distinct @p hashes, with 10 bits or more for each of them.
/// The block count is one of a few sizes, each at most 1.25 times the one
/// before, so that parts with a like number of values share it.
dstd::Vector<std::uint8_t> make_filter(dstd::Span<const std::uint64_t> hashes);

/// The distinct values of @p hashes, in the order of their first place.
dstd::Vector<std::uint64_t> distinct_hashes(
    dstd::Span<const std::uint64_t> hashes);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_VALUE_FILTER_H
