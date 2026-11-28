// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INDEX_STORE_INTERNAL_STATISTICS_CODEC_H
#define DFTRACER_UTILS_TRACE_INDEX_STORE_INTERNAL_STATISTICS_CODEC_H

#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/store/internal/payload_codec.h>
#include <dftracer/utils/trace/index/store/types.h>

#include <cstdint>

namespace dftracer::utils::trace::index::store::internal {

/// Writes the scalar head every statistics value starts with: the counts,
/// the duration moments, the duration sketch and its histogram.
void append_stats_head(
    dstd::String& value,
    const trace::index::schemas::dft::ChunkStatistics& stats);

/// Reads what @ref append_stats_head wrote into @p stats.
void read_stats_head(Cursor& cursor,
                     trace::index::schemas::dft::ChunkStatistics& stats);

dstd::String encode_file_scalar_stats_value(
    const trace::index::schemas::dft::ChunkStatistics& stats,
    std::uint64_t chunk_count);

dstd::Result<trace::index::schemas::dft::MergedStatisticsResult>
decode_file_scalar_stats_value(dstd::StringView value);

}  // namespace dftracer::utils::trace::index::store::internal

#endif  // DFTRACER_UTILS_TRACE_INDEX_STORE_INTERNAL_STATISTICS_CODEC_H
