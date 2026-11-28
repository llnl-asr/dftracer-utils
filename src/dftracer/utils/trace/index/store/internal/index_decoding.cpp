// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/store/error.h>
#include <dftracer/utils/trace/index/store/internal/index_decoding.h>
#include <dftracer/utils/trace/index/store/internal/index_encoding.h>
#include <dftracer/utils/trace/index/store/internal/payload_codec.h>
#include <dftracer/utils/trace/index/store/internal/statistics_codec.h>

#include <algorithm>
#include <string>

namespace dftracer::utils::trace::index::store::internal::decoding {

namespace {

using ChunkStatistics = trace::index::schemas::dft::ChunkStatistics;

dstd::StringViewMap<dataframe::DDSketch> read_sketch_map(Cursor& cursor) {
    const auto blob = cursor.blob_view();
    if (blob.empty()) return {};
    return ChunkStatistics::deserialize_name_duration_sketches(
        reinterpret_cast<const std::uint8_t*>(blob.data()), blob.size());
}

}  // namespace

dstd::Result<trace::index::schemas::dft::ChunkStatistics>
decode_chunk_statistics_value(dstd::StringView value) {
    Cursor cursor(value);
    trace::index::schemas::dft::ChunkStatistics stats;
    read_stats_head(cursor, stats);

    stats.name_duration_sketches = read_sketch_map(cursor);
    stats.name_duration_histograms =
        ChunkStatistics::parse_histogram_map_json(cursor.str());
    stats.name_duration_sums =
        ChunkStatistics::parse_double_map_json(cursor.str());
    stats.name_duration_sum_sqs =
        ChunkStatistics::parse_double_map_json(cursor.str());
    stats.name_category = ChunkStatistics::parse_string_map_json(cursor.str());

    stats.cat_duration_sketches = read_sketch_map(cursor);
    stats.cat_duration_sums =
        ChunkStatistics::parse_double_map_json(cursor.str());

    stats.pid_duration_sketches = read_sketch_map(cursor);
    stats.pid_duration_sums =
        ChunkStatistics::parse_double_map_json(cursor.str());

    if (cursor.failed()) return cursor.error();
    return stats;
}

dstd::Result<trace::index::gzip::GzipMemberRecord> decode_gzip_member(
    std::uint32_t member_idx, dstd::StringView body) {
    trace::index::gzip::GzipMemberRecord member;
    member.member_idx = member_idx;
    Cursor cursor(body);
    member.c_offset = cursor.u64();
    member.c_size = cursor.u64();
    member.uc_offset = cursor.u64();
    member.uc_size = cursor.u64();
    member.first_line_num = cursor.u64();
    member.last_line_num = cursor.u64();
    if (body.size() >= 6 * sizeof(std::uint64_t) + 2) {
        const auto kind = cursor.u8();
        if (kind > static_cast<std::uint8_t>(
                       trace::index::gzip::GzipRecordKind::Restart))
            return common::make_error<"unknown gzip record kind {}">(
                common::ErrorCode::Parse, kind);
        member.kind = static_cast<trace::index::gzip::GzipRecordKind>(kind);
        const auto bits = cursor.u8();
        member.bits = bits & static_cast<std::uint8_t>(
                                 ~encoding::MEMBER_FLAG_OPENS_MID_LINE);
        member.opens_mid_line =
            (bits & encoding::MEMBER_FLAG_OPENS_MID_LINE) != 0;
    }
    if (cursor.failed()) return cursor.error();
    return member;
}

dstd::Result<dstd::StringViewMap<std::uint64_t>> decode_count_map_value(
    dstd::StringView value) {
    Cursor cursor(value);
    dstd::StringViewMap<std::uint64_t> counts;
    auto entry_count = cursor.u32();
    counts.reserve(std::min<std::size_t>(entry_count, value.size()));
    for (std::uint32_t i = 0; i < entry_count && !cursor.failed(); ++i) {
        auto key = cursor.str();
        counts.emplace(std::move(key), cursor.u64());
    }
    if (cursor.failed()) return cursor.error();
    return counts;
}

dstd::Result<FileMetadataResult> decode_metadata_record(
    dstd::StringView value) {
    Cursor cursor(value);
    FileMetadataResult meta;
    meta.checkpoint_size = cursor.u64();
    meta.line_count = cursor.u64();
    meta.max_bytes = cursor.u64();
    const std::uint64_t flags = cursor.u64();
    meta.truncated = (flags & encoding::METADATA_FLAG_TRUNCATED) != 0;
    meta.has_open_line = (flags & encoding::METADATA_FLAG_OPEN_LINE) != 0;
    meta.has_mid_line_chunk =
        (flags & encoding::METADATA_FLAG_MID_LINE_CHUNK) != 0;
    meta.table_rows_complete =
        (flags & encoding::METADATA_FLAG_TABLE_ROWS_COMPLETE) != 0;
    meta.next_member_idx = cursor.u64();
    if (cursor.failed()) return cursor.error();
    return meta;
}

}  // namespace dftracer::utils::trace::index::store::internal::decoding
