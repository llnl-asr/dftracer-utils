// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/big_endian.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/trace/index/store/internal/index_encoding.h>
#include <dftracer/utils/trace/index/store/internal/payload_codec.h>
#include <dftracer/utils/trace/index/store/internal/statistics_codec.h>

namespace dftracer::utils::trace::index::store::internal::encoding {

dstd::String encode_gzip_member_value(
    const trace::index::gzip::GzipMemberRecord& member) {
    dstd::String value;
    dstd::append_u64_be(value, member.c_offset);
    dstd::append_u64_be(value, member.c_size);
    dstd::append_u64_be(value, member.uc_offset);
    dstd::append_u64_be(value, member.uc_size);
    dstd::append_u64_be(value, member.first_line_num);
    dstd::append_u64_be(value, member.last_line_num);
    if (member.kind != trace::index::gzip::GzipRecordKind::Member ||
        member.opens_mid_line) {
        value.push_back(static_cast<char>(member.kind));
        value.push_back(static_cast<char>(
            member.bits |
            (member.opens_mid_line ? encoding::MEMBER_FLAG_OPENS_MID_LINE
                                   : 0)));
    }
    return value;
}

dstd::String encode_metadata_record(std::uint64_t checkpoint_size,
                                    std::uint64_t total_lines,
                                    std::uint64_t total_uc_size,
                                    std::uint64_t flags,
                                    std::uint64_t next_member_idx) {
    dstd::String value;
    dstd::append_u64_be(value, checkpoint_size);
    dstd::append_u64_be(value, total_lines);
    dstd::append_u64_be(value, total_uc_size);
    dstd::append_u64_be(value, flags);
    dstd::append_u64_be(value, next_member_idx);
    return value;
}

dstd::String encode_chunk_statistics_value(
    const trace::index::schemas::dft::ChunkStatistics& stats) {
    dstd::String value;
    append_stats_head(value, stats);

    auto name_sketches = stats.serialize_name_duration_sketches();
    append_blob(value, name_sketches);
    append_string(value, stats.name_duration_histograms_json());
    append_string(value, stats.name_duration_sums_json());
    append_string(value, stats.name_duration_sum_sqs_json());
    append_string(value, stats.name_category_json());

    // Per-cat and per-pid duration aggregates.
    append_blob(
        value,
        trace::index::schemas::dft::ChunkStatistics::serialize_sketch_map(
            stats.cat_duration_sketches));
    append_string(value, stats.cat_duration_sums_json());
    append_blob(
        value,
        trace::index::schemas::dft::ChunkStatistics::serialize_sketch_map(
            stats.pid_duration_sketches));
    append_string(value, stats.pid_duration_sums_json());

    return value;
}

}  // namespace dftracer::utils::trace::index::store::internal::encoding
