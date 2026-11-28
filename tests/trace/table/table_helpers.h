// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_TRACE_TABLE_TABLE_HELPERS_H
#define DFTRACER_UTILS_TESTS_TRACE_TABLE_TABLE_HELPERS_H

#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/fileio/compress/libdeflate_gzip.h>
#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>

namespace table_helpers {

// `text` as consecutive gzip members of `member_bytes` input bytes each.
inline dftracer::utils::dstd::String gzip_members(
    dftracer::utils::dstd::StringView text, std::size_t member_bytes) {
    dftracer::utils::fileio::compress::GzipMemberCompressor comp(6);
    dftracer::utils::dstd::String all;
    for (std::size_t at = 0; at < text.size(); at += member_bytes) {
        const auto piece = text.substr(at, member_bytes);
        auto member = comp.compress_member(piece.data(), piece.size());
        REQUIRE(member.has_value());
        all.append(reinterpret_cast<const char*>(member->data()),
                   member->size());
    }
    return all;
}

}  // namespace table_helpers

#endif
