// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_CODEC_H
#define DFTRACER_UTILS_ARTIFACT_CODEC_H

#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/block.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// Where stored bytes lie and how to decode them. `offset` counts from the
/// start of the file for a list, else from the start of the item.
struct Extent {
    std::uint64_t offset = 0;
    std::uint64_t stored = 0;
    std::uint64_t decoded = 0;
    std::uint32_t codec = 0;
    std::uint32_t crc = 0;
};

/// The stored form of some bytes: a view of the bytes themselves or of
/// `scratch`.
struct Packed {
    dstd::ByteView bytes;
    Codec codec = Codec::None;
};

/// The smaller of @p raw and its zstd frame, made in @p scratch.
Packed pack(dstd::ByteView raw, dstd::Vector<std::uint8_t>& scratch);

/// The extent of @p packed at @p offset, whose decoded size is @p decoded.
Extent extent_of(const Packed& packed, std::uint64_t offset,
                 std::uint64_t decoded);

/// Fills @p out, which has `extent.decoded` bytes, from @p stored after a check
/// of the checksum. @p what names the bytes in an error.
dstd::Result<void> unpack(const Extent& extent, dstd::ByteView stored,
                          dstd::Span<std::uint8_t> out, dstd::StringView what);

/// An OutOfMemory error when the machine does not have @p bytes. Takes none.
dstd::Result<void> check_room(std::uint64_t bytes, dstd::StringView what);

/// A new buffer of @p bytes, or OutOfMemory when the machine does not have them
/// or the hard limit of the process refuses. Every size that comes from a file
/// goes through it.
dstd::Result<memory::BufferView> room_for(std::uint64_t bytes,
                                          dstd::StringView what);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_CODEC_H
