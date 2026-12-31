// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_PIECE_DECODER_H
#define DFTRACER_UTILS_ARTIFACT_PIECE_DECODER_H

#include <dftracer/utils/artifact/directory.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// One piece with its decoded bytes.
struct PieceBytes {
    PieceRecord record;
    dstd::ByteView bytes;
};

/// The column of the node @p root of @p nodes as FLAT, from the pieces of it
/// and of every node below it, in their order. Nothing in the pieces is
/// believed: a size, a count or a code that does not fit is a Parse error, and
/// an encoding or a type that this build does not know is an Unsupported error.
dstd::Result<dataframe::Series> decode_column(
    dstd::Span<const Node> nodes, std::uint32_t root,
    dstd::Span<const PieceBytes> pieces);

/// The pieces of the column @p root of @p nodes with @p rows rows that are all
/// null, as @ref decode_column takes them.
dstd::Vector<PieceBytes> null_pieces(dstd::Span<const Node> nodes,
                                     std::uint32_t root, std::uint64_t rows);

/// The bytes that @p record of a node of @p type takes in memory at least.
std::uint64_t memory_bytes(const dataframe::DataType& type,
                           const PieceRecord& record);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_PIECE_DECODER_H
