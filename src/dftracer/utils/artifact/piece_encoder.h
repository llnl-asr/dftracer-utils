// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_PIECE_ENCODER_H
#define DFTRACER_UTILS_ARTIFACT_PIECE_ENCODER_H

#include <dftracer/utils/artifact/codec.h>
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/byte_view.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// A piece with fewer decoded bytes than this may share a block with others.
inline constexpr std::size_t SMALL_PIECE = 4096;

/// One block, ready to be written.
struct PackedBlock {
    dstd::Vector<std::uint8_t> stored;
    /// `offset` is set when the block is written.
    Extent extent;
};

/// @p raw as one block.
PackedBlock pack_block(dstd::ByteView raw);

struct Bounds {
    StatisticForm form = StatisticForm::Int64;
    /// The bits of an int64, a uint64 or a double, as `form` says.
    std::uint64_t min = 0;
    std::uint64_t max = 0;
};

struct EncodedPiece {
    std::uint64_t values = 0;
    std::uint64_t nulls = 0;
    PieceEncoding encoding = PieceEncoding::None;
    /// Decoded.
    std::uint64_t size = 0;
    dstd::Vector<PackedBlock> blocks;
    /// The decoded bytes, kept only below @ref SMALL_PIECE.
    dstd::Vector<std::uint8_t> small;

    std::uint64_t stored_bytes() const;
};

/// The pieces of one column in one part, in the order of its nodes.
struct EncodedColumn {
    dstd::Vector<EncodedPiece> pieces;
    /// Of the root piece, when its type has bounds.
    dstd::Optional<Bounds> bounds;
    /// The filter blocks of the values of the root piece; empty for a type that
    /// has no filter, and when every value is null.
    dstd::Vector<std::uint8_t> filter;
};

/// @p column FLAT, as every function below takes it.
dstd::Result<dataframe::Series> flatten(const dataframe::Series& column);

/// About the bytes that the rows [@p offset, @p offset + @p count) of @p column
/// take when they are FLAT. The column can have any encoding.
std::uint64_t plain_bytes(const dataframe::Series& column, std::int64_t offset,
                          std::int64_t count);

/// Encodes the FLAT @p column, whose type must be that of @p field. Every
/// encoding that the type allows is tried and the smallest kept.
dstd::Result<EncodedColumn> encode_column(const dataframe::Field& field,
                                          const dataframe::Series& column);

/// What is true of the values of a column.
struct ValueFacts {
    bool has_values = false;
    /// None for a type that has no bounds, and when a value is NaN.
    dstd::Optional<Bounds> bounds;
    /// Of each value that a filter must have, some of them more than once.
    dstd::Vector<std::uint64_t> hashes;
};

/// The facts of the FLAT @p column as @ref encode_column finds them, the hashes
/// only with @p has_hashes.
ValueFacts facts_of(const dataframe::Series& column, bool has_hashes);

/// Whether a column of @p type with values can have bounds.
bool can_have_bounds(dataframe::TypeId type);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_PIECE_ENCODER_H
