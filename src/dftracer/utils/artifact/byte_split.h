// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_BYTE_SPLIT_H
#define DFTRACER_UTILS_ARTIFACT_BYTE_SPLIT_H

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::artifact::detail {

/// Byte 0 of each of the @p count values of @p width bytes, then byte 1, and so
/// on. @p out has `count * width` bytes and does not overlap @p values.
void split_bytes(const std::uint8_t* values, std::size_t count,
                 std::size_t width, std::uint8_t* out);
/// Undoes @ref split_bytes.
void join_bytes(const std::uint8_t* split, std::size_t count, std::size_t width,
                std::uint8_t* out);

/// @ref split_bytes of each value minus the one before it, in unsigned
/// arithmetic. @p width is 1, 2, 4 or 8.
void split_deltas(const std::uint8_t* values, std::size_t count,
                  std::size_t width, std::uint8_t* out);
/// Undoes @ref split_deltas.
void join_deltas(const std::uint8_t* split, std::size_t count,
                 std::size_t width, std::uint8_t* out);

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_BYTE_SPLIT_H
