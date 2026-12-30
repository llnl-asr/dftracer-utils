// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_JSON_PARSER_BYTES_H
#define DFTRACER_UTILS_JSON_PARSER_BYTES_H

// The bytes that a simdjson parser allocates when it meets a line longer than
// each line before. Under a hard limit a reader asks for them first. A test
// holds them against what the parsers take.

#include <dftracer/utils/dstd/string_arena.h>
#include <simdjson.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::json {

/// The copy of a line of `size` bytes with the padding that simdjson reads.
constexpr std::size_t padded_copy_bytes(std::size_t size) {
    return size + simdjson::SIMDJSON_PADDING;
}

/// An on-demand parser for a line of `size` bytes, as
/// ondemand::parser::allocate makes it: a string buffer of 5/3 of the line, an
/// index of 4 bytes for each byte, and for each level of depth an
/// open_container of 8 bytes and a bool. One that met no line holds nothing.
constexpr std::size_t on_demand_parser_bytes(std::size_t size) {
    if (size == 0) return 0;
    constexpr std::size_t STACKS = simdjson::DEFAULT_MAX_DEPTH * (8 + 1);
    // The sizes are rounded up to 64, and the index has 9 entries more.
    constexpr std::size_t ROUNDED =
        simdjson::SIMDJSON_PADDING + 64 + (64 + 9) * sizeof(std::uint32_t);
    return 5 * size / 3 + size * sizeof(std::uint32_t) + STACKS + ROUNDED;
}

/// A DOM parser for a line of `size` bytes: the arrays of the on-demand parser
/// and a tape of 8 bytes for each byte (dom::document::allocate).
constexpr std::size_t dom_parser_bytes(std::size_t size) {
    if (size == 0) return 0;
    return on_demand_parser_bytes(size) +
           (size + 3 + 64) * sizeof(std::uint64_t);
}

/// The texts with an escape that a @ref Document decodes from a line of `size`
/// bytes. A text is no longer than its escaped form, and one that does not fit
/// the rest of a block starts a new one. A block of BLOCK_SIZE is then shorter
/// than its texts and the first text after it, and a longer block has one text
/// and the heap can round it up to twice that, so each text counts for three at
/// most.
constexpr std::size_t decoded_text_bytes(std::size_t size) {
    return 3 * size + dstd::StringArena::BLOCK_SIZE;
}

}  // namespace dftracer::utils::json

#endif  // DFTRACER_UTILS_JSON_PARSER_BYTES_H
