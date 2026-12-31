// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_FORMAT_H
#define DFTRACER_UTILS_ARTIFACT_FORMAT_H

#include <cstddef>
#include <cstdint>

/// The numbers of the `.dfa` format, version 1. They are in files, so none of
/// them may change.
namespace dftracer::utils::artifact::detail {

inline constexpr char MAGIC[8] = {'D', 'F', 'T', 'U', 'A', 'R', 'T', '1'};
inline constexpr std::uint16_t FORMAT_MAJOR = 1;
inline constexpr std::uint16_t FORMAT_MINOR = 0;

inline constexpr std::size_t PAGE_BYTES = 4096;
inline constexpr std::uint64_t PAGE_A = 0;
inline constexpr std::uint64_t PAGE_B = 16 * 1024;
/// Items and lists lie from here on.
inline constexpr std::uint64_t FIRST_SESSION = 32 * 1024;
inline constexpr std::uint64_t SESSION_ALIGN = 4096;
inline constexpr std::uint64_t ITEM_ALIGN = 8;
inline constexpr std::uint64_t LAST_GENERATION = UINT64_MAX - 1;

inline constexpr std::uint64_t MAX_WINDOW = std::uint64_t{64} << 20;
inline constexpr std::uint64_t MAX_LIST = std::uint64_t{64} << 20;
inline constexpr std::uint64_t MAX_DIRECTORY = std::uint64_t{256} << 20;
inline constexpr std::uint64_t MAX_BLOCK = std::uint64_t{64} << 20;
inline constexpr std::size_t MAX_ITEMS = 1'000'000;
inline constexpr std::size_t MAX_NODES = 1'000'000;
inline constexpr std::size_t MAX_DEPTH = 64;
inline constexpr std::size_t MAX_PARTS = std::size_t{16} << 20;
inline constexpr std::size_t MAX_BLOCKS = std::size_t{16} << 20;
inline constexpr std::uint32_t MAX_FILTER_BLOCKS = 0x7fffffff;
inline constexpr std::uint32_t MAX_GROUP_PARTS = 65536;
inline constexpr std::size_t MAX_NAME = 255;
/// Each new timezone stays in a table of the process.
inline constexpr std::size_t MAX_ZONE = 255;
inline constexpr std::uint64_t MAX_PARTITIONS = 1'000'000;
/// A partition whose packed bytes are not more needs no part file.
inline constexpr std::uint64_t MAX_INLINE_PARTITION = std::uint64_t{1} << 20;

enum class Codec : std::uint32_t { None = 0, Zstd = 1 };

enum class SectionTag : std::uint32_t {
    Text = 1,
    Nodes = 2,
    Parts = 3,
    Blocks = 4,
    Pieces = 5,
    Statistics = 6,
    Filters = 7,
};
inline constexpr std::uint32_t SECTION_REQUIRED = 1;

inline constexpr std::size_t DIRECTORY_HEAD_BYTES = 8;
inline constexpr std::size_t SECTION_HEAD_BYTES = 32;
inline constexpr std::size_t NODE_BYTES = 40;
inline constexpr std::size_t PART_BYTES = 8;
inline constexpr std::size_t BLOCK_BYTES = 24;
inline constexpr std::size_t PIECE_BYTES = 40;
inline constexpr std::size_t STATISTIC_BYTES = 32;
inline constexpr std::size_t GROUP_BYTES = 32;

enum class TypeNumber : std::uint16_t {
    Bool = 1,
    Int8,
    Int16,
    Int32,
    Int64,
    Uint8,
    Uint16,
    Uint32,
    Uint64,
    Float16,
    Float32,
    Float64,
    Date32,
    Date64,
    Time32,
    Time64,
    Timestamp,
    Duration,
    Decimal128,
    Decimal256,
    FixedBytes,
    Text,
    Binary,
    List,
    LargeText,
    LargeBinary,
    LargeList,
    FixedList,
    Struct,
    Map,
};

inline constexpr std::uint16_t NODE_INDEX = 1;
inline constexpr std::uint16_t NODE_JSON = 2;
inline constexpr std::uint16_t NODE_NEVER_NULL = 4;

enum class PieceEncoding : std::uint16_t {
    None = 0,
    Plain = 1,
    Constant = 2,
    Split = 3,
    DeltaSplit = 4,
    Lengths = 5,
    Dictionary = 6,
};
inline constexpr std::size_t DICTIONARY_HEAD_BYTES = 8;

enum class StatisticForm : std::uint32_t { Int64 = 1, Uint64 = 2, Float64 = 3 };

/// One value sets a bit in each of these words of its filter block.
inline constexpr std::size_t FILTER_WORDS = 8;
inline constexpr std::size_t FILTER_BLOCK_BYTES = 32;

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_FORMAT_H
