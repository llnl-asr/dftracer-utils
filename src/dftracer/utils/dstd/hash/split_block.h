// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_HASH_SPLIT_BLOCK_H
#define DFTRACER_UTILS_DSTD_HASH_SPLIT_BLOCK_H

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::dstd::hash {

/// A value sets one bit in each of these 32-bit words of its block.
inline constexpr std::size_t SPLIT_BLOCK_WORDS = 8;

// The salts of the split block Bloom filter of Apache Parquet (Apache-2.0),
// https://parquet.apache.org/docs/file-format/bloomfilter/
// See Apple, "Split block Bloom filters", arXiv:2101.01719.
inline constexpr std::uint32_t SPLIT_BLOCK_SALTS[SPLIT_BLOCK_WORDS] = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
    0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};

/// The bit that a value with the hash @p key sets in the word @p word. Files
/// hold such blocks, so it never changes.
constexpr std::uint32_t split_block_bit(std::uint32_t key, std::size_t word) {
    return std::uint32_t{1} << ((key * SPLIT_BLOCK_SALTS[word]) >> 27);
}

}  // namespace dftracer::utils::dstd::hash

#endif  // DFTRACER_UTILS_DSTD_HASH_SPLIT_BLOCK_H
