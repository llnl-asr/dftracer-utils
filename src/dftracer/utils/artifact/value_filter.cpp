// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/format.h>
#include <dftracer/utils/artifact/value_filter.h>
#include <dftracer/utils/dstd/hash/split_block.h>
#include <dftracer/utils/dstd/little_endian.h>
#include <dftracer/utils/store/crc.h>

#include <algorithm>
#include <bit>

namespace dftracer::utils::artifact::detail {

namespace {

constexpr std::uint64_t BITS_PER_VALUE = 10;
constexpr std::uint64_t BLOCK_BITS = FILTER_BLOCK_BYTES * 8;
static_assert(FILTER_WORDS == dstd::hash::SPLIT_BLOCK_WORDS);

std::uint32_t word_bit(std::uint64_t hash, std::size_t word) {
    return dstd::hash::split_block_bit(static_cast<std::uint32_t>(hash), word);
}

std::uint32_t blocks_for(std::size_t values) {
    const std::uint64_t need =
        (values * BITS_PER_VALUE + BLOCK_BITS - 1) / BLOCK_BITS;
    std::uint64_t blocks = 1;
    while (blocks < need) blocks += std::max<std::uint64_t>(1, blocks / 4);
    return static_cast<std::uint32_t>(
        std::min<std::uint64_t>(blocks, MAX_FILTER_BLOCKS));
}

}  // namespace

bool filter_block_has(const std::uint8_t* block, std::uint64_t hash) {
    for (std::size_t w = 0; w < FILTER_WORDS; ++w)
        if ((dstd::read_u32_le(block + w * 4) & word_bit(hash, w)) == 0)
            return false;
    return true;
}

bool is_whole_filter_row(dstd::ByteView row) {
    const auto* bytes = row.as<std::uint8_t>();
    const std::size_t size = row.size() - 4;
    return store::engine::crc32(0, bytes, size) ==
           dstd::read_u32_le(bytes + size);
}

dstd::Vector<std::uint8_t> make_filter(dstd::Span<const std::uint64_t> hashes) {
    const std::uint32_t blocks = blocks_for(hashes.size());
    dstd::Vector<std::uint8_t> out(std::size_t{blocks} * FILTER_BLOCK_BYTES, 0);
    for (const std::uint64_t hash : hashes) {
        std::uint8_t* block =
            out.data() +
            std::size_t{filter_block_of(hash, blocks)} * FILTER_BLOCK_BYTES;
        for (std::size_t w = 0; w < FILTER_WORDS; ++w)
            dstd::write_u32_le(block + w * 4, dstd::read_u32_le(block + w * 4) |
                                                  word_bit(hash, w));
    }
    return out;
}

dstd::Vector<std::uint64_t> distinct_hashes(
    dstd::Span<const std::uint64_t> hashes) {
    dstd::Vector<std::uint64_t> out;
    const std::size_t slots =
        std::bit_ceil(std::max<std::size_t>(16, hashes.size() * 2));
    dstd::Vector<std::uint64_t> table(slots, 0);
    bool has_zero = false;
    for (const std::uint64_t hash : hashes) {
        if (hash == 0) {
            if (!has_zero) out.push_back(0);
            has_zero = true;
            continue;
        }
        std::size_t at = static_cast<std::size_t>(hash) & (slots - 1);
        while (table[at] != 0 && table[at] != hash) at = (at + 1) & (slots - 1);
        if (table[at] == hash) continue;
        table[at] = hash;
        out.push_back(hash);
    }
    return out;
}

}  // namespace dftracer::utils::artifact::detail
