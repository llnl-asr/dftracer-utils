// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_PAGE_CACHE_H
#define DFTRACER_UTILS_STORE_PAGE_CACHE_H

#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <cstddef>
#include <cstdint>
#include <mutex>

namespace dftracer::utils::store::engine {

/// The raw bytes of one decoded page, shared by the cache and every query that
/// reads it: a page the cache drops lives until the last query lets go of it.
using CachedPage = dstd::SharedPtr<const dstd::RawBuffer<std::uint8_t>>;

/// Decoded pages by file and offset of their stored bytes, at most about
/// `capacity` bytes, dropped by CLOCK with a second chance for a page found
/// since the hand last passed it. Thread-safe. A key hashes to one of SHARDS
/// shards, each with its own mutex and an equal share of the capacity. A
/// reservation that the hard cap refuses takes pages that no query holds.
class PageCache {
   public:
    explicit PageCache(std::size_t capacity);
    PageCache(const PageCache&) = delete;
    PageCache& operator=(const PageCache&) = delete;

    CachedPage find(std::uint64_t file, std::uint64_t offset);
    /// Keeps `page` as the page at `offset` of file `file`, unless the cache
    /// holds one there already, and returns the page it holds. Drops pages of
    /// the shard until the shard is within its share, never the last one.
    CachedPage insert(std::uint64_t file, std::uint64_t offset,
                      CachedPage page);
    std::size_t bytes() const;

   private:
    static constexpr std::size_t SHARDS = 16;
    static constexpr std::size_t NO_SLOT = ~std::size_t{0};

    struct Key {
        std::uint64_t file = 0;
        std::uint64_t offset = 0;
        bool operator==(const Key& other) const {
            return file == other.file && offset == other.offset;
        }
    };
    struct KeyHash {
        using is_avalanching = void;
        std::uint64_t operator()(const Key& key) const;
    };
    struct Slot {
        CachedPage page;
        Key key;
        std::size_t bytes = 0;
        /// The next slot with no page.
        std::size_t next_free = NO_SLOT;
        bool referenced = false;
    };
    struct Shard {
        mutable std::mutex mutex;
        dstd::HashMap<Key, std::size_t, KeyHash> index;
        dstd::Vector<Slot> slots;
        std::size_t free = NO_SLOT;
        std::size_t hand = 0;
        std::size_t bytes = 0;
    };

    Shard& shard_of(const Key& key);
    /// Moves the hand over one slot and returns it.
    static std::size_t advance(Shard& shard);
    /// Allocates nothing. Returns the bytes of the page.
    static std::size_t drop(Shard& shard, std::size_t at);
    std::size_t give(std::size_t want) noexcept;

    std::size_t share_ = 0;
    Shard shards_[SHARDS];
    memory::detail::CacheSlot give_slot_;
};

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_PAGE_CACHE_H
