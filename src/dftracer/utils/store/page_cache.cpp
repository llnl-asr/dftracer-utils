// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/hash/splitmix64.h>
#include <dftracer/utils/store/page_cache.h>

#include <utility>

namespace dftracer::utils::store::engine {

PageCache::PageCache(std::size_t capacity)
    : share_(capacity / SHARDS),
      give_slot_(memory::detail::attach_cache(
          [](void* self, std::size_t want) noexcept {
              return static_cast<PageCache*>(self)->give(want);
          },
          this)) {}

std::uint64_t PageCache::KeyHash::operator()(const Key& key) const {
    return dstd::hash::splitmix64(key.offset ^
                                  dstd::hash::splitmix64(key.file));
}

PageCache::Shard& PageCache::shard_of(const Key& key) {
    return shards_[KeyHash{}(key) % SHARDS];
}

std::size_t PageCache::advance(Shard& shard) {
    if (shard.hand >= shard.slots.size()) shard.hand = 0;
    return shard.hand++;
}

std::size_t PageCache::drop(Shard& shard, std::size_t at) {
    Slot& slot = shard.slots[at];
    const std::size_t dropped = slot.bytes;
    shard.index.erase(slot.key);
    shard.bytes -= dropped;
    slot.page.reset();
    slot.bytes = 0;
    slot.next_free = shard.free;
    shard.free = at;
    return dropped;
}

std::size_t PageCache::give(std::size_t want) noexcept {
    std::size_t given = 0;
    // The first round takes what was not found since the last one, and the
    // second one what the first marked.
    bool has_marked = true;
    for (int round = 0; round < 2 && has_marked; ++round) {
        has_marked = false;
        for (Shard& shard : shards_) {
            const std::unique_lock<std::mutex> locked(shard.mutex,
                                                      std::try_to_lock);
            if (!locked || shard.bytes == 0) continue;
            for (std::size_t n = shard.slots.size(); n > 0; --n) {
                if (given >= want) return given;
                const std::size_t at = advance(shard);
                Slot& slot = shard.slots[at];
                // Only a find or an insert under the mutex adds an owner.
                if (slot.page == nullptr || slot.page.use_count() != 1)
                    continue;
                if (slot.referenced) {
                    slot.referenced = false;
                    has_marked = true;
                } else {
                    given += drop(shard, at);
                }
            }
        }
    }
    return given;
}

CachedPage PageCache::find(std::uint64_t file, std::uint64_t offset) {
    const Key key{file, offset};
    Shard& shard = shard_of(key);
    std::lock_guard<std::mutex> locked(shard.mutex);
    const auto found = shard.index.find(key);
    if (found == shard.index.end()) return CachedPage{};
    Slot& slot = shard.slots[found->second];
    slot.referenced = true;
    return slot.page;
}

CachedPage PageCache::insert(std::uint64_t file, std::uint64_t offset,
                             CachedPage page) {
    const Key key{file, offset};
    Shard& shard = shard_of(key);
    std::lock_guard<std::mutex> locked(shard.mutex);
    const auto found = shard.index.find(key);
    if (found != shard.index.end()) {
        Slot& slot = shard.slots[found->second];
        slot.referenced = true;
        return slot.page;
    }
    std::size_t at = shard.slots.size();
    if (shard.free != NO_SLOT) {
        at = shard.free;
        shard.free = shard.slots[at].next_free;
    } else {
        shard.slots.emplace_back();
    }
    Slot& slot = shard.slots[at];
    slot.page = std::move(page);
    slot.key = key;
    slot.bytes = slot.page->size();
    slot.referenced = false;
    shard.index.emplace(key, at);
    shard.bytes += slot.bytes;
    CachedPage kept = slot.page;

    while (shard.bytes > share_ && shard.index.size() > 1) {
        const std::size_t hand = advance(shard);
        Slot& victim = shard.slots[hand];
        if (hand == at) {
            // The page just kept stays: a page read once is the next to go.
        } else if (victim.page != nullptr && victim.referenced) {
            victim.referenced = false;
        } else if (victim.page != nullptr) {
            drop(shard, hand);
        }
    }
    return kept;
}

std::size_t PageCache::bytes() const {
    std::size_t total = 0;
    for (const Shard& shard : shards_) {
        std::lock_guard<std::mutex> locked(shard.mutex);
        total += shard.bytes;
    }
    return total;
}

}  // namespace dftracer::utils::store::engine
