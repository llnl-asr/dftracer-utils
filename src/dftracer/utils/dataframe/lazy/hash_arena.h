// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_LAZY_HASH_ARENA_H
#define DFTRACER_UTILS_DATAFRAME_LAZY_HASH_ARENA_H

#include <dftracer/utils/dataframe/internal/key_table.h>
#include <dftracer/utils/dstd/compiler.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/arena.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <utility>

namespace dftracer::utils::dataframe::lazy_internal {

/// The distinct keys so far, each with an id from 0 on, over keys the caller
/// hashes, with no per-key heap allocation. Each distinct key is one record in
/// a memory::Arena and never moves. Not thread-safe, and `hash` must be a pure
/// function of the key bytes. The pool given at construction must stay open
/// until the arena is destroyed.
class HashArena {
   public:
    /// Below this many slots, half of them for keys, the table doubles. From it
    /// on, it grows four times at a time.
    static constexpr std::size_t GROWTH_FROM = std::size_t{1} << 19;
    /// What insert() gives for a key it added, with the id size() - 1.
    static constexpr std::int32_t NEW = -1;
    /// What insert() gives when the memory is not available, or for a key
    /// longer than MAX_KEY_SIZE. Nothing changed.
    static constexpr std::int32_t REFUSED = -2;
    /// The longest key that a record holds.
    static constexpr std::size_t MAX_KEY_SIZE =
        std::numeric_limits<std::uint32_t>::max();

    explicit HashArena(memory::Pool& pool)
        : pool_(&pool), keys_(pool, "hash arena keys") {}
    HashArena() : HashArena(memory::detail::current_pool()) {}

    /// The id of `key`, or @ref NEW or @ref REFUSED.
    [[nodiscard]] std::int32_t insert(std::uint64_t hash,
                                      dstd::StringView key) {
        const std::int32_t known = head_.find(key, hash);
        return known >= 0 ? known : add(hash, key);
    }

    /// The id of `key`, below 0 when it is not there.
    std::int32_t find(std::uint64_t hash, dstd::StringView key) const {
        return head_.find(key, hash);
    }
    bool contains(std::uint64_t hash, dstd::StringView key) const {
        return find(hash, key) >= 0;
    }

    /// Calls `f(key, id)` for each key, in no order. The bytes of a key stay
    /// in place as long as the arena.
    template <class F>
    void for_each(F f) const {
        head_.for_each(
            [&](const Record& r, std::int32_t id) { f(r.key(), id); });
    }

    std::size_t size() const noexcept { return head_.size(); }
    std::size_t table_buckets() const noexcept { return head_.slots(); }

    /// The bytes the arena holds from its pools.
    std::uint64_t bytes() const noexcept {
        return keys_.chunk_bytes() + Head::bytes_of_slots(head_.slots());
    }

    /// At most what bytes() reads after `keys` more inserts of `key_bytes` in
    /// total, none longer than `max_size`, counting the chunks and every
    /// container that would grow, so a caller can reserve first.
    std::uint64_t bytes_after(std::size_t keys, std::size_t key_bytes,
                              std::size_t max_size) const noexcept {
        const std::size_t entries = head_.size() + keys;
        std::size_t slots = head_.slots();
        while (entries > Head::most_keys(slots)) slots = slots_after(slots);
        return records_after(keys, key_bytes, max_size) +
               Head::bytes_of_slots(slots);
    }

    /// bytes_after() with no key known to be shorter than all of them.
    std::uint64_t bytes_after(std::size_t keys,
                              std::size_t key_bytes) const noexcept {
        return bytes_after(keys, key_bytes, key_bytes);
    }

   private:
    // A record is the length and the key bytes, packed with no padding, as most
    // keys are a few bytes.
    static constexpr std::size_t RECORD_HEADER = sizeof(std::uint32_t);
    struct Record {
        const char* at;

        dstd::StringView key() const {
            std::uint32_t len = 0;
            std::memcpy(&len, at, sizeof(len));
            return {at + RECORD_HEADER, len};
        }
        bool operator==(dstd::StringView other) const { return key() == other; }
        bool operator==(const Record& other) const {
            return key() == other.key();
        }
    };
    using Head = KeyTable<Record>;
    static_assert(Head::NEW == NEW);

    // From GROWTH_FROM on the table grows four times at a time, as Arrow's
    // BinaryMemoTable and ClickHouse's HashTable do, so the tables a growth
    // frees add up to a third of the new one.
    static constexpr std::size_t GROWTH = 4;
    static std::size_t slots_after(std::size_t slots) noexcept {
        return slots < GROWTH_FROM ? std::max(Head::MIN_SLOTS, 2 * slots)
                                   : GROWTH * slots;
    }

    // insert() of a new key, apart from it so that a lookup is inlined.
    DFTRACER_UTILS_NOINLINE std::int32_t add(std::uint64_t hash,
                                             dstd::StringView key) {
        if (key.size() > MAX_KEY_SIZE || !has_free_slot()) return REFUSED;
        const auto len = static_cast<std::uint32_t>(key.size());
        auto* record =
            static_cast<char*>(keys_.try_allocate(RECORD_HEADER + len, 1));
        if (record == nullptr) return REFUSED;
        std::memcpy(record, &len, sizeof(len));
        if (len != 0) std::memcpy(record + RECORD_HEADER, key.data(), len);
        return head_.try_find_or_add(
            Record{record}, static_cast<std::int32_t>(head_.size()), hash);
    }

    // Whether the table takes one more key, after a growth when it is full.
    bool has_free_slot() {
        if (head_.size() >=
            static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
            return false;
        if (head_.size() < Head::most_keys(head_.slots())) return true;
        const memory::detail::Scope scope(*pool_);
        return head_.try_reserve(Head::most_keys(slots_after(head_.slots())))
            .has_value();
    }

    // A chunk switch leaves less than one record unused, so a chunk holds at
    // least its size less the header and the largest record. A record too big
    // for the next chunk takes a chunk of its own and still advances the
    // doubling, so the chunks after it count at the largest size.
    std::uint64_t records_after(std::size_t keys, std::size_t key_bytes,
                                std::size_t max_size) const noexcept {
        constexpr std::uint64_t PER = RECORD_HEADER;
        constexpr std::uint64_t CHUNK_HEADER = memory::Arena::CHUNK_HEADER;
        constexpr std::uint64_t MAX_CHUNK = memory::ARENA_MAX_CHUNK;
        const std::uint64_t held = keys_.chunk_bytes();
        std::uint64_t left = static_cast<std::uint64_t>(keys) * PER + key_bytes;
        if (left <= keys_.room()) return held;
        const std::uint64_t largest = PER + max_size;
        std::uint64_t total = held;
        std::uint64_t chunk = keys_.next_chunk();
        if (largest + CHUNK_HEADER > chunk) {
            total += left + static_cast<std::uint64_t>(keys) * CHUNK_HEADER;
            chunk = MAX_CHUNK;
        }
        if (largest + CHUNK_HEADER >= MAX_CHUNK)
            return total + static_cast<std::uint64_t>(keys) * MAX_CHUNK;
        while (left > 0) {
            total += chunk;
            if (chunk > CHUNK_HEADER + largest)
                left -= std::min(left, chunk - CHUNK_HEADER - largest);
            chunk = std::min(chunk * 2, MAX_CHUNK);
        }
        return total;
    }

    memory::Pool* pool_;
    // Declared first, as the table points into it.
    memory::Arena keys_;
    Head head_;
};

}  // namespace dftracer::utils::dataframe::lazy_internal

#endif  // DFTRACER_UTILS_DATAFRAME_LAZY_HASH_ARENA_H
