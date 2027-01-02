// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_TABLE_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_TABLE_H

#include <dftracer/utils/common/export.h>
#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/int128.h>
#include <dftracer/utils/dstd/raw_buffer.h>
#include <dftracer/utils/dstd/result.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dataframe {

/**
 * @brief The table for keys that follow the rows of a column: a trivially
 * copyable key to its id, 0 or more. It does not own the bytes of a text key.
 *
 * The low bits of the hash pick the slot, so a split by hash takes the high
 * ones. With an `Id` of 64 bits, a row number, the high bits pick the slot.
 * A growth that finds no memory says so and changes nothing.
 */
template <class K, class H = dstd::Hash<K>, class Id = std::int32_t>
class KeyTable {
   public:
    /// What @ref find gives for a key that is not there, and
    /// @ref try_find_or_add for one it added.
    static constexpr Id NEW = -1;
    /// What @ref try_find_or_add gives when the memory is not available.
    static constexpr Id REFUSED = -2;

    static constexpr std::size_t MIN_SLOTS = 64;

    std::size_t size() const noexcept { return used_; }
    /// The slots of the table, 0 before the first key.
    std::size_t slots() const noexcept { return slots_.size(); }
    static constexpr std::size_t bytes_of_slots(std::size_t slots) {
        return dstd::bits::mul_sat(slots, sizeof(Slot));
    }
    /// The keys that a table of `slots` slots takes before it grows.
    static constexpr std::size_t most_keys(std::size_t slots) {
        if constexpr (!KEEPS_HASH) return slots / 3 * 2;
        return slots / (slots <= MOST_SPARSE_SLOTS ? SPARSE : 2);
    }

    /// Drops the keys. The memory stays.
    void clear() noexcept {
        for (Slot& s : slots_) s.id = NEW;
        used_ = 0;
    }

    /// Makes room for `keys` keys without another growth.
    [[nodiscard]] dstd::Result<void> try_reserve(std::size_t keys) {
        const std::size_t slots = slots_for(keys);
        if (slots > slots_.size() && !try_set_slots(slots))
            return refusal(slots);
        return {};
    }

    Id find(const K& key) const { return find(key, H{}(key)); }
    /// `Q` is K, or a type that compares with it, for a key not stored yet.
    template <class Q>
    Id find(const Q& key, std::size_t hash) const {
        return slots_.empty() ? NEW : slots_[slot_of(key, hash)].id;
    }

    bool contains(const K& key) const { return find(key) >= 0; }

    /// The id of `key`, or @ref NEW when it had none and now has `fresh_id`.
    /// Inlined, as a call for each key costs the CPU the overlap of its cache
    /// misses.
    [[nodiscard]] DFTRACER_UTILS_ALWAYS_INLINE Id try_find_or_add(const K& key,
                                                                  Id fresh_id) {
        return try_find_or_add(key, fresh_id, H{}(key));
    }
    /// With `Replaces`, a key that had an id has `fresh_id` too.
    template <bool Replaces = false>
    [[nodiscard]] DFTRACER_UTILS_ALWAYS_INLINE Id
    try_find_or_add(const K& key, Id fresh_id, std::size_t hash) {
        const Slot added =
            slot(key, static_cast<std::uint32_t>(hash), fresh_id);
        if (!slots_.empty()) {
            Slot& s = slots_[slot_of(key, hash)];
            if (s.id >= 0)
                return Replaces ? std::exchange(s.id, fresh_id) : s.id;
            if (used_ < most_keys(slots_.size())) {
                s = added;
                ++used_;
                return NEW;
            }
        }
        if (!try_set_slots(next_slots())) return REFUSED;
        put(slots_, added);
        ++used_;
        return NEW;
    }

    /// Gives `key` the id `id`, and gives what @ref try_find_or_add gives.
    [[nodiscard]] Id try_exchange(const K& key, Id id) {
        return try_find_or_add<true>(key, id, H{}(key));
    }

    /// Calls `f(key, id)` for each key, in no order.
    template <class F>
    void for_each(F f) const {
        for (const Slot& s : slots_)
            if (s.id >= 0) f(s.key, s.id);
    }

    /// The error of the @ref try_find_or_add that gave @ref REFUSED.
    dstd::Error refusal() const { return refusal(next_slots()); }

    /// The bytes of a table that holds `keys` keys.
    static std::size_t bytes_for(std::size_t keys) {
        return keys == 0 ? 0
                         : dstd::bits::mul_sat(slots_for(keys), sizeof(Slot));
    }

   private:
    // A short key beside a wide id is hashed again by a growth, so its slot
    // takes no more than one with a narrow id.
    static constexpr bool KEEPS_HASH = sizeof(Id) <= sizeof(std::int32_t);
    static_assert(KEEPS_HASH || sizeof(K) <= sizeof(std::uint64_t));
    struct HashedSlot {
        K key;
        std::uint32_t hash;
        Id id;
    };
    struct BareSlot {
        K key;
        Id id;
    };
    using Slot = std::conditional_t<KEEPS_HASH, HashedSlot, BareSlot>;

    static Slot slot(const K& key, [[maybe_unused]] std::uint32_t hash, Id id) {
        if constexpr (KEEPS_HASH)
            return {key, hash, id};
        else
            return {key, id};
    }
    static std::size_t hash_of(const Slot& s) {
        if constexpr (KEEPS_HASH)
            return s.hash;
        else
            return H{}(s.key);
    }
    /// The slot where a key of `hash` starts in a table of `slots`.
    static std::size_t home(std::size_t hash, std::size_t slots) {
        if constexpr (KEEPS_HASH)
            return static_cast<std::uint32_t>(hash) & (slots - 1);
        else
            return static_cast<std::size_t>(
                (static_cast<dstd::uint128_t>(hash) * slots) >> 64);
    }
    static std::size_t after(std::size_t at, std::size_t slots) {
        if constexpr (KEEPS_HASH)
            return (at + 1) & (slots - 1);
        else
            return at + 1 == slots ? 0 : at + 1;
    }

    // A table that fits the cache stays sparse, so a lookup ends at its first
    // slot; a larger one is up to half full.
    static constexpr std::size_t MOST_SPARSE_SLOTS = 8192;
    static constexpr std::size_t SPARSE = 8;

    static std::size_t slots_for(std::size_t keys) {
        constexpr std::size_t MOST = std::numeric_limits<std::size_t>::max();
        if constexpr (!KEEPS_HASH)
            return keys > MOST / 4 ? MOST
                                   : std::max(MIN_SLOTS, (keys / 2 + 1) * 3);
        if (keys <= most_keys(MOST_SPARSE_SLOTS))
            return std::max(MIN_SLOTS, std::bit_ceil(SPARSE * keys));
        if (keys > MOST / 4) return MOST;
        return std::max(2 * MOST_SPARSE_SLOTS, std::bit_ceil(2 * keys));
    }
    std::size_t next_slots() const {
        return std::max(MIN_SLOTS, 2 * slots_.size());
    }
    static dstd::Error refusal(std::size_t slots) {
        return dstd::no_memory(dstd::bits::mul_sat(slots, sizeof(Slot)));
    }

    /// The slot of `key`, or the free one where it goes.
    template <class Q>
    std::size_t slot_of(const Q& key, std::size_t hash) const {
        const std::size_t count = slots_.size();
        const auto low = static_cast<std::uint32_t>(hash);
        for (std::size_t at = home(hash, count);; at = after(at, count)) {
            const Slot& s = slots_[at];
            if (s.id < 0) return at;
            // Text is compared only when the hashes agree.
            if constexpr (KEEPS_HASH && !std::is_arithmetic_v<K>)
                if (s.hash != low) continue;
            if (s.key == key) return at;
        }
    }

    static void put(dstd::RawBuffer<Slot>& slots, const Slot& added) {
        std::size_t at = home(hash_of(added), slots.size());
        while (slots[at].id >= 0) at = after(at, slots.size());
        slots[at] = added;
    }

    [[nodiscard]] bool try_set_slots(std::size_t count) {
        dstd::RawBuffer<Slot> next;
        if (!next.try_resize(count)) return false;
        for (Slot& s : next) s.id = NEW;
        for (const Slot& s : slots_)
            if (s.id >= 0) put(next, s);
        slots_ = std::move(next);
        return true;
    }

    dstd::RawBuffer<Slot> slots_;
    std::size_t used_ = 0;
};

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_KEY_TABLE_H
