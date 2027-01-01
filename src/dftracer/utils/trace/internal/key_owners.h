// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TRACE_INTERNAL_KEY_OWNERS_H
#define DFTRACER_UTILS_TRACE_INTERNAL_KEY_OWNERS_H

#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::trace::internal {

/// Finds the values of one record that lose their flattened key. A value is a
/// key and the steps to it: the offsets at which its member names and list
/// steps end. At each key on the way, the value a path walk such as
/// JsonValue::at_column reaches first owns the key: of two ways that differ,
/// the one whose first other step is the shorter name. A value that passes a
/// key another way than its owner loses, so what loses a key leaves nothing
/// below it.
class KeyOwners {
   public:
    void clear() {
        entries_.clear();
        ends_.clear();
    }

    /// Adds the value at `key`, which must live until settle() returns; its
    /// steps follow with step(), the last one at the end of `key`.
    void add(dstd::StringView key) { entries_.push_back({key, ends_.size()}); }
    void step(std::size_t end) {
        ends_.push_back(static_cast<std::uint32_t>(end));
    }

    /// The places, in the order of add(), of the values that lose. The view
    /// lives until the next call.
    dstd::Span<const std::size_t> settle();

   private:
    struct Entry {
        dstd::StringView key;
        std::size_t ends_at;
    };
    // The key an entry owns, up to its step `step`.
    struct Owned {
        dstd::StringView key;
        std::size_t entry;
        std::size_t step;
    };

    dstd::Span<const std::uint32_t> ends(std::size_t entry) const;
    bool take(std::size_t entry);
    const Owned* find(dstd::StringView key) const;
    void forget();

    dstd::Vector<Entry> entries_;
    dstd::Vector<std::uint32_t> ends_;
    dstd::Vector<Owned> owned_;
    dstd::HashMap<dstd::StringView, std::size_t> owned_at_;
    dstd::Vector<std::size_t> order_;
    dstd::Vector<std::size_t> lost_;
};

}  // namespace dftracer::utils::trace::internal

#endif  // DFTRACER_UTILS_TRACE_INTERNAL_KEY_OWNERS_H
