// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_TRY_RESERVE_H
#define DFTRACER_UTILS_DSTD_TRY_RESERVE_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/allocator.h>
#include <dftracer/utils/memory/detail/heap.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <limits>
#include <utility>

namespace dftracer::utils::dstd {

namespace detail {

/// Tests that the heap can hand out @p bytes now, and gives the block back.
inline Result<void> probe_allocation(std::size_t bytes,
                                     std::size_t align) noexcept {
    void* block = memory::detail::try_allocate(bytes, align);
    if (block == nullptr) return no_memory(bytes);
    memory::detail::deallocate(block, bytes);
    return {};
}

}  // namespace detail

/**
 * @brief Reserves room for @p count elements in @p vec, or reports
 * @ref Condition::OutOfMemory.
 *
 * A plain reserve() or push_back() aborts the process when the heap refuses.
 * Call this once per batch that is sized by its input, then append without
 * further growth. The vector is not changed on failure.
 */
template <class T>
[[nodiscard]] Result<void> try_reserve(Vector<T>& vec, std::size_t count) {
    if (count <= vec.capacity()) return {};
    if (count > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
        return Error::from_format<"cannot allocate {} elements">(
            Condition::OutOfMemory, count);
    }
    const memory::detail::BlockAhead block(count * sizeof(T), alignof(T));
    if (!block.has_room()) return no_memory(count * sizeof(T));
    vec.reserve(count);
    return {};
}

namespace detail {

/// A @ref HashMap or a @ref HashSet. A table of a pool is none: it takes its
/// blocks from that pool, not from the heap that try_reserve() asks.
template <class Table>
concept PlainTable =
    requires { typename Table::bucket_type; } &&
    std::same_as<
        typename Table::allocator_type,
        memory::Allocator<typename Table::value_container_type::value_type>>;

}  // namespace detail

/**
 * @brief Reserves room for @p count entries in @p table, a HashMap or a
 * HashSet, as the vector overload does. The entries that are added up to
 * @p count make it grow no more.
 */
template <detail::PlainTable Table>
[[nodiscard]] Result<void> try_reserve(Table& table, std::size_t count) {
    using Entry = typename Table::value_container_type::value_type;
    using Bucket = typename Table::bucket_type;
    constexpr std::size_t FEWEST_BUCKETS = 4;
    const auto too_many = [&]() -> Error {
        return Error::from_format<"cannot allocate {} elements">(
            Condition::OutOfMemory, count);
    };
    if (count > table.max_size()) return too_many();
    const std::size_t most = std::max(count, table.size());
    if (most == 0) return {};
    std::size_t buckets = std::max(table.bucket_count(), FEWEST_BUCKETS);
    while (static_cast<std::size_t>(static_cast<float>(buckets) *
                                    table.max_load_factor()) < most) {
        // The table would look for a size past its largest one.
        if (buckets >= table.max_bucket_count()) return too_many();
        buckets *= 2;
    }
    const std::size_t entry_bytes =
        count <= table.values().capacity() ? 0 : count * sizeof(Entry);
    const std::size_t bucket_bytes =
        buckets == table.bucket_count() ? 0 : buckets * sizeof(Bucket);
    if (entry_bytes + bucket_bytes == 0) return {};
    const memory::detail::BlockAhead entries(entry_bytes, alignof(Entry));
    const memory::detail::BlockAhead heads(bucket_bytes, alignof(Bucket));
    if (!entries.has_room() || !heads.has_room())
        return no_memory(entry_bytes + bucket_bytes);
    table.reserve(count);
    return {};
}

/// Room in @p table for one entry more, as the table makes it: the list of the
/// entries and the buckets each double alone, when they are full.
template <detail::PlainTable Table>
[[nodiscard]] Result<void> try_reserve_next(Table& table) {
    const std::size_t next = table.size() + 1;
    const std::size_t held = table.values().capacity();
    if (next > held) {
        // With each bucket in use, twice the entries fit in the buckets.
        const float factor = table.max_load_factor();
        table.max_load_factor(1.0F);
        Result<void> doubled = try_reserve(table, std::max(next, 2 * held));
        table.max_load_factor(factor);
        DFTRACER_UTILS_TRY_VOID(std::move(doubled));
    }
    return try_reserve(table, next);
}

/// Like the vector overload, for @p count characters and the NUL. The check is
/// made before the text grows, so a request of another thread between the two
/// can still make the growth end the process.
[[nodiscard]] inline Result<void> try_reserve(String& text, std::size_t count) {
    if (count <= text.capacity()) return {};
    if (count >= std::numeric_limits<std::size_t>::max() / sizeof(char)) {
        return Error::from_format<"cannot allocate {} characters">(
            Condition::OutOfMemory, count);
    }
    DFTRACER_UTILS_TRY_VOID(
        detail::probe_allocation((count + 1) * sizeof(char), alignof(char)));
    // A block that grows in place of an old one can take two times the old one.
    String bigger(text.get_allocator());
    bigger.reserve(count);
    bigger.append(text);
    text.swap(bigger);
    return {};
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_TRY_RESERVE_H
