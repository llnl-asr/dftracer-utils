// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_BUFFER_ROOM_H
#define DFTRACER_UTILS_DSTD_BUFFER_ROOM_H

#include <dftracer/utils/dstd/bits.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/heap.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>
#include <dftracer/utils/memory/settings.h>

#include <algorithm>
#include <cstddef>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd {

/// The error of a step that got no memory for `bytes`.
inline Error no_memory(StringView step, std::size_t bytes) {
    return Error::from_format<"{}: no memory for {} bytes">(
        Condition::OutOfMemory, step, bytes);
}

/// Whether the caller of the process set a hard limit. Only then is there a
/// reason to compute a bound before a write.
inline bool has_hard_limit() { return memory::explicit_hard_cap() != 0; }

namespace detail {

/// Whether the hard limit has room for `bytes` now, which `room` then holds. A
/// budget alone refuses no write.
inline bool fits(memory::Reservation& room, std::size_t bytes) {
    memory::Pool& pool = memory::detail::current_pool();
    room = pool.try_reserve(bytes);
    if (room) return true;
    if (room.status() == memory::Status::OverCap) return false;
    room = memory::detail::PoolAccess::reserve_past_budget(pool, bytes);
    return static_cast<bool>(room);
}

}  // namespace detail

/// Under a hard limit, asks for `bytes` that allocations which cannot fail
/// take next, and for what the heap rounds them up by, or gives OutOfMemory.
/// Keep `room` until they are made. With no such limit it does nothing.
inline Result<void> admit(memory::Reservation& room, std::size_t bytes,
                          StringView step) {
    if (!has_hard_limit() || bytes == 0) return {};
    const std::size_t rounded =
        bits::add_sat(bytes, bytes / memory::detail::LARGE_BLOCK_STEPS);
    if (!detail::fits(room, rounded)) return no_memory(step, rounded);
    return {};
}

/// Makes `buffer` hold `count` items in the room that a reservation of the
/// caller keeps for them. A refusal leaves `buffer` as it was: memory that
/// nobody asked for took that room.
template <class Buffer>
Result<void> reserve_granted(Buffer& buffer, std::size_t count) {
    const memory::detail::GrantedScope granted;
    if constexpr (requires { buffer.try_reserve(count); })
        return buffer.try_reserve(count);
    else
        return try_reserve(buffer, count);
}

/// Like reserve_granted(), for a caller that got no room: it asks for up to
/// half of what the hard limit keeps back.
template <class Buffer>
Result<void> reserve_kept(Buffer& buffer, std::size_t count, StringView step) {
    const std::size_t bytes =
        bits::mul_sat(count, sizeof(typename Buffer::value_type));
    const auto room = memory::detail::PoolAccess::try_reserve_kept(
        memory::detail::current_pool(),
        bits::add_sat(bytes, bytes / memory::detail::LARGE_BLOCK_STEPS));
    if (!room) return no_memory(step, bytes);
    return reserve_granted(buffer, count);
}

/// An array of `count` items that are not initialized, or OutOfMemory.
template <class T>
Result<UniquePtr<T[]>> try_new_array(std::size_t count, StringView step) {
    static_assert(std::is_trivially_copyable_v<T>);
    const std::size_t bytes = bits::mul_sat(count, sizeof(T));
    memory::Reservation room;
    if (auto admitted = admit(room, bytes, step); !admitted)
        return admitted.error();
    UniquePtr<T[]> items(
        static_cast<T*>(memory::detail::try_allocate(bytes, alignof(T))));
    if (!items) return no_memory(step, bytes);
    return items;
}

/// Like try_new_array(), but it may take the room the hard limit keeps back.
/// For a small first buffer of a fixed size, without which nothing goes on.
template <class T>
Result<UniquePtr<T[]>> try_new_kept_array(std::size_t count, StringView step) {
    static_assert(std::is_trivially_copyable_v<T>);
    const std::size_t bytes = bits::mul_sat(count, sizeof(T));
    UniquePtr<T[]> items(
        static_cast<T*>(memory::detail::try_allocate_kept(bytes, alignof(T))));
    if (!items) return no_memory(step, bytes);
    return items;
}

/// Makes room for `extra` more items after those of `buffer`, so that the
/// append that follows does not allocate, or gives OutOfMemory and leaves
/// `buffer` as it was. With no hard limit the append grows the buffer itself.
template <class Buffer>
Result<void> grow(Buffer& buffer, std::size_t extra, StringView step) {
    using Item = typename Buffer::value_type;
    static_assert(std::is_trivially_copyable_v<Item>);
    const std::size_t size = buffer.size();
    if (buffer.capacity() - size >= extra) [[likely]]
        return {};
    if (!has_hard_limit()) return {};
    const std::size_t need = bits::add_sat(size, extra);
    const std::size_t capacity = buffer.capacity();
    std::size_t bytes = 0;
    // Never by less than an eighth: near the limit each item would move all
    // items before it.
    for (const std::size_t more : {capacity, capacity / 8}) {
        const std::size_t count = std::max(need, bits::add_sat(capacity, more));
        // One more for the NUL of a string.
        bytes =
            bits::mul_sat(bits::add_sat<std::size_t>(count, 1), sizeof(Item));
        memory::Reservation room;
        if (!detail::fits(room, bytes)) continue;
        // A new buffer, because reserve() may take more than it is asked for.
        // try_reserve() also meets the threads that take memory with no
        // reservation.
        Buffer bigger;
        if (!try_reserve(bigger, count)) continue;
        bigger.insert(bigger.end(), buffer.begin(), buffer.end());
        buffer = std::move(bigger);
        return {};
    }
    return no_memory(step, bytes);
}

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_BUFFER_ROOM_H
