// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DOMAINS_SERVER_ANSWER_ROOM_H
#define DFTRACER_UTILS_DOMAINS_SERVER_ANSWER_ROOM_H

// Room for the text of an answer under the hard limit, so that a request that
// gets none ends with an error and not the process. Internal to the server.

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/try_reserve.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

#include <algorithm>
#include <cstddef>
#include <utility>

namespace dftracer::utils::domains::server {

/// The error of `step` when it gets no memory for `bytes`.
inline dstd::Error no_memory(dstd::StringView step, std::size_t bytes) {
    return dstd::Error::from_format<"{}: no memory for {} bytes">(
        dstd::Condition::OutOfMemory, step, bytes);
}

/// Room for one large block of `bytes` in `text`, which is empty, or
/// OutOfMemory.
inline dstd::Result<void> reserve_large(dstd::String& text, std::size_t bytes,
                                        dstd::StringView step) {
    // Held so that two answers do not get the same room. The heap rounds a
    // large block up by at most an eighth.
    const memory::Reservation room =
        memory::detail::current_pool().try_reserve(bytes + bytes / 8);
    // A budget alone refuses no answer, so then only the heap decides.
    if (!room && room.status() == memory::Status::OverCap)
        return no_memory(step, bytes);
    if (!dstd::try_reserve(text, bytes)) return no_memory(step, bytes);
    return {};
}

/// Makes room for `extra` more bytes in `text`, or gives OutOfMemory and leaves
/// `text` as it was.
inline dstd::Result<void> grow(dstd::String& text, std::size_t extra,
                               dstd::StringView step) {
    const std::size_t capacity = text.capacity();
    if (capacity - text.size() >= extra) return {};
    dstd::Result<void> grown;
    // By an eighth when twice the text does not fit.
    for (const std::size_t more : {capacity, capacity / 8}) {
        const std::size_t size = std::max(text.size() + extra, capacity + more);
        // A new text, because reserve() may take more than it is asked for.
        dstd::String bigger;
        grown = reserve_large(bigger, size, step);
        if (!grown) continue;
        bigger.append(text);
        text = std::move(bigger);
        break;
    }
    return grown;
}

/// A copy of `text`, or OutOfMemory.
inline dstd::Result<dstd::String> try_copy(dstd::StringView text,
                                           dstd::StringView step) {
    dstd::String copy;
    if (auto grown = grow(copy, text.size(), step); !grown)
        return grown.error();
    copy.assign(text);
    return copy;
}

/// Makes room for `extra` more texts in `list`, or gives OutOfMemory.
inline dstd::Result<void> grow(dstd::Vector<dstd::String>& list,
                               std::size_t extra, dstd::StringView step) {
    const std::size_t need = list.size() + extra;
    if (need <= list.capacity()) return {};
    const std::size_t count = std::max(need, 2 * list.capacity());
    if (!dstd::try_reserve(list, count))
        return no_memory(step, count * sizeof(dstd::String));
    return {};
}

/// Adds a copy of `text` to `list`, or gives OutOfMemory. The heap rounds some
/// sizes up to twice their bytes, so a sum over many texts would be too low.
inline dstd::Result<void> add_copy(dstd::Vector<dstd::String>& list,
                                   dstd::StringView text,
                                   dstd::StringView step) {
    dstd::String copy;
    if (auto listed = grow(list, 1, step); !listed) return listed;
    if (!dstd::try_reserve(copy, text.size()))
        return no_memory(step, text.size());
    copy.assign(text);
    list.push_back(std::move(copy));
    return {};
}

}  // namespace dftracer::utils::domains::server

#endif  // DFTRACER_UTILS_DOMAINS_SERVER_ANSWER_ROOM_H
