// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_ARTIFACT_ROOM_H
#define DFTRACER_UTILS_ARTIFACT_ROOM_H

#include <dftracer/utils/dstd/buffer_room.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/detail/pool_access.h>
#include <dftracer/utils/memory/pool.h>

#include <cstddef>

namespace dftracer::utils::artifact::detail {

/// The memory of one holder, which the budget of the process counts as long as
/// this lives. It belongs to the root pool, so it can outlive a query.
class Room {
   public:
    /// Runs @p allocate, which takes @p bytes, when the budget has them.
    template <class Allocate>
    bool take(std::size_t bytes, Allocate allocate) {
        memory::Reservation promise = memory::root_pool().try_reserve(bytes);
        return settle(promise, bytes, allocate);
    }

    /// As @ref take, but only the hard limit of the process says no.
    template <class Allocate>
    bool take_past_budget(std::size_t bytes, Allocate allocate) {
        memory::Reservation promise =
            memory::detail::PoolAccess::reserve_past_budget(memory::root_pool(),
                                                            bytes);
        return settle(promise, bytes, allocate);
    }

    /// Counts @p bytes that the caller allocates next, past the budget, or
    /// gives OutOfMemory at the hard limit.
    dstd::Result<void> need(std::size_t bytes, dstd::StringView what) {
        if (!take_past_budget(bytes, [] {}))
            return dstd::no_memory(what, bytes);
        return {};
    }

    /// Counts @p bytes that the caller holds, when the budget has them.
    bool try_count(std::size_t bytes) {
        return take(bytes, [] {});
    }

    void give_back(std::size_t bytes) {
        memory::detail::PoolAccess::give_back(held_, bytes);
    }

    std::size_t bytes() const { return held_.bytes(); }

   private:
    template <class Allocate>
    bool settle(memory::Reservation& promise, std::size_t bytes,
                Allocate& allocate) {
        if (!promise) return false;
        allocate();
        memory::detail::PoolAccess::to_held(held_, promise, bytes);
        return true;
    }

    memory::detail::HeldCharge held_;
};

}  // namespace dftracer::utils::artifact::detail

#endif  // DFTRACER_UTILS_ARTIFACT_ROOM_H
