// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_MEMORY_DETAIL_POOL_ACCESS_H
#define DFTRACER_UTILS_MEMORY_DETAIL_POOL_ACCESS_H

#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/memory/pool.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::memory::detail {

/// The engine's door to the members of Pool that users do not see.
struct PoolAccess {
    static Reservation reserve(Pool& p, std::size_t bytes) noexcept {
        return p.reserve(bytes);
    }
    static Status grow(Reservation& r, std::size_t bytes) noexcept {
        return r.grow(bytes);
    }
    /// As grow(), for the holder of @p own: what that slot offers counts
    /// toward a shortfall first and is not asked for, as the holder gives it
    /// back when the grow is refused. Only the rest is asked of the others.
    static Status grow(Reservation& r, std::size_t bytes,
                       const ReclaimSlot& own) noexcept {
        return r.grow(bytes, own);
    }
    static Status try_grow(Reservation& r, std::size_t bytes) noexcept {
        return r.try_grow(bytes);
    }
    static std::size_t take_from(Reservation& r, Reservation& other,
                                 std::size_t bytes) noexcept {
        return r.take_from(other, bytes);
    }

    /// One try to add @p bytes to @p r: it trims nothing and asks nobody.
    static Admit try_once(Reservation& r, std::size_t bytes,
                          AdmitMode mode) noexcept;
    /// Reserves @p bytes past the budget and past the limit of each pool, and
    /// takes room from the caches when the hard cap refuses them. The result is
    /// empty when the cap still does: Pending when a release can end that,
    /// OverCap for a request past the whole cap.
    static Reservation reserve_past_budget(Pool& p, std::size_t bytes) noexcept;
    /// One try past the budget that may take half of the room which the hard
    /// cap keeps for requests that cannot be refused. For a step that frees
    /// memory once it goes on. Empty when that half has no room.
    static Reservation try_reserve_kept(Pool& p, std::size_t bytes) noexcept;
    /// Asks the holders that offer more than @p more_than for what @p refusal
    /// is short of. @p whole is the size that was refused. A request is void
    /// once there is room for it: @ref ReclaimSlot::valid_request. Returns the
    /// bytes asked for.
    static std::size_t ask_others(const Reservation& r, const Admit& refusal,
                                  std::size_t whole, const ReclaimSlot& own,
                                  std::size_t more_than) noexcept;

    /// What the hard cap leaves free now, and in the mode Budget the budget of
    /// the process too, where counted files take room as in a try.
    static std::size_t free_room(AdmitMode mode) noexcept;
    /// What must come back before @p bytes more fit the hard cap.
    static std::size_t shortage(std::size_t bytes) noexcept;

    /// The bytes reserved in @p p and the pools below it, with no rounding. It
    /// takes no lock, so it is off by what changes meanwhile, and it reads the
    /// whole pool table.
    static std::size_t exact_bytes(const Pool& p) noexcept;
    /// Whether @p p is @p above or a pool below it.
    static bool is_within(const Pool& p, const Pool& above) noexcept;

    /// Counts @p bytes that are in memory at @p p, past any limit. A charge
    /// with bytes stays at the pool it has. Stops at MAX_RESERVED.
    static void charge_held(HeldCharge& held, Pool& p,
                            std::size_t bytes) noexcept;
    /// Moves up to @p bytes of @p promise to @p held. The pools count them all
    /// the time, and the hard cap no longer meets them as a promise.
    static void to_held(HeldCharge& held, Reservation& promise,
                        std::size_t bytes) noexcept;
    /// Gives up to @p bytes back.
    static void give_back(HeldCharge& held, std::size_t bytes) noexcept;

    static void raise_limit(Pool& p, std::size_t bytes) noexcept {
        p.raise_limit(bytes);
    }
    /// Only who lacks room under the hard cap asks a holder that keeps to no
    /// budget, which @p has_budget says.
    static ReclaimSlot attach(Pool& p, Reclaimer& reclaimer,
                              bool has_budget = true) {
        return p.attach(reclaimer, has_budget);
    }
    static std::uint16_t id(const Pool& p) noexcept { return p.id(); }
    static std::uint32_t generation(const Pool& p) noexcept {
        return p.generation();
    }
    static std::uint16_t parent(const Pool& p) noexcept { return p.parent(); }
    static std::size_t adopted(const Pool& p) { return p.adopted(); }
    static std::size_t exported(const Pool& p) noexcept { return p.exported(); }
    static void add_exported(Pool& p, std::size_t bytes) noexcept {
        p.add_exported(bytes);
    }
    static void sub_exported(Pool& p, std::size_t bytes) noexcept {
        p.sub_exported(bytes);
    }

    /// What one thread may hold of a pool's bytes and not flush yet.
    static constexpr std::ptrdiff_t UNFLUSHED_PER_THREAD = std::ptrdiff_t{2}
                                                           << 20;
    /// The bytes of @p p itself, not of the pools below, that the threads
    /// flushed: one relaxed load, off by UNFLUSHED_PER_THREAD per thread.
    static std::ptrdiff_t flushed_bytes(const Pool& p) noexcept {
        return p.live_.load(std::memory_order_relaxed);
    }
    /// The bytes of @p p itself with what every thread holds unflushed. Reads
    /// each thread's cache, allocates nothing and writes no peak.
    static std::ptrdiff_t own_bytes(const Pool& p) noexcept;
};

}  // namespace dftracer::utils::memory::detail

#endif  // DFTRACER_UTILS_MEMORY_DETAIL_POOL_ACCESS_H
