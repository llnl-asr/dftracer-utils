// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_STORE_WAIT_ROUND_H
#define DFTRACER_UTILS_STORE_WAIT_ROUND_H

#include <dftracer/utils/coro/async_event.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/memory/detail/manager.h>

#include <utility>

namespace dftracer::utils::store::engine {

/// The tasks that wait for the next time a state guarded by a mutex changes.
/// Call both members with that mutex held. The thread that ends a round sets
/// its event after the unlock, so it can be the last to hold the event and
/// touches nothing that a waiter may free.
class WaitRound {
   public:
    using Event = dstd::SharedPtr<coro::AsyncEvent>;

    /// The event of the round that runs now.
    Event join() {
        if (!event_) {
            // It can outlive the pool of the caller.
            memory::detail::Scope general(
                memory::detail::Manager::get().general());
            event_ = dstd::make_shared<coro::AsyncEvent>();
        }
        return event_;
    }

    /// Ends the round. Null when nobody waits.
    [[nodiscard]] Event end() noexcept { return std::exchange(event_, {}); }

   private:
    Event event_;
};

}  // namespace dftracer::utils::store::engine

#endif  // DFTRACER_UTILS_STORE_WAIT_ROUND_H
