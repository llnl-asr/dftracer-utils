// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_WORKER_SLOTS_H
#define DFTRACER_UTILS_RUNTIME_IO_WORKER_SLOTS_H

#include <dftracer/utils/dstd/memory.h>

#include <atomic>
#include <mutex>
#include <utility>

namespace dftracer::utils::runtime::io {

/// One @p Slot for each worker of a backend. The list only grows until
/// @ref clear, and a worker takes the slot of one that left, so a thread that
/// walks it never reads freed memory.
template <class Slot>
class WorkerSlots {
    struct Node : Slot {
        std::atomic<bool> claimed{false};
        Node* next = nullptr;
        dstd::UniquePtr<Node> owned_next;
    };

   public:
    /// Gives the calling thread a slot.
    void attach() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (Node* node = first_.load(std::memory_order_relaxed);
             node != nullptr; node = node->next) {
            bool expected = false;
            if (node->claimed.compare_exchange_strong(expected, true)) {
                t_own = {this, node};
                return;
            }
        }
        auto made = dstd::make_unique<Node>();
        Node* const node = made.get();
        node->claimed.store(true, std::memory_order_relaxed);
        node->next = first_.load(std::memory_order_relaxed);
        node->owned_next = std::move(owned_);
        owned_ = std::move(made);
        first_.store(node, std::memory_order_release);
        t_own = {this, node};
    }

    /// The slot of the calling thread, or null.
    Slot* own() const noexcept {
        return t_own.slots == this ? t_own.node : nullptr;
    }

    /// Takes the slot from the calling thread, which still uses it until
    /// @ref give_back. Null when it has none.
    Slot* leave() noexcept {
        Slot* const slot = own();
        if (slot != nullptr) t_own = {};
        return slot;
    }

    void give_back(Slot& slot) noexcept {
        static_cast<Node&>(slot).claimed.store(false,
                                               std::memory_order_release);
    }

    /// Calls @p visit(slot) for each slot, claimed or not. Any thread.
    template <class Visit>
    void for_each(Visit visit) const {
        for (Node* node = first_.load(std::memory_order_acquire);
             node != nullptr; node = node->next)
            visit(static_cast<Slot&>(*node));
    }

    /// Frees the slots. No thread may use one any more.
    void clear() noexcept {
        first_.store(nullptr, std::memory_order_release);
        // Iterative, as the chain can be long.
        dstd::UniquePtr<Node> nodes = std::move(owned_);
        while (nodes) nodes = std::move(nodes->owned_next);
    }

   private:
    struct Own {
        const WorkerSlots* slots = nullptr;
        Node* node = nullptr;
    };
    static inline thread_local Own t_own;

    std::mutex mutex_;
    dstd::UniquePtr<Node> owned_;
    std::atomic<Node*> first_{nullptr};
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_WORKER_SLOTS_H
