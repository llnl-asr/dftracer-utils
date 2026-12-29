// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_CORO_DETAIL_PARKED_H
#define DFTRACER_UTILS_CORO_DETAIL_PARKED_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/ptr_hash.h>
#include <dftracer/utils/dstd/string.h>

#include <atomic>
#include <coroutine>
#include <cstddef>
#include <mutex>
#include <type_traits>
#include <utility>

namespace dftracer::utils::coro {
class Executor;
}  // namespace dftracer::utils::coro

namespace dftracer::utils::coro::detail {

/// Wakes one parked waiter with a cancelled status. Called with a registry
/// shard lock held, possibly concurrently with the awaitable's own wake path,
/// so it must wake the waiter exactly once, and not call park()/unpark(). It
/// must only try-lock the awaitable's lock, unless no holder of that lock ever
/// calls park()/unpark(). Returns true to be called again soon: the lock is
/// busy, or the waiter has registered and not published its wait yet. False
/// once the waiter wakes, by this or by another party, or ignores cancels.
using ParkCancelFn = bool (*)(void* waiter) noexcept;

/// The task that is suspending now, so a registry can tell later that it was
/// cancelled. Valid while its node is registered.
struct ParkOwnerOps {
    bool (*cancel_requested)(const void*) noexcept;
    /// Ends the suspended task as cancelled, so the frame never resumes, and
    /// returns true; returns false for a task that must resume, such as one
    /// that holds a scope. Null for an owner that cannot be stopped.
    bool (*stop)(const void*) noexcept;
    /// True for a task that must resume at a cancelled wait, such as one that
    /// holds a scope.
    bool (*refuses_stop)(const void*) noexcept;
    /// Ends the suspended task with the error, so the frame never resumes, and
    /// returns true after it moved the error out. Returns false, and leaves
    /// the error, for a task that must resume. Null for an owner that cannot
    /// end with an error.
    bool (*fail)(const void*, dstd::Error&) noexcept {nullptr};
};

struct ParkOwner {
    const void* promise;
    const ParkOwnerOps* ops;
};

static_assert(sizeof(ParkOwner) == 2 * sizeof(void*),
              "ParkOwner is copied on every suspend");

template <typename Promise>
bool promise_cancel_requested(const void* promise) noexcept {
    return static_cast<const Promise*>(promise)->cancel_requested();
}

template <typename Promise>
bool promise_refuses_stop(const void* promise) noexcept {
    return static_cast<const Promise*>(promise)->refuses_stop();
}

template <typename Promise>
bool promise_stop(const void* promise) noexcept {
    auto* p = const_cast<Promise*>(static_cast<const Promise*>(promise));
    if (p->refuses_stop()) return false;
    p->finish_cancelled();
    return true;
}

template <typename Promise>
bool promise_fail(const void* promise, dstd::Error& error) noexcept {
    auto* p = const_cast<Promise*>(static_cast<const Promise*>(promise));
    return p->propagate_error(std::move(error));
}

template <typename Promise>
constexpr auto promise_fail_op() noexcept {
    if constexpr (requires(Promise& p, dstd::Error& e) {
                      p.propagate_error(std::move(e));
                  }) {
        return &promise_fail<Promise>;
    } else {
        return nullptr;
    }
}

template <typename Promise>
inline constexpr ParkOwnerOps STOPPABLE_OWNER_OPS{
    &promise_cancel_requested<Promise>, &promise_stop<Promise>,
    &promise_refuses_stop<Promise>, promise_fail_op<Promise>()};

template <typename Promise>
inline constexpr ParkOwnerOps CANCEL_ONLY_OWNER_OPS{
    &promise_cancel_requested<Promise>, nullptr, nullptr};

/// The owner of the suspend running on this thread. In a source file, so every
/// library sees one thread local.
ParkOwner current_park_owner() noexcept;

/// Notes that a waiter parked after its task was cancelled.
void note_park_after_cancel() noexcept;

/// Names the owner of a suspend. An empty owner keeps a waiter out of the
/// cancel sweep, for a wait that ignores cancels. A cancel can come after the
/// wait checked for it and before the park, and no sweep then sees the waiter.
/// So the end of this scope sweeps again. It reads only thread locals, since
/// the frame can run by then.
class ParkOwnerScope {
   public:
    explicit ParkOwnerScope(ParkOwner owner) noexcept;
    ~ParkOwnerScope();
    ParkOwnerScope(const ParkOwnerScope&) = delete;
    ParkOwnerScope& operator=(const ParkOwnerScope&) = delete;

   private:
    ParkOwner saved_;
};

template <typename Handle>
ParkOwner park_owner_of(Handle h) noexcept {
    using Promise = std::remove_reference_t<decltype(h.promise())>;
    if constexpr (requires {
                      h.promise().finish_cancelled();
                      h.promise().refuses_stop();
                  }) {
        return {&h.promise(), &STOPPABLE_OWNER_OPS<Promise>};
    } else if constexpr (requires { h.promise().cancel_requested(); }) {
        return {&h.promise(), &CANCEL_ONLY_OWNER_OPS<Promise>};
    } else {
        return {};
    }
}

class ParkNode;

/// Ends the task that parked `node` as cancelled, so the waiter never resumes:
/// a job on the node's executor (in place when it has none) takes the node out
/// of the registry and then ends the task. The waiter is already out of its
/// awaitable's queue. Returns false, and does nothing, when the task cannot
/// stop; the caller then resumes the waiter. Touches nothing of the waiter
/// after it returns true, since its frame can be gone.
bool stop_parked(ParkNode& node) noexcept;

/// As @ref stop_parked, for the task `owner` names in a wait that is not
/// parked.
bool stop_task(Executor* executor, ParkOwner owner) noexcept;

/// As @ref stop_task, but ends the task with `error`, and keeps `error` when it
/// returns false.
bool fail_task(Executor* executor, ParkOwner owner,
               dstd::Error&& error) noexcept;

/// Continues the waiter `handle` of a wait that ended with an error: ends its
/// task through @ref fail_task, or resumes it when the task cannot end, and
/// the wait then ends the process. The job that ends the task takes `node` out
/// of the registry first.
void fail_or_continue(Executor* executor, ParkNode& node, ParkOwner owner,
                      std::coroutine_handle<> handle,
                      dstd::Error&& error) noexcept;

/// Continues the waiter `handle` of a wait that ended with a stop: ends its
/// task through @ref stop_task, or resumes it when the task cannot stop, and
/// the wait then ends the process. The job that ends the task takes `node` out
/// of the registry first.
void stop_or_continue(Executor* executor, ParkNode& node, ParkOwner owner,
                      std::coroutine_handle<> handle) noexcept;

/// For a cancel callback, after the waiter left its awaitable's queue: ends
/// the owner task through @ref stop_parked, or resumes `handle` when it cannot
/// stop, and the wait then sees the cancel. Touches nothing of the waiter after
/// that, since its frame can be gone by then.
void stop_or_resume(ParkNode& node, std::coroutine_handle<> handle) noexcept;

/// Posts a job to `executor` that calls its wake_cancelled() again.
void sweep_later(Executor* executor) noexcept;

/// Ends the process: a wait was cancelled in a frame that cannot stop, such
/// as one that is not a task. `what` names the wait.
[[noreturn]] void cancelled_unstoppable(dstd::StringView what) noexcept;

/// The registry entry of a coroutine suspended on an awaitable that only
/// another party can finish. A cancel and a shutdown wake the waiter with a
/// cancelled status through it. It is a member of the waiter, so a park needs
/// no memory, and it cannot move, since the registry links it by address. A
/// frame that waits ends only through a wake or a stop: one destroyed before
/// leaves the registry, but can stay in the queue of what it waits for.
class ParkNode {
   public:
    // Most waits never park, so only the flags are set before park().
    ParkNode() noexcept {}
    ~ParkNode() { leave(); }
    ParkNode(const ParkNode&) = delete;
    ParkNode& operator=(const ParkNode&) = delete;

    /// Registers `w` with `exec` for the task that suspends now, see
    /// @ref Executor::park. A null `exec` registers nothing. One node takes one
    /// wait: ends the process when it is parked already.
    void park(Executor* exec, void* w, ParkCancelFn c) noexcept;

    /// Leaves the registry. Blocks while a sweep runs over it, and the node can
    /// be freed after that. Does nothing when no registry holds it.
    void leave() noexcept {
        if (parked_) [[unlikely]]
            unpark();
    }

    /// For the await_resume of a wait: leaves the registry, and ends the
    /// process when the wait was cancelled in a frame that cannot stop.
    void end_wait(dstd::StringView what) noexcept {
        if (!parked_) return;
        unpark();
        if (cancelled) cancelled_unstoppable(what);
    }

    /// Set by @ref park, and kept after the node left.
    ParkCancelFn cancel;
    void* waiter;
    Executor* executor;
    ParkOwner owner;
    /// Set by the cancel callback of the awaitable, cleared by @ref park.
    bool cancelled{false};

   private:
    friend class ParkRegistry;

    void unpark() noexcept;

    /// Written by the registry, with its lock held.
    bool parked_{false};
    ParkNode* prev_;
    ParkNode* next_;
};

/// Cancel callback for a waiter that has a `cancel_parked()` member.
template <typename Waiter>
bool cancel_parked_thunk(void* self) noexcept {
    return static_cast<Waiter*>(self)->cancel_parked();
}

/// A first-in first-out list threaded through the `Next` member of its nodes.
/// The caller holds the lock that guards `head` and `tail`.
template <auto Next, typename Node>
void fifo_push(Node*& head, Node*& tail, Node* node) noexcept {
    node->*Next = nullptr;
    if (tail) {
        tail->*Next = node;
    } else {
        head = node;
    }
    tail = node;
}

/// Unlinks `node`. False when it is not in the list.
template <auto Next, typename Node>
bool fifo_remove(Node*& head, Node*& tail, Node* node) noexcept {
    Node* prev = nullptr;
    for (Node* curr = head; curr; prev = curr, curr = curr->*Next) {
        if (curr != node) continue;
        if (prev) {
            prev->*Next = curr->*Next;
        } else {
            head = curr->*Next;
        }
        if (tail == curr) tail = prev;
        node->*Next = nullptr;
        return true;
    }
    return false;
}

/// Unlinks and returns the first node, or null.
template <auto Next, typename Node>
Node* fifo_pop(Node*& head, Node*& tail) noexcept {
    Node* node = head;
    if (!node) return nullptr;
    head = node->*Next;
    if (!head) tail = nullptr;
    node->*Next = nullptr;
    return node;
}

/// The waiters of one executor. Thread-safe.
class ParkRegistry {
   public:
    ParkRegistry() = default;
    /// Lets go of the waiters that never left, such as one whose stop job was
    /// destroyed, so they can end after the executor is gone.
    ~ParkRegistry() {
        for (Shard& s : shards_) {
            std::lock_guard<std::mutex> lock(s.mutex);
            for (ParkNode* n = s.head; n;) {
                std::exchange(n, n->next_)->parked_ = false;
            }
        }
    }
    ParkRegistry(const ParkRegistry&) = delete;
    ParkRegistry& operator=(const ParkRegistry&) = delete;

    void park(ParkNode& n) noexcept {
        Shard& s = shard_of(n);
        std::lock_guard<std::mutex> lock(s.mutex);
        // Under the lock: two threads can park one node at once, and a node
        // linked to itself never lets a sweep end.
        if (n.parked_) dstd::fatal("coro: two waits on one awaitable at once");
        n.parked_ = true;
        n.prev_ = nullptr;
        n.next_ = s.head;
        if (s.head) s.head->prev_ = &n;
        s.head = &n;
        s.size.store(s.size.load(std::memory_order_relaxed) + 1,
                     std::memory_order_release);
        // Pairs with the fence in cancel_requested_waiters(): that sweep sees
        // this waiter, or the check below sees the cancel.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (n.owner.promise && n.owner.ops->cancel_requested(n.owner.promise)) {
            note_park_after_cancel();
        }
    }

    /// Removes `n`. Blocks while a sweep runs over the same shard, so the sweep
    /// never reads a node that is gone. `n` can be freed after it.
    void unpark(ParkNode& n) noexcept {
        Shard& s = shard_of(n);
        std::lock_guard<std::mutex> lock(s.mutex);
        if (n.prev_) {
            n.prev_->next_ = n.next_;
        } else {
            s.head = n.next_;
        }
        if (n.next_) n.next_->prev_ = n.prev_;
        n.parked_ = false;
        s.size.store(s.size.load(std::memory_order_relaxed) - 1,
                     std::memory_order_release);
    }

    /// Wakes every registered waiter. A waiter leaves the registry when its
    /// frame resumes.
    void cancel_all() noexcept {
        for (Shard& s : shards_) {
            if (s.size.load(std::memory_order_acquire) == 0) continue;
            std::lock_guard<std::mutex> lock(s.mutex);
            for (ParkNode* n = s.head; n; n = n->next_) {
                n->cancel(n->waiter);
            }
        }
    }

    /// Wakes the waiters of cancelled tasks. True when a callback asks for
    /// another call: the caller then posts @ref sweep_later and does not wait,
    /// since its own thread can be the one that keeps the waiter busy.
    [[nodiscard]] bool cancel_requested_waiters() noexcept {
        // Pairs with the fence in park().
        std::atomic_thread_fence(std::memory_order_seq_cst);
        bool again = false;
        for (Shard& s : shards_) {
            if (s.size.load(std::memory_order_acquire) == 0) continue;
            std::lock_guard<std::mutex> lock(s.mutex);
            for (ParkNode* n = s.head; n; n = n->next_) {
                if (n->owner.promise == nullptr ||
                    !n->owner.ops->cancel_requested(n->owner.promise)) {
                    continue;
                }
                again |= n->cancel(n->waiter);
            }
        }
        return again;
    }

    /// Waiters registered now. Takes no lock.
    std::size_t size() const noexcept {
        std::size_t n = 0;
        for (const Shard& s : shards_) {
            n += s.size.load(std::memory_order_acquire);
        }
        return n;
    }

   private:
    static constexpr std::size_t SHARDS = 16;

    struct alignas(64) Shard {
        std::mutex mutex;
        ParkNode* head = nullptr;
        std::atomic<std::size_t> size{0};
    };

    Shard& shard_of(const ParkNode& n) noexcept {
        return shards_[dstd::PtrHash{}(&n) % SHARDS];
    }

    Shard shards_[SHARDS];
};

}  // namespace dftracer::utils::coro::detail

#endif  // DFTRACER_UTILS_CORO_DETAIL_PARKED_H
