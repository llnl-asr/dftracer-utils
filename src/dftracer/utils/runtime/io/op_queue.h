// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_OP_QUEUE_H
#define DFTRACER_UTILS_RUNTIME_IO_OP_QUEUE_H

#include <dftracer/utils/runtime/io/backend.h>

#include <atomic>

namespace dftracer::utils::runtime::io {

/// Operations in the order they came, linked through @ref IoOp::next. For one
/// thread.
class OpQueue {
   public:
    bool empty() const noexcept { return head_ == nullptr; }

    /// The oldest one, or null.
    IoOp* front() const noexcept { return head_; }

    void push(IoOp& op) noexcept {
        op.next = nullptr;
        link(op, op);
    }

    /// Takes the oldest one out. There must be one.
    IoOp& pop() noexcept {
        IoOp& op = *head_;
        head_ = op.next;
        if (head_ == nullptr) tail_ = nullptr;
        return op;
    }

    /// Moves all of @p later to the end.
    void append(OpQueue& later) noexcept {
        if (later.empty()) return;
        link(*later.head_, *later.tail_);
        later.head_ = later.tail_ = nullptr;
    }

   private:
    friend class IncomingOps;

    void link(IoOp& first, IoOp& last) noexcept {
        if (tail_ == nullptr) {
            head_ = &first;
        } else {
            tail_->next = &first;
        }
        tail_ = &last;
    }

    IoOp* head_ = nullptr;
    IoOp* tail_ = nullptr;
};

/// Operations that any thread hands to one owner thread.
class IncomingOps {
   public:
    /// Sequentially consistent, as is a @ref take and @ref empty, so a push and
    /// a flag of the owner can be told apart in time. Gives whether it was
    /// empty before.
    bool push(IoOp& op) noexcept {
        IoOp* head = newest_.load(std::memory_order_relaxed);
        do {
            op.next = head;
        } while (!newest_.compare_exchange_weak(
            head, &op, std::memory_order_seq_cst, std::memory_order_relaxed));
        return head == nullptr;
    }

    bool empty() const noexcept {
        return newest_.load(std::memory_order_seq_cst) == nullptr;
    }

    /// Moves all of them to the end of @p queue, the oldest first.
    void take(OpQueue& queue) noexcept {
        IoOp* op = newest_.exchange(nullptr, std::memory_order_seq_cst);
        if (op == nullptr) return;
        IoOp& last = *op;
        IoOp* first = nullptr;
        while (op != nullptr) {
            IoOp* const older = op->next;
            op->next = first;
            first = op;
            op = older;
        }
        queue.link(*first, last);
    }

   private:
    std::atomic<IoOp*> newest_{nullptr};
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_OP_QUEUE_H
