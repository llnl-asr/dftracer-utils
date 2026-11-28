// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_MEMORY_BLOCK_MAILBOX_H
#define DFTRACER_UTILS_TESTS_MEMORY_BLOCK_MAILBOX_H

#include <cstddef>
#include <mutex>

namespace memory_test {

/// A heap block, the size asked for and the tag its bytes were filled with.
struct Block {
    void* p;
    std::size_t size;
    unsigned char tag;
};

/// Blocks that one thread hands to another through a @p Queue of them. The test
/// picks the queue, whose memory must stay outside the heap under test.
template <class Queue>
class Mailbox {
   public:
    void push(const Block& b) {
        std::lock_guard<std::mutex> lock(mutex_);
        queue_.push_back(b);
    }
    /// False when no block waits.
    bool pop(Block& out) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) return false;
        out = queue_.front();
        queue_.pop_front();
        return true;
    }

   private:
    std::mutex mutex_;
    Queue queue_;
};

}  // namespace memory_test

#endif  // DFTRACER_UTILS_TESTS_MEMORY_BLOCK_MAILBOX_H
