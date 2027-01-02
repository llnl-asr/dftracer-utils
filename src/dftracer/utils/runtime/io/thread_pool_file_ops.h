// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_THREAD_POOL_FILE_OPS_H
#define DFTRACER_UTILS_RUNTIME_IO_THREAD_POOL_FILE_OPS_H

#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/io_thread_pool.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

/// Runs the system call of @p op on the calling thread. Gives the value for
/// @ref IoOp::result and stores a new handle in @p op.
std::int64_t run_blocking(IoOp& op) noexcept;

/// As @ref run_blocking, on a thread of @p pool, whose cancel ends a wait for a
/// peer.
std::int64_t run_until_cancel(IoOp& op, IoThreadPool& pool) noexcept;

/// Ends each call of @ref run_until_cancel that waits for a peer and does not
/// look at @p pool by itself. Call it after @ref IoThreadPool::cancel.
void end_blocking_calls(const IoThreadPool& pool) noexcept;

/// Runs each operation as a blocking call on a thread pool. The thread pool
/// backends add their reactor bits to it (start, stop, name, event loop).
class ThreadPoolFileOps : public IoBackend {
   public:
    explicit ThreadPoolFileOps(std::size_t pool_size = 4,
                               unsigned batch_threshold = 0,
                               IoPoolOptions pool_options = {});

    void submit(IoOp& op) override;

    /// Thread-pool backends complete via callbacks; nothing to reap.
    std::size_t poll(int timeout_ms) override;

    /// Flush pending batched submissions.
    int flush() override;

    std::size_t in_flight() const override { return pool_.tracked(); }

    bool grow_threads(std::size_t threads, bool eager) override {
        pool_.grow(threads, eager);
        return true;
    }

    /// Reads, accepts and sends that wait on a peer end with -ECANCELED, or
    /// with the byte count of a part, whatever timeout or low-water mark the
    /// socket has. Futex waits, waitid and connect run to their own end, as do
    /// operations that need no peer. These can block until a peer acts: an open
    /// of a named pipe with no other end, a write to a full pipe, a sendfile to
    /// a socket, a splice with a socket, a splice or a tee whose room another
    /// writer takes, a peek or a recvmsg that waits for every byte, and what
    /// loses the data of a pipe or a connection to another process or through
    /// another descriptor.
    void cancel_pending() override;

   protected:
    /// Runs @p op on the calling thread of the pool and completes it.
    void execute(IoOp& op) noexcept;

    IoThreadPool pool_;
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_THREAD_POOL_FILE_OPS_H
