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

/// Drops what the thread pool remembers of the descriptor @p fd. Call it for a
/// new one that no operation made.
void forget_fd_kind(int fd) noexcept;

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

    /// Reads, accepts and sends that wait on a peer complete with -ECANCELED;
    /// operations that finish by themselves run to the end. So do futex waits
    /// and waitid, which have no descriptor to poll, and connect, which ends at
    /// the kernel's timeout. A splice or tee that loses its ready end to
    /// another thread after the wait can block until a peer acts.
    void cancel_pending() override { pool_.cancel(); }

   protected:
    IoThreadPool pool_;

   private:
    void execute(IoOp& op) noexcept;
};

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_THREAD_POOL_FILE_OPS_H
