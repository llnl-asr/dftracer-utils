// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_WINDOWS_BACKEND_H
#define DFTRACER_UTILS_RUNTIME_IO_WINDOWS_BACKEND_H

#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/runtime/io/completion_port_windows.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/io_ring_windows.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

/// Whether the workers of a backend read and write through I/O rings.
enum class RingUse : std::uint8_t { None, EachWorker };

/// Sends reads and writes at an offset through the I/O ring of the worker that
/// submits them, what a socket does through the completion port, and all the
/// rest to the thread pool.
class WindowsBackend final : public ThreadPoolFileOps {
   public:
    /// Rings need @ref WorkerRings::is_available.
    WindowsBackend(RingUse ring_use, std::size_t pool_size,
                   unsigned batch_threshold, IoPoolOptions pool_options);
    ~WindowsBackend() override { stop(); }

    dstd::Result<void> start() override;
    void stop() override;

    void submit(IoOp& op) override;
    int flush() override;
    std::size_t poll(int timeout_ms) override;
    std::size_t in_flight() const override;
    void cancel_pending() override;

    void attach_thread() override;
    void detach_thread() override;
    void* prepare_park() override { return rings_.prepare_park(); }
    void park(void* token, std::int64_t timeout_ms) override {
        rings_.park(token, timeout_ms);
    }
    void unpark(void* token) noexcept override { WorkerRings::unpark(token); }
    void finish_park(void* token) override { rings_.finish_park(token); }

    dstd::String name() const override;

   private:
    RingUse ring_use_;
    // Of the pool and the port together, as each can start work on the other.
    std::atomic<std::size_t> off_ring_{0};
    WorkerRings rings_;
    PortUser port_user_{off_ring_};
    PortLease port_;
};

/// A backend for @p type, or the best one for IoBackendType::Auto. An error for
/// one that Windows lacks, and for IoBackendType::IoRing without @p has_rings.
dstd::Result<dstd::UniquePtr<IoBackend>> make_windows_backend(
    IoBackendType type, bool has_rings, std::size_t pool_size,
    unsigned batch_threshold, IoPoolOptions pool_options);

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_WINDOWS_BACKEND_H
