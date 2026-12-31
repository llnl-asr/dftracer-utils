// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/runtime/io/socket_calls_windows.h>
#include <dftracer/utils/runtime/io/windows_backend.h>

namespace dftracer::utils::runtime::io {

WindowsBackend::WindowsBackend(RingUse ring_use, std::size_t pool_size,
                               unsigned batch_threshold,
                               IoPoolOptions pool_options)
    : ThreadPoolFileOps(pool_size, batch_threshold, pool_options),
      ring_use_(ring_use) {}

dstd::Result<void> WindowsBackend::start() {
    if (port_.is_taken()) return {};
    if (auto started = pool_.start(); !started) return started;
    port_user_.is_cancelling.store(false, std::memory_order_seq_cst);
    auto leased = port_.take(port_user_);
    if (!leased) pool_.stop();
    return leased;
}

void WindowsBackend::stop() {
    port_.release();
    pool_.stop();
    // Every worker has detached.
    rings_.clear();
}

void WindowsBackend::submit(IoOp& op) {
    if (rings_.submit(op)) return;
    if (can_wait_for_peer(op.kind) || op.kind == IoOpKind::Shutdown) {
        port_.submit(op);
        return;
    }
    off_ring_.fetch_add(1, std::memory_order_acq_rel);
    pool_.submit([this, &op] {
        execute(op);
        off_ring_.fetch_sub(1, std::memory_order_acq_rel);
    });
}

// The rings first, as their completions can start work on the pool.
int WindowsBackend::flush() {
    rings_.flush();
    return ThreadPoolFileOps::flush();
}

std::size_t WindowsBackend::poll(int timeout_ms) {
    const std::size_t reaped = rings_.poll();
    return reaped + ThreadPoolFileOps::poll(timeout_ms);
}

std::size_t WindowsBackend::in_flight() const {
    // Two statements, as the sides of a + have no order. Work moves only from
    // what is read first to what is read second.
    const std::size_t on_rings = rings_.in_flight();
    return on_rings + off_ring_.load(std::memory_order_acquire);
}

void WindowsBackend::cancel_pending() {
    rings_.cancel_pending();
    port_.cancel_pending();
    ThreadPoolFileOps::cancel_pending();
}

void WindowsBackend::attach_thread() {
    if (ring_use_ == RingUse::EachWorker) rings_.attach_thread();
}

void WindowsBackend::detach_thread() {
    rings_.detach_thread();
    // What the last completions started waits for a flush.
    ThreadPoolFileOps::flush();
}

dstd::String WindowsBackend::name() const {
    return ring_use_ == RingUse::EachWorker ? "io_ring" : "iocp";
}

dstd::Result<dstd::UniquePtr<IoBackend>> make_windows_backend(
    IoBackendType type, bool has_rings, std::size_t pool_size,
    unsigned batch_threshold, IoPoolOptions pool_options) {
    RingUse ring_use = RingUse::None;
    switch (type) {
        case IoBackendType::Auto:
            if (has_rings) ring_use = RingUse::EachWorker;
            break;
        case IoBackendType::IoRing:
            if (!has_rings)
                return common::make_error<
                    "I/O backend io_ring: this Windows has no I/O ring that "
                    "writes">(common::ErrorCode::InvalidArgument);
            ring_use = RingUse::EachWorker;
            break;
        case IoBackendType::Iocp:
        case IoBackendType::Threadpool:
            break;
        case IoBackendType::IoUring:
        case IoBackendType::EpollThreadpool:
        case IoBackendType::KqueueThreadpool:
            return common::make_error<
                "I/O backend: Windows has only io_ring and iocp">(
                common::ErrorCode::InvalidArgument);
    }
    auto backend = dstd::make_unique<WindowsBackend>(
        ring_use, pool_size, batch_threshold, pool_options);
    DFTRACER_UTILS_LOG_INFO("I/O backend: using {} ({} threads)",
                            backend->name(), pool_size);
    return backend;
}

}  // namespace dftracer::utils::runtime::io
