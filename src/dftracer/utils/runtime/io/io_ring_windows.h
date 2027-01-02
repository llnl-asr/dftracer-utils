// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_IO_RING_WINDOWS_H
#define DFTRACER_UTILS_RUNTIME_IO_IO_RING_WINDOWS_H

#include <dftracer/utils/runtime/io/backend.h>
#include <dftracer/utils/runtime/io/worker_slots.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

/**
 * @brief An I/O ring of Windows 11 for each worker of a backend, with the calls
 * of @ref IoBackend.
 *
 * A read of cached data ends inside the @ref flush that starts it, but its
 * completion may run in a later call. Each call on a ring runs under the lock
 * of its slot, or on its owner while the owner parks or leaves, which keeps
 * every other thread out.
 */
class WorkerRings {
   public:
    /// Whether this system has rings that write and that signal an event.
    static bool is_available() noexcept;

    WorkerRings();
    ~WorkerRings();
    WorkerRings(const WorkerRings&) = delete;
    WorkerRings& operator=(const WorkerRings&) = delete;

    void attach_thread();

    /// Returns after every operation on the ring of this thread ended. What a
    /// completion submits meanwhile is refused.
    void detach_thread() noexcept;

    /// Takes a read or write at an offset, or gives false when the operation
    /// has to run elsewhere: it is of another kind, the thread has no ring or
    /// the thread runs a completion of another worker's ring. The new work of
    /// such a completion must show in a count that is read after
    /// @ref in_flight.
    bool submit(IoOp& op) noexcept;

    void flush() noexcept;

    /// Gives the count of operations that ended.
    std::size_t poll() noexcept;

    void* prepare_park() noexcept;
    void park(void* token, std::int64_t timeout_ms) noexcept;
    static void unpark(void* token) noexcept;
    void finish_park(void* token) noexcept;

    /// Operations that @ref submit took and that did not end.
    std::size_t in_flight() const noexcept;

    /// Ends each read or write that is not on a file, such as one of a pipe,
    /// now and later. Holds until @ref clear.
    void cancel_pending() noexcept;

    /// Frees the rings. Every worker must have detached.
    void clear() noexcept;

   private:
    struct WorkerRing;

    WorkerRing* calling_ring() noexcept;

    WorkerSlots<WorkerRing> rings_;
    std::atomic<bool> cancelling_{false};
};

#if DFTRACER_UTILS_TEST_PROBES
/// How many of the next submits fail in place of a call of the system.
extern std::atomic<std::uint32_t> g_ring_submits_to_refuse;
#endif

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_IO_RING_WINDOWS_H
