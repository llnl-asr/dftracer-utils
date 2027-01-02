// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_COMPLETION_PORT_WINDOWS_H
#define DFTRACER_UTILS_RUNTIME_IO_COMPLETION_PORT_WINDOWS_H

#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/runtime/io/backend.h>

#include <atomic>
#include <cstddef>

namespace dftracer::utils::runtime::io {

/// What the completion port knows of a backend. It outlives the operations that
/// the backend submits.
struct PortUser {
    explicit PortUser(std::atomic<std::size_t>& count) noexcept
        : in_flight(count) {}

    /// Sticky. The backend clears it before it takes a lease again.
    std::atomic<bool> is_cancelling{false};
    /// Goes up in a submit and down after the callback returned.
    std::atomic<std::size_t>& in_flight;
};

/// A share of the one completion port of the process, whose thread starts,
/// cancels and ends socket operations. The thread runs while there is a lease.
/// The port is never closed, because a socket keeps its port for life.
///
/// A socket that the library did not make must take overlapped calls, belong to
/// no other port and have no notification mode set, since with
/// FILE_SKIP_COMPLETION_PORT_ON_SUCCESS the end of an operation gets lost. Its
/// owner starts no overlapped call on it after its first operation here.
class PortLease {
   public:
    PortLease() = default;
    PortLease(const PortLease&) = delete;
    PortLease& operator=(const PortLease&) = delete;
    ~PortLease() { release(); }

    /// Starts the thread for the first lease. @p user stays valid until
    /// @ref release. An error when it is taken already.
    dstd::Result<void> take(PortUser& user);

    bool is_taken() const noexcept { return user_ != nullptr; }

    /// Call it when nothing of the user is in flight, and not from a callback.
    /// The last lease ends the thread. Does nothing without a lease.
    void release() noexcept;

    /// Takes any kind that @ref start_socket_op runs, from any thread. The
    /// callback runs on the thread of the port.
    void submit(IoOp& op) noexcept;

    /// Ends each operation of the user that waits for a peer with -ECANCELED or
    /// with the bytes it has, and each later one.
    void cancel_pending() noexcept;

   private:
    PortUser* user_ = nullptr;
};

/// Ends the receives on the port whose socket has its receives shut. Call it
/// after an @ref IoOpKind::Shutdown that did not run on the port.
void end_shut_receives() noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_COMPLETION_PORT_WINDOWS_H
