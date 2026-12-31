// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SYSTEM_TYPES_H
#define DFTRACER_UTILS_RUNTIME_IO_SYSTEM_TYPES_H

#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/runtime/io/backend.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <cstdint>

namespace dftracer::utils::runtime::io {

// A ring send never raises SIGPIPE, so a send on a thread must not either.
#ifdef MSG_NOSIGNAL
constexpr int NO_SIGNAL_FLAG = MSG_NOSIGNAL;
#else
constexpr int NO_SIGNAL_FLAG = 0;
#endif

inline const struct iovec* system_buffers(const IoOp& op) noexcept {
    return reinterpret_cast<const struct iovec*>(op.buffers);
}

inline struct sockaddr* system_address(const IoOp& op) noexcept {
    return op.address == nullptr
               ? nullptr
               : reinterpret_cast<struct sockaddr*>(op.address->bytes);
}

/// Where an accept stores the size of the address, after it offers all the room
/// there is. Null when nobody wants the address.
socklen_t* offer_address_room(IoOp& op) noexcept;

/// The header of an @ref IoOpKind::Sendv.
struct msghdr system_message(const IoOp& op) noexcept;

int system_family(SocketFamily family) noexcept;
/// Without a flag for the mode of the socket.
int system_kind(SocketKind kind) noexcept;
int system_side(ShutdownSide side) noexcept;
int system_flags(MessageFlags flags) noexcept;

/// A new socket, or -1 with errno set. No child process inherits it.
int make_socket(SocketFamily family, SocketKind kind) noexcept;

/// The socket that an accept on the listener of @p op takes, or -1 with errno
/// set. It blocks and no child process inherits it.
int accept_socket(IoOp& op) noexcept;

/// The open(2) flags of @p options, or -EINVAL for what an
/// @ref IoOpKind::Open refuses.
int system_open_flags(dstd::OpenOptions options) noexcept;

/// Ends an operation that makes a file or a socket: moves the descriptor
/// @p made into @p op and gives 0. A negative @p made comes back as it is.
std::int64_t store_descriptor(IoOp& op, std::int64_t made) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SYSTEM_TYPES_H
