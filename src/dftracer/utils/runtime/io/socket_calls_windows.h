// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SOCKET_CALLS_WINDOWS_H
#define DFTRACER_UTILS_RUNTIME_IO_SOCKET_CALLS_WINDOWS_H

#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/runtime/io/backend.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

/// The most pieces that one @ref IoOpKind::Sendv takes.
inline constexpr std::size_t MAX_SEND_PIECES = 1024;

/// Room for the pieces of one @ref IoOpKind::Sendv in the layout of the system.
/// The system copies them before the start returns, so one room serves every
/// send of a thread.
struct SendPieces {
    alignas(8) std::byte bytes[MAX_SEND_PIECES * 16];
};

/// Starts Winsock at the first call of the process. Gives 0 or a negative
/// errno. Every other call here needs it first, except @ref run_socket_op.
int start_winsock() noexcept;

/// Stores a new socket in @p made, which blocks, takes overlapped calls and is
/// inherited by no child process. Gives 0 or a negative errno.
int make_socket(SocketFamily family, SocketKind kind,
                dstd::NativeSocket& made) noexcept;

/// Does what @ref interrupt promises. An accept that it ends gives -EINVAL, a
/// receive 0 or the bytes it has, a send -EPIPE and a connect -ECONNABORTED.
void interrupt_socket(dstd::NativeSocket socket) noexcept;

/// Whether @ref IoOpKind::Shutdown ended the receives of @p socket.
bool is_receive_over(dstd::NativeSocket socket) noexcept;

/// Whether operations of this kind can wait for a peer. The other kinds end in
/// their start.
bool can_wait_for_peer(IoOpKind kind) noexcept;

/// Starts @p op. True when it runs: its end then comes through @p event, or
/// through the port of the socket when @p event is 0, and the caller passes it
/// to @ref end_socket_op. False when the operation is over and its result set.
///
/// A receive that waits on one thread does not end by itself when another one
/// calls @ref IoOpKind::Shutdown for the receives. Who waits for it looks at
/// @ref is_receive_over and calls @ref cancel_socket_op.
bool start_socket_op(IoOp& op, SendPieces& pieces,
                     dstd::NativeHandle event) noexcept;

/// Takes the end of a request that moved @p bytes. True when the operation is
/// over and its result set. False when it runs on as after a start. Only a
/// receive does, for the rest of @ref MessageFlags::WaitAll or after the cancel
/// of another one, and only with @p may_go_on. Give false after a cancel.
bool end_socket_op(IoOp& op, std::uint32_t bytes, bool may_go_on,
                   dstd::NativeHandle event) noexcept;

/// Asks the system to end the request of @p op. The end still comes. A send
/// that it ends gives an error even when the peer gets a part or all of it,
/// because the system does not tell. The system also ends the other receives of
/// a stream socket, but no other send, and @ref end_socket_op starts those
/// receives again.
void cancel_socket_op(IoOp& op) noexcept;

/// Cancels the receive @p op when its peer is gone, so that
/// @ref end_socket_op starts it again and it finds the end. The system can lose
/// the end for a receive on a Unix socket that starts while the peer shuts down
/// or closes. Who waits for one with @ref IoOp::can_miss_end set calls this now
/// and then.
void repair_missed_end(IoOp& op) noexcept;

/// Ends an operation that did not start with the errno value @p error.
void fail_socket_op(IoOp& op, int error) noexcept;

/// The operation whose request the system names by this address.
IoOp& op_of_request(void* request) noexcept;

/// Runs a socket operation of any kind on the calling thread and gives its
/// result. After an @ref IoOpKind::Shutdown of the receives, call
/// @ref end_shut_receives for those that run on the port.
std::int64_t run_socket_op(IoOp& op) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SOCKET_CALLS_WINDOWS_H
