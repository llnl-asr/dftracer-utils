// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SOCKET_H
#define DFTRACER_UTILS_RUNTIME_IO_SOCKET_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

// The calls that take a socket borrow it: it must be a blocking socket and stay
// open until the task ends. A close to end the wait of `accept_connection` is
// the one exception, and only outside Windows.

// On Windows a socket that the caller made must take overlapped calls, belong
// to no other completion port and have no notification mode set, such as
// FILE_SKIP_COMPLETION_PORT_ON_SUCCESS. After its first use here the caller
// makes no overlapped call on it. SO_SNDTIMEO and SO_RCVTIMEO belong to the
// library.

/// Opens a TCP socket that listens on @p port of the IPv4 address @p address,
/// such as `127.0.0.1`. An empty address or `0.0.0.0` listens on every one.
/// Port 0 takes a free port.
dstd::Result<dstd::ScopedSocket> listen_tcp(dstd::StringView address,
                                            std::uint16_t port,
                                            int backlog = 128);

/// Waits for the next connection of a listening socket. One that broke before
/// it was taken is skipped; one that the peer closed can still be given, and
/// @ref receive then reads what it sent and 0. To end the wait with an error
/// from another thread, call @ref interrupt and then close
/// the listener, because Linux wakes for the first and macOS for the second.
/// On Windows @ref interrupt alone ends it. Close the listener only after the
/// task ended there, because a new socket can get its number at once.
coro::CoroTask<dstd::Result<dstd::ScopedSocket>> accept_connection(
    dstd::NativeSocket listener);

/// Waits for bytes of a connected socket and writes them to the start of
/// @p buffer, which must stay valid until the task ends and must not be empty.
/// Gives their count, or 0 when the peer sends no more.
coro::CoroTask<dstd::Result<std::size_t>> receive(dstd::NativeSocket socket,
                                                  dstd::Span<char> buffer);

/// Sends every byte of @p pieces, in order, with few system calls and no copy
/// of the text. The pieces and their text must stay valid until the task ends.
/// A closed peer is an error and raises no signal.
coro::CoroTask<dstd::Result<void>> send_all(
    dstd::NativeSocket socket, dstd::Span<const dstd::StringView> pieces);

/// Ends the connection of @p socket and wakes each task that waits on it. A
/// receive gives the bytes that are there, on some systems also new ones of the
/// peer, and 0 when there are none. A send is an error. For a listener see
/// @ref accept_connection. Call it from any thread, and on Unix also from a
/// signal handler. The socket stays open and its owner still closes it.
void interrupt(dstd::NativeSocket socket) noexcept;

/// Whether the peer closed or reset the connection. False while bytes that it
/// sent before are unread. Never waits, and takes no bytes from the socket.
bool peer_has_closed(dstd::NativeSocket socket) noexcept;

/// The names of this machine: its host name, that name without the domain and,
/// with @p full, the one that the resolver knows. With @p full it can wait for
/// the network. Empty when the machine has no name.
dstd::Vector<dstd::String> machine_names(bool full);

/// Whether @p text is an IPv4 address such as `127.0.0.1`.
bool is_ipv4_address(dstd::StringView text) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SOCKET_H
