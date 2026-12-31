// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_SOCKET_H
#define DFTRACER_UTILS_RUNTIME_IO_SOCKET_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/native_handle.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/scoped_socket.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

// The calls that take a socket borrow it: it must be a blocking socket and stay
// open until the task ends. A close to end the wait of `accept_connection` is
// the one exception.

/// Opens a TCP socket that listens on @p port of the IPv4 address @p address,
/// such as `127.0.0.1`. An empty address or `0.0.0.0` listens on every one.
/// Port 0 takes a free port.
dstd::Result<dstd::ScopedSocket> listen_tcp(dstd::StringView address,
                                            std::uint16_t port,
                                            int backlog = 128);

/// Waits for the next connection of a listening socket. One that broke before
/// it was taken is skipped; one that the peer closed can still be given, and
/// @ref receive then reads what it sent and 0. To end the wait with an error
/// from another thread, call `shutdown(listener, SHUT_RDWR)` and then close
/// the listener, because Linux wakes for the first and macOS for the second.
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

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_SOCKET_H
