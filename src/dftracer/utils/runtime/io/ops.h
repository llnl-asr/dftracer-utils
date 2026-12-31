// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_RUNTIME_IO_OPS_H
#define DFTRACER_UTILS_RUNTIME_IO_OPS_H

#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/runtime/io/awaitable.h>

#include <cstddef>
#include <cstdint>

namespace dftracer::utils::runtime::io {

/// Asynchronous read (sequential). If inside an executor worker, submits
/// to the I/O backend and suspends. Otherwise falls back to blocking
/// read(). Works on any fd type (pipes, sockets, terminals, files).
IoAwaitable read(dstd::NativeHandle fd, void* buf, std::size_t len) noexcept;

/// Asynchronous write (sequential). Works on any fd type.
IoAwaitable write(dstd::NativeHandle fd, const void* buf,
                  std::size_t len) noexcept;

/// Asynchronous positional read. Only works on seekable fds (regular
/// files). Uses pread() under the hood.
IoAwaitable pread(dstd::NativeHandle fd, void* buf, std::size_t len,
                  std::uint64_t offset) noexcept;

/// Asynchronous positional write. Only works on seekable fds.
IoAwaitable pwrite(dstd::NativeHandle fd, const void* buf, std::size_t len,
                   std::uint64_t offset) noexcept;

/// Asynchronous open. Gives the file or an errno. EINVAL, with nothing
/// submitted, for options that @ref dstd::File::open refuses and for
/// @ref dstd::Caching::Bypass. @p path must stay valid until the await ends.
FileAwaitable open(dstd::CStringView path,
                   dstd::OpenOptions options = {}) noexcept;

/// Asynchronous open of a file as a @ref dstd::File. The error has the shape
/// @ref dstd::File::open reports. @p path need not end with a NUL byte and
/// must stay valid until the task ends.
coro::CoroTask<dstd::Expected<dstd::File, dstd::Error>> open_file(
    dstd::PathView path, dstd::OpenOptions options);

/// Asynchronous close.
IoAwaitable close(dstd::NativeHandle fd) noexcept;

/// Closes @p file and gives 0 or a negative errno; a file that is not open
/// gives 0. A stop before the close leaves @p file open for its owner.
coro::CoroTask<int> close_file(dstd::File& file);

/// Asynchronous fsync.
IoAwaitable fsync(dstd::NativeHandle fd) noexcept;

/// Asynchronous ftruncate.
IoAwaitable ftruncate(dstd::NativeHandle fd, std::uint64_t length) noexcept;

/// Asynchronous fstat. @p out must stay valid until the await ends.
IoAwaitable fstat(dstd::NativeHandle fd, dstd::fs::FileStat* out) noexcept;

/// Asynchronous unlink of a file or symlink. @p path must stay valid until the
/// await ends.
IoAwaitable unlink(dstd::CStringView path) noexcept;

/// Asynchronous rmdir. Gives -ENOTEMPTY for a directory that has entries.
/// @p path must stay valid until the await ends.
IoAwaitable rmdir(dstd::CStringView path) noexcept;

/// Asynchronous rename. @p from and @p to must stay valid until the await ends.
IoAwaitable rename(dstd::CStringView from, dstd::CStringView to) noexcept;

/// Asynchronous mkdir. @p path must stay valid until the await ends.
IoAwaitable mkdir(dstd::CStringView path, std::uint32_t mode = 0777) noexcept;

/// Asynchronous socket, with the default protocol of its family and kind. Gives
/// a socket that blocks and that no child process inherits, or an errno.
SocketAwaitable socket(SocketFamily family, SocketKind kind) noexcept;

/// Asynchronous close of a socket.
IoAwaitable close_socket(dstd::NativeSocket socket) noexcept;

/// Asynchronous connect. @p address must stay valid until the await ends.
IoAwaitable connect(dstd::NativeSocket socket,
                    const SocketAddress& address) noexcept;

/// Asynchronous bind. @p address must stay valid until the await ends.
IoAwaitable bind(dstd::NativeSocket socket,
                 const SocketAddress& address) noexcept;

/// Asynchronous listen.
IoAwaitable listen(dstd::NativeSocket socket, int backlog) noexcept;

/// Asynchronous shutdown of one or both directions of a socket.
IoAwaitable shutdown(dstd::NativeSocket socket, ShutdownSide side) noexcept;

/// Runs @p fn with @p context off the worker and gives its result: on an I/O
/// thread, inline on a backend with none or outside an executor. For a blocking
/// call that has no op of its own, such as a directory listing. @p context must
/// stay valid until the await ends.
IoAwaitable call(BlockingFn fn, void* context) noexcept;

/// Accepts a connection of a listening socket. Gives the new socket, which
/// blocks as one of @ref socket does and no child process inherits, or an
/// errno. @p peer, when given, receives the address of the peer, or size 0
/// after an error, and must stay valid until the await ends.
SocketAwaitable accept(dstd::NativeSocket listener,
                       SocketAddress* peer = nullptr) noexcept;

/// Receive data from a connected socket. Returns bytes received. Do not rely on
/// a timeout of the socket (SO_RCVTIMEO, SO_SNDTIMEO) to end a receive or a
/// send.
IoAwaitable recv(dstd::NativeSocket socket, void* buf, std::size_t len,
                 MessageFlags flags = MessageFlags::None) noexcept;

/// Send data to a connected socket. Returns bytes sent. A closed peer gives
/// -EPIPE and no signal, on macOS only for a socket that @ref socket or
/// @ref accept made. Do not rely on a timeout of the socket, as in @ref recv.
IoAwaitable send(dstd::NativeSocket socket, const void* buf, std::size_t len,
                 MessageFlags flags = MessageFlags::None) noexcept;

/// Sends @p buffers in order as one message, as @ref send does. May send fewer
/// bytes than they hold on a stream, and gives -EMSGSIZE for more pieces than
/// the system takes. The pieces must stay valid until the await ends.
IoAwaitable sendv(dstd::NativeSocket socket, dstd::Span<const Buffer> buffers,
                  MessageFlags flags = MessageFlags::None) noexcept;

/// Scatter-gather positional read. Only works on seekable fds. @p buffers
/// must stay valid until the await ends.
IoAwaitable preadv(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                   std::uint64_t offset) noexcept;

/// Scatter-gather positional write. Only works on seekable fds. @p buffers
/// must stay valid until the await ends.
IoAwaitable pwritev(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                    std::uint64_t offset) noexcept;

}  // namespace dftracer::utils::runtime::io

#endif  // DFTRACER_UTILS_RUNTIME_IO_OPS_H
