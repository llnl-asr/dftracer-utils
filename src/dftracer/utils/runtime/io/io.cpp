// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/make_op.h>
#include <dftracer/utils/runtime/io/ops.h>

#include <algorithm>
#include <cerrno>
#include <limits>
#include <memory>
#include <utility>

namespace dftracer::utils::runtime::io {

namespace {

// Set on the threads an executor starts. The owner is read with the backend
// so a suppressed executor falls back without a second lookup.
struct BackendSlot {
    const coro::Executor* owner = nullptr;
    IoBackend* backend = nullptr;
};

thread_local BackendSlot t_backend;

// The system refuses a count this high, so a cut one gives its error too.
int piece_count(dstd::Span<const Buffer> buffers) noexcept {
    constexpr std::size_t MOST = std::numeric_limits<int>::max();
    return static_cast<int>(std::min(buffers.size(), MOST));
}

}  // namespace

void use_current_backend(IoAwaitable& op) noexcept {
    if (IoBackend* backend = current_backend()) {
        op.backend = backend;
        op.resume_on = coro::Executor::current();
    }
}

IoAwaitable dispatch(IoAwaitable op) noexcept {
    use_current_backend(op);
    return op;
}

IoAwaitable make_op(IoOpKind kind, dstd::NativeHandle fd) noexcept {
    IoAwaitable op;
    op.kind = kind;
    op.handle = fd;
    return op;
}

IoAwaitable make_buffer_op(IoOpKind kind, dstd::NativeHandle fd, void* buf,
                           std::size_t len, std::uint64_t offset) noexcept {
    IoAwaitable op = make_op(kind, fd);
    op.buffer = buf;
    op.length = len;
    op.offset = static_cast<std::int64_t>(offset);
    return op;
}

IoAwaitable make_vector_op(IoOpKind kind, dstd::NativeHandle fd,
                           dstd::Span<const Buffer> buffers,
                           std::uint64_t offset) noexcept {
    IoAwaitable op = make_op(kind, fd);
    op.buffers = buffers.data();
    op.buffer_count = piece_count(buffers);
    op.offset = static_cast<std::int64_t>(offset);
    return op;
}

IoAwaitable make_socket_op(IoOpKind kind, dstd::NativeSocket socket) noexcept {
    IoAwaitable op;
    op.kind = kind;
    op.socket = socket;
    return op;
}

IoAwaitable make_message_op(IoOpKind kind, dstd::NativeSocket socket, void* buf,
                            std::size_t len, MessageFlags flags) noexcept {
    IoAwaitable op = make_socket_op(kind, socket);
    op.buffer = buf;
    op.length = len;
    op.message_flags = flags;
    return op;
}

IoAwaitable make_address_op(IoOpKind kind, dstd::NativeSocket socket,
                            const SocketAddress& address) noexcept {
    IoAwaitable op = make_socket_op(kind, socket);
    op.address = const_cast<SocketAddress*>(&address);
    return op;
}

IoBackend* current_backend() noexcept {
    return coro::Executor::current() == t_backend.owner ? t_backend.backend
                                                        : nullptr;
}

void set_current_backend(const coro::Executor* owner,
                         IoBackend* backend) noexcept {
    t_backend.owner = owner;
    t_backend.backend = backend;
}

IoAwaitable read(dstd::NativeHandle fd, void* buf, std::size_t len) noexcept {
    return dispatch(make_buffer_op(IoOpKind::Read, fd, buf, len));
}

IoAwaitable write(dstd::NativeHandle fd, const void* buf,
                  std::size_t len) noexcept {
    return dispatch(
        make_buffer_op(IoOpKind::Write, fd, const_cast<void*>(buf), len));
}

IoAwaitable pread(dstd::NativeHandle fd, void* buf, std::size_t len,
                  std::uint64_t offset) noexcept {
    return dispatch(make_buffer_op(IoOpKind::Pread, fd, buf, len, offset));
}

IoAwaitable pwrite(dstd::NativeHandle fd, const void* buf, std::size_t len,
                   std::uint64_t offset) noexcept {
    return dispatch(make_buffer_op(IoOpKind::Pwrite, fd, const_cast<void*>(buf),
                                   len, offset));
}

FileAwaitable open(dstd::CStringView path, dstd::OpenOptions options) noexcept {
    FileAwaitable op;
    op.kind = IoOpKind::Open;
    op.path = path.c_str();
    std::construct_at(&op.open, options);
    if (options.caching == dstd::Caching::Bypass ||
        !dstd::File::native_open_flags(options))
        op.result = -EINVAL;
    use_current_backend(op);
    return op;
}

coro::CoroTask<dstd::Expected<dstd::File, dstd::Error>> open_file(
    dstd::PathView path, dstd::OpenOptions options) {
    if (options.caching == dstd::Caching::Bypass) {
        co_return dstd::Unexpected(dstd::Error(
            dstd::Condition::Unsupported,
            "open_file: Caching::Bypass needs the blocking dstd::File::open"));
    }
    auto flags = dstd::File::native_open_flags(options);
    if (!flags) co_return dstd::Unexpected(flags.error());
    const dstd::internal::PathCString c_path(path.str());
    for (;;) {
        auto opening = open(c_path.view(), options);
        auto file = co_await opening;
        if (file) co_return std::move(*file);
        if (file.error() == EINTR) continue;
        co_return dstd::Unexpected(
            dstd::internal::errno_error(file.error(), path.str()));
    }
}

IoAwaitable close(dstd::NativeHandle fd) noexcept {
    return dispatch(make_op(IoOpKind::Close, fd));
}

coro::CoroTask<int> close_file(dstd::File& file) {
    if (!file.is_open()) co_return 0;
    const std::int64_t closed = co_await close(file.native_handle());
    (void)file.release();
    co_return static_cast<int>(closed);
}

IoAwaitable fsync(dstd::NativeHandle fd) noexcept {
    return dispatch(make_op(IoOpKind::Fsync, fd));
}

IoAwaitable ftruncate(dstd::NativeHandle fd, std::uint64_t length) noexcept {
    IoAwaitable op = make_op(IoOpKind::Ftruncate, fd);
    op.offset = static_cast<std::int64_t>(length);
    return dispatch(op);
}

IoAwaitable fstat(dstd::NativeHandle fd, dstd::fs::FileStat* out) noexcept {
    IoAwaitable op = make_op(IoOpKind::Fstat, fd);
    op.stat = out;
    return dispatch(op);
}

IoAwaitable unlink(dstd::CStringView path) noexcept {
    IoAwaitable op = make_op(IoOpKind::Unlink, dstd::INVALID_HANDLE);
    op.path = path.c_str();
    return dispatch(op);
}

IoAwaitable rmdir(dstd::CStringView path) noexcept {
    IoAwaitable op = make_op(IoOpKind::Rmdir, dstd::INVALID_HANDLE);
    op.path = path.c_str();
    return dispatch(op);
}

IoAwaitable rename(dstd::CStringView from, dstd::CStringView to) noexcept {
    IoAwaitable op = make_op(IoOpKind::Rename, dstd::INVALID_HANDLE);
    op.path = from.c_str();
    op.path2 = to.c_str();
    return dispatch(op);
}

IoAwaitable mkdir(dstd::CStringView path, std::uint32_t mode) noexcept {
    IoAwaitable op = make_op(IoOpKind::Mkdir, dstd::INVALID_HANDLE);
    op.path = path.c_str();
    op.mode = mode;
    return dispatch(op);
}

SocketAwaitable socket(SocketFamily family, SocketKind kind) noexcept {
    SocketAwaitable op;
    op.kind = IoOpKind::Socket;
    op.family = family;
    op.socket_kind = kind;
    use_current_backend(op);
    return op;
}

IoAwaitable close_socket(dstd::NativeSocket socket) noexcept {
    return dispatch(make_socket_op(IoOpKind::CloseSocket, socket));
}

IoAwaitable connect(dstd::NativeSocket socket,
                    const SocketAddress& address) noexcept {
    return dispatch(make_address_op(IoOpKind::Connect, socket, address));
}

IoAwaitable bind(dstd::NativeSocket socket,
                 const SocketAddress& address) noexcept {
    return dispatch(make_address_op(IoOpKind::Bind, socket, address));
}

IoAwaitable listen(dstd::NativeSocket socket, int backlog) noexcept {
    IoAwaitable op = make_socket_op(IoOpKind::Listen, socket);
    op.flags = backlog;
    return dispatch(op);
}

IoAwaitable shutdown(dstd::NativeSocket socket, ShutdownSide side) noexcept {
    IoAwaitable op = make_socket_op(IoOpKind::Shutdown, socket);
    op.side = side;
    return dispatch(op);
}

IoAwaitable call(BlockingFn fn, void* context) noexcept {
    IoAwaitable op = make_op(IoOpKind::Call, dstd::INVALID_HANDLE);
    op.call = fn;
    op.call_context = context;
    return dispatch(op);
}

SocketAwaitable accept(dstd::NativeSocket listener,
                       SocketAddress* peer) noexcept {
    SocketAwaitable op;
    op.kind = IoOpKind::Accept;
    op.socket = listener;
    op.address = peer;
    if (peer != nullptr) peer->size = 0;
    use_current_backend(op);
    return op;
}

IoAwaitable recv(dstd::NativeSocket socket, void* buf, std::size_t len,
                 MessageFlags flags) noexcept {
    return dispatch(make_message_op(IoOpKind::Recv, socket, buf, len, flags));
}

IoAwaitable send(dstd::NativeSocket socket, const void* buf, std::size_t len,
                 MessageFlags flags) noexcept {
    return dispatch(make_message_op(IoOpKind::Send, socket,
                                    const_cast<void*>(buf), len, flags));
}

IoAwaitable sendv(dstd::NativeSocket socket, dstd::Span<const Buffer> buffers,
                  MessageFlags flags) noexcept {
    IoAwaitable op = make_socket_op(IoOpKind::Sendv, socket);
    op.buffers = buffers.data();
    op.buffer_count = piece_count(buffers);
    op.message_flags = flags;
    return dispatch(op);
}

IoAwaitable preadv(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                   std::uint64_t offset) noexcept {
    return dispatch(make_vector_op(IoOpKind::Preadv, fd, buffers, offset));
}

IoAwaitable pwritev(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                    std::uint64_t offset) noexcept {
    return dispatch(make_vector_op(IoOpKind::Pwritev, fd, buffers, offset));
}

}  // namespace dftracer::utils::runtime::io
