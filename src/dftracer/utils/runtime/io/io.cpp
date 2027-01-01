// SPDX-License-Identifier: MIT
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/runtime/io/io_backend.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/system_types.h>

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
                           std::size_t len, std::uint64_t offset = 0) noexcept {
    IoAwaitable op = make_op(kind, fd);
    op.buffer = buf;
    op.length = len;
    op.offset = static_cast<std::int64_t>(offset);
    return op;
}

// The system refuses a count this high, so a cut one gives its error too.
int piece_count(dstd::Span<const Buffer> buffers) noexcept {
    constexpr std::size_t MOST = std::numeric_limits<int>::max();
    return static_cast<int>(std::min(buffers.size(), MOST));
}

IoAwaitable make_vector_op(IoOpKind kind, dstd::NativeHandle fd,
                           dstd::Span<const Buffer> buffers,
                           std::uint64_t offset = 0) noexcept {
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

}  // namespace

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
    if (system_open_flags(options) < 0) op.result = -EINVAL;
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

IoAwaitable fadvise(dstd::NativeHandle fd, std::uint64_t offset,
                    std::uint64_t length, int advice) noexcept {
    IoAwaitable op = make_op(IoOpKind::Fadvise, fd);
    op.offset = static_cast<std::int64_t>(offset);
    op.length = static_cast<std::size_t>(length);
    op.flags = advice;
    return dispatch(op);
}

IoAwaitable linkat(int from_dirfd, dstd::CStringView from, int to_dirfd,
                   dstd::CStringView to, int flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::Linkat, from_dirfd);
    op.path = from.c_str();
    op.path2 = to.c_str();
    op.out_fd = to_dirfd;
    op.flags = flags;
    return dispatch(op);
}

IoAwaitable symlinkat(dstd::CStringView target, dstd::NativeHandle dirfd,
                      dstd::CStringView link) noexcept {
    IoAwaitable op = make_op(IoOpKind::Symlinkat, dirfd);
    op.path = target.c_str();
    op.path2 = link.c_str();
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

IoAwaitable sendmsg(dstd::NativeSocket socket, const struct msghdr* msg,
                    int flags) noexcept {
    IoAwaitable op = make_socket_op(IoOpKind::Sendmsg, socket);
    op.msg = const_cast<struct msghdr*>(msg);
    op.flags = flags;
    return dispatch(op);
}

IoAwaitable recvmsg(dstd::NativeSocket socket, struct msghdr* msg,
                    int flags) noexcept {
    IoAwaitable op = make_socket_op(IoOpKind::Recvmsg, socket);
    op.msg = msg;
    op.flags = flags;
    return dispatch(op);
}

IoAwaitable madvise(void* addr, std::size_t length, int advice) noexcept {
    IoAwaitable op = make_op(IoOpKind::Madvise, dstd::INVALID_HANDLE);
    op.buffer = addr;
    op.length = length;
    op.flags = advice;
    return dispatch(op);
}

IoAwaitable waitid(int idtype, id_t id, siginfo_t* info, int options) noexcept {
    IoAwaitable op = make_op(IoOpKind::Waitid, static_cast<int>(id));
    op.info = info;
    op.idtype = idtype;
    op.flags = options;
    return dispatch(op);
}

IoAwaitable poll_add(dstd::NativeHandle fd, unsigned events) noexcept {
    IoAwaitable op = make_op(IoOpKind::PollAdd, fd);
    op.flags = static_cast<int>(events);
    return dispatch(op);
}

#ifdef __linux__
IoAwaitable statx(dstd::NativeHandle dirfd, dstd::CStringView path, int flags,
                  std::uint32_t mask, Statx* out) noexcept {
    IoAwaitable op = make_op(IoOpKind::Statx, dirfd);
    op.path = path.c_str();
    op.flags = flags;
    op.statx_mask = mask;
    op.statx_out = out;
    return dispatch(op);
}

IoAwaitable fallocate(dstd::NativeHandle fd, int mode, std::uint64_t offset,
                      std::uint64_t length) noexcept {
    IoAwaitable op = make_op(IoOpKind::Fallocate, fd);
    op.offset = static_cast<std::int64_t>(offset);
    op.length = static_cast<std::size_t>(length);
    op.flags = mode;
    return dispatch(op);
}

IoAwaitable sync_file_range(dstd::NativeHandle fd, std::uint64_t offset,
                            std::uint64_t length, unsigned flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::SyncFileRange, fd);
    op.offset = static_cast<std::int64_t>(offset);
    op.length = static_cast<std::size_t>(length);
    op.flags = static_cast<int>(flags);
    return dispatch(op);
}

IoAwaitable splice(dstd::NativeHandle in_fd, std::int64_t in_offset,
                   dstd::NativeHandle out_fd, std::int64_t out_offset,
                   std::size_t length, unsigned flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::Splice, in_fd);
    op.offset = in_offset;
    op.out_offset = out_offset;
    op.out_fd = out_fd;
    op.length = length;
    op.flags = static_cast<int>(flags);
    return dispatch(op);
}

FileAwaitable openat2(int dirfd, dstd::CStringView path,
                      const OpenHow& how) noexcept {
    FileAwaitable op;
    op.kind = IoOpKind::Openat2;
    op.handle = dirfd;
    op.path = path.c_str();
    op.how = &how;
    use_current_backend(op);
    return op;
}

IoAwaitable getxattr(dstd::CStringView path, const XattrArgs& args) noexcept {
    IoAwaitable op = make_op(IoOpKind::Getxattr, dstd::INVALID_HANDLE);
    op.path = path.c_str();
    op.xattr = &args;
    return dispatch(op);
}

IoAwaitable setxattr(dstd::CStringView path, const XattrArgs& args) noexcept {
    IoAwaitable op = make_op(IoOpKind::Setxattr, dstd::INVALID_HANDLE);
    op.path = path.c_str();
    op.xattr = &args;
    return dispatch(op);
}

IoAwaitable fgetxattr(dstd::NativeHandle fd, const XattrArgs& args) noexcept {
    IoAwaitable op = make_op(IoOpKind::Fgetxattr, fd);
    op.xattr = &args;
    return dispatch(op);
}

IoAwaitable fsetxattr(dstd::NativeHandle fd, const XattrArgs& args) noexcept {
    IoAwaitable op = make_op(IoOpKind::Fsetxattr, fd);
    op.xattr = &args;
    return dispatch(op);
}

IoAwaitable tee(dstd::NativeHandle in_fd, dstd::NativeHandle out_fd,
                std::size_t length, unsigned flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::Tee, in_fd);
    op.out_fd = out_fd;
    op.length = length;
    op.flags = static_cast<int>(flags);
    return dispatch(op);
}

IoAwaitable pipe(int* fds, int flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::Pipe, dstd::INVALID_HANDLE);
    op.pipe_fds = fds;
    op.flags = flags;
    return dispatch(op);
}

IoAwaitable futex_wait(const std::uint32_t* uaddr, std::uint32_t expected,
                       std::uint64_t mask, unsigned futex_flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::FutexWait, dstd::INVALID_HANDLE);
    op.futex = const_cast<std::uint32_t*>(uaddr);
    op.offset = expected;
    op.futex_mask = mask;
    op.flags = static_cast<int>(futex_flags);
    return dispatch(op);
}

IoAwaitable futex_wake(std::uint32_t* uaddr, std::uint32_t count,
                       std::uint64_t mask, unsigned futex_flags) noexcept {
    IoAwaitable op = make_op(IoOpKind::FutexWake, dstd::INVALID_HANDLE);
    op.futex = uaddr;
    op.offset = count;
    op.futex_mask = mask;
    op.flags = static_cast<int>(futex_flags);
    return dispatch(op);
}

IoAwaitable futex_waitv(const FutexWaitv* waiters, unsigned count) noexcept {
    IoAwaitable op = make_op(IoOpKind::FutexWaitv, dstd::INVALID_HANDLE);
    op.futex_waitv = waiters;
    op.length = count;
    return dispatch(op);
}

IoAwaitable epoll_ctl(dstd::NativeHandle epfd, int op_code,
                      dstd::NativeHandle fd,
                      struct epoll_event* event) noexcept {
    IoAwaitable op = make_op(IoOpKind::EpollCtl, epfd);
    op.epoll_events = event;
    op.flags = op_code;
    op.offset = fd;
    return dispatch(op);
}

IoAwaitable epoll_wait(dstd::NativeHandle epfd, struct epoll_event* events,
                       int max_events) noexcept {
    IoAwaitable op = make_op(IoOpKind::EpollWait, epfd);
    op.epoll_events = events;
    op.flags = max_events;
    return dispatch(op);
}
#endif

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

IoAwaitable readv(dstd::NativeHandle fd,
                  dstd::Span<const Buffer> buffers) noexcept {
    return dispatch(make_vector_op(IoOpKind::Readv, fd, buffers));
}

IoAwaitable writev(dstd::NativeHandle fd,
                   dstd::Span<const Buffer> buffers) noexcept {
    return dispatch(make_vector_op(IoOpKind::Writev, fd, buffers));
}

IoAwaitable preadv(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                   std::uint64_t offset) noexcept {
    return dispatch(make_vector_op(IoOpKind::Preadv, fd, buffers, offset));
}

IoAwaitable pwritev(dstd::NativeHandle fd, dstd::Span<const Buffer> buffers,
                    std::uint64_t offset) noexcept {
    return dispatch(make_vector_op(IoOpKind::Pwritev, fd, buffers, offset));
}

IoAwaitable lseek(dstd::NativeHandle fd, std::int64_t offset,
                  int whence) noexcept {
    IoAwaitable op = make_op(IoOpKind::Lseek, fd);
    op.offset = offset;
    op.whence = whence;
    return dispatch(op);
}

IoAwaitable sendfile(dstd::NativeHandle out_fd, dstd::NativeHandle in_fd,
                     std::uint64_t offset, std::size_t count) noexcept {
    IoAwaitable op = make_op(IoOpKind::Sendfile, in_fd);
    op.out_fd = out_fd;
    op.offset = static_cast<std::int64_t>(offset);
    op.length = count;
    return dispatch(op);
}

}  // namespace dftracer::utils::runtime::io
