// SPDX-License-Identifier: MIT
#include <dftracer/utils/runtime/io/make_op.h>
#include <dftracer/utils/runtime/io/ops_posix.h>

namespace dftracer::utils::runtime::io {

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

IoAwaitable readv(dstd::NativeHandle fd,
                  dstd::Span<const Buffer> buffers) noexcept {
    return dispatch(make_vector_op(IoOpKind::Readv, fd, buffers));
}

IoAwaitable writev(dstd::NativeHandle fd,
                   dstd::Span<const Buffer> buffers) noexcept {
    return dispatch(make_vector_op(IoOpKind::Writev, fd, buffers));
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

}  // namespace dftracer::utils::runtime::io
