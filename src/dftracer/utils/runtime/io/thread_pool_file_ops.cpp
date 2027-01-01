// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/file.h>
#include <dftracer/utils/dstd/file_lock.h>
#include <dftracer/utils/dstd/file_probe.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/rename.h>
#include <dftracer/utils/runtime/io/io_sendfile.h>
#include <dftracer/utils/runtime/io/socket_transfer.h>
#include <dftracer/utils/runtime/io/system_types.h>
#include <dftracer/utils/runtime/io/thread_pool_file_ops.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <sys/xattr.h>
#endif

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>

namespace dftracer::utils::runtime::io {

namespace {
// These block in a call that no cancel ends, so a shutdown must not wait for
// them.
bool outlasts_cancel(IoOpKind kind) noexcept {
    return kind == IoOpKind::Connect || kind == IoOpKind::Waitid ||
           kind == IoOpKind::FutexWait || kind == IoOpKind::FutexWaitv;
}

#ifdef __linux__
#ifdef SYS_openat2
constexpr long SYSCALL_OPENAT2 = SYS_openat2;
#else
constexpr long SYSCALL_OPENAT2 = 437;
#endif
#ifdef SYS_futex_waitv
constexpr long SYSCALL_FUTEX_WAITV = SYS_futex_waitv;
#else
constexpr long SYSCALL_FUTEX_WAITV = 449;
#endif

constexpr long FUTEX_WAIT_BITSET_OP = 9;
constexpr long FUTEX_WAKE_BITSET_OP = 10;
constexpr long FUTEX_PRIVATE_OP = 128;
constexpr unsigned FUTEX_SIZE_MASK = 0x03U;

long futex_operation(long operation, int futex_flags) {
    return (static_cast<unsigned>(futex_flags) & IO_FUTEX_PRIVATE) != 0
               ? operation | FUTEX_PRIVATE_OP
               : operation;
}
#endif

// Operations whose syscall can block on a peer for ever, so cancel_pending()
// has to be able to interrupt their wait. transfer() has its own. File writes
// are left out: they do not wait for a peer and the extra poll would slow every
// sequential write.
bool waits_for_peer(const IoOp& op, int& fd, short& events) {
    events = POLLIN;
    switch (op.kind) {
        case IoOpKind::Read:
        case IoOpKind::Readv:
#ifdef __linux__
        case IoOpKind::Splice:
        case IoOpKind::Tee:
        case IoOpKind::EpollWait:
#endif
            fd = op.handle;
            return true;
        case IoOpKind::PollAdd:
            fd = op.handle;
            events = static_cast<short>(op.flags);
            return true;
        case IoOpKind::Recv:
        case IoOpKind::Accept:
            fd = op.socket;
            return true;
        case IoOpKind::Recvmsg:
            fd = op.socket;
            return (op.flags & MSG_DONTWAIT) == 0;
        default:
            return false;
    }
}

// What `fd` is, or 0. Asked on each read, because a descriptor can close behind
// our back and its number come back as a pipe.
mode_t type_of(int fd) noexcept {
#ifdef __linux__
    // Without a sync, as a network file system would ask its servers.
    Statx info{};
    if (::syscall(SYS_statx, fd, "", AT_EMPTY_PATH | AT_STATX_DONT_SYNC,
                  STATX_TYPE, &info) == 0)
        return info.mode;
#endif
    struct stat st;
    return ::fstat(fd, &st) == 0 ? st.st_mode : 0;
}

// The events of a PollAdd or an EpollWait, or 0 when none come in time.
std::int64_t look(const IoOp& op, int timeout_ms) noexcept {
    int count = 0;
#ifdef __linux__
    if (op.kind == IoOpKind::EpollWait) {
        do {
            count =
                ::epoll_wait(op.handle, op.epoll_events, op.flags, timeout_ms);
        } while (count < 0 && errno == EINTR);
        return count < 0 ? -errno : count;
    }
#endif
    // poll() ignores a negative descriptor.
    if (op.handle < 0) return -EBADF;
    struct pollfd pfd{op.handle, static_cast<short>(op.flags), 0};
    do {
        count = ::poll(&pfd, 1, timeout_ms);
    } while (count < 0 && errno == EINTR);
    if (count <= 0) return count < 0 ? -errno : 0;
    return (pfd.revents & POLLNVAL) != 0 ? -EBADF : pfd.revents;
}
}  // namespace

ThreadPoolFileOps::ThreadPoolFileOps(std::size_t pool_size,
                                     unsigned batch_threshold,
                                     IoPoolOptions pool_options)
    : pool_(pool_size, batch_threshold, pool_options) {}

void ThreadPoolFileOps::submit(IoOp& op) {
    if (!outlasts_cancel(op.kind)) pool_.begin_tracked();
    pool_.submit([this, &op] { execute(op); });
}

namespace {

bool is_close(IoOpKind kind) noexcept {
    return kind == IoOpKind::Close || kind == IoOpKind::CloseSocket;
}

// Whether an interrupted try may run again. A close still closed the file, a
// function of the caller may not take a second call, and a server ends its wait
// on a signal.
bool can_retry(IoOpKind kind) noexcept {
    switch (kind) {
        case IoOpKind::Close:
        case IoOpKind::CloseSocket:
        case IoOpKind::Call:
        case IoOpKind::Accept:
        case IoOpKind::Recv:
        case IoOpKind::Send:
        case IoOpKind::Connect:
        case IoOpKind::Sendmsg:
        case IoOpKind::Sendv:
        case IoOpKind::Recvmsg:
            return false;
        default:
            return true;
    }
}

// `result`, or -1 with errno set to the error in it.
std::int64_t to_errno(std::int64_t result) noexcept {
    if (result >= 0) return result;
    errno = static_cast<int>(-result);
    return -1;
}

std::int64_t run_once(IoOp& op) noexcept {
    std::int64_t result = 0;
    const auto length = [&op] {
        return std::min<std::size_t>(op.length, dstd::File::MAX_IO_BYTES);
    };
    switch (op.kind) {
        case IoOpKind::Read:
            result = ::read(op.handle, op.buffer, length());
            break;
        case IoOpKind::Write:
            result = ::write(op.handle, op.buffer, length());
            break;
        case IoOpKind::Pread:
            result = ::pread(op.handle, op.buffer, length(), op.offset);
            break;
        case IoOpKind::Pwrite:
            result = ::pwrite(op.handle, op.buffer, length(), op.offset);
            break;
        case IoOpKind::Open:
            result = to_errno(system_open_flags(op.open));
            if (result < 0) break;
            result =
                store_descriptor(op, ::open(op.path, static_cast<int>(result),
                                            static_cast<mode_t>(op.open.mode)));
            break;
        case IoOpKind::Close:
            result = dstd::internal::close_file(op.handle);
            break;
        case IoOpKind::CloseSocket:
            result = ::close(op.socket);
            break;
        case IoOpKind::Fsync:
            result = ::fsync(op.handle);
            break;
        case IoOpKind::Ftruncate:
            result = ::ftruncate(op.handle, op.offset);
            break;
        case IoOpKind::Fstat: {
            struct stat found;
            result = ::fstat(op.handle, &found);
            if (result == 0) *op.stat = dstd::internal::make_file_stat(found);
            break;
        }
        case IoOpKind::Call:
            result = op.call(op.call_context);
            break;
        case IoOpKind::Accept:
            result = store_descriptor(op, accept_socket(op));
            break;
        case IoOpKind::Recv:
            result = ::recv(op.socket, op.buffer, op.length,
                            system_flags(op.message_flags));
            break;
        case IoOpKind::Send:
            result = ::send(op.socket, op.buffer, op.length,
                            system_flags(op.message_flags) | NO_SIGNAL_FLAG);
            break;
        case IoOpKind::Readv:
            result = ::readv(op.handle, system_buffers(op), op.buffer_count);
            break;
        case IoOpKind::Writev:
            result = ::writev(op.handle, system_buffers(op), op.buffer_count);
            break;
        case IoOpKind::Preadv:
            result = ::preadv(op.handle, system_buffers(op), op.buffer_count,
                              op.offset);
            break;
        case IoOpKind::Pwritev:
            result = ::pwritev(op.handle, system_buffers(op), op.buffer_count,
                               op.offset);
            break;
        case IoOpKind::Lseek:
            result = ::lseek(op.handle, op.offset, op.whence);
            break;
        case IoOpKind::Sendfile:
            result =
                platform_sendfile(op.out_fd, op.handle, op.offset, op.length);
            break;
        case IoOpKind::Statx:
#ifdef __linux__
            result = ::syscall(SYS_statx, op.handle, op.path, op.flags,
                               op.statx_mask, op.statx_out);
#else
            errno = ENOSYS;
            result = -1;
#endif
            break;
        case IoOpKind::Unlink:
            result = ::unlink(op.path);
            break;
        case IoOpKind::Rmdir:
            result = ::rmdir(op.path);
            break;
        case IoOpKind::Rename:
            result = dstd::internal::rename_at(AT_FDCWD, op.path, AT_FDCWD,
                                               op.path2);
            break;
        case IoOpKind::Mkdir:
            result = ::mkdir(op.path, static_cast<mode_t>(op.mode));
            break;
        case IoOpKind::Fallocate:
#ifdef __linux__
            result = ::fallocate(op.handle, op.flags, op.offset, op.length);
#else
            errno = ENOSYS;
            result = -1;
#endif
            break;
        case IoOpKind::Fadvise:
#ifdef __linux__
            // posix_fadvise gives the error number and leaves errno alone.
            if (const int error = ::posix_fadvise(op.handle, op.offset,
                                                  op.length, op.flags)) {
                errno = error;
                result = -1;
            }
#endif
            break;
        case IoOpKind::SyncFileRange:
#ifdef __linux__
            result = ::sync_file_range(op.handle, op.offset, op.length,
                                       static_cast<unsigned>(op.flags));
#else
            errno = ENOSYS;
            result = -1;
#endif
            break;
        case IoOpKind::Splice: {
#ifdef __linux__
            loff_t in_offset = op.offset;
            loff_t out_offset = op.out_offset;
            result =
                ::splice(op.handle, op.offset < 0 ? nullptr : &in_offset,
                         op.out_fd, op.out_offset < 0 ? nullptr : &out_offset,
                         op.length, static_cast<unsigned>(op.flags));
#else
            errno = ENOSYS;
            result = -1;
#endif
            break;
        }
        case IoOpKind::Linkat:
            result =
                ::linkat(op.handle, op.path, op.out_fd, op.path2, op.flags);
            break;
        case IoOpKind::Symlinkat:
            result = ::symlinkat(op.path, op.handle, op.path2);
            break;
        case IoOpKind::Socket:
            result =
                store_descriptor(op, make_socket(op.family, op.socket_kind));
            break;
        case IoOpKind::Connect:
            result = ::connect(op.socket, system_address(op), op.address->size);
            break;
        case IoOpKind::Bind:
            result = ::bind(op.socket, system_address(op), op.address->size);
            break;
        case IoOpKind::Listen:
            result = ::listen(op.socket, op.flags);
            break;
        case IoOpKind::Shutdown:
            result = ::shutdown(op.socket, system_side(op.side));
            break;
        case IoOpKind::Sendmsg:
            result = ::sendmsg(op.socket, op.msg, op.flags | NO_SIGNAL_FLAG);
            break;
        case IoOpKind::Sendv: {
            const struct msghdr message = system_message(op);
            result = ::sendmsg(op.socket, &message,
                               system_flags(op.message_flags) | NO_SIGNAL_FLAG);
            break;
        }
        case IoOpKind::Recvmsg:
            result = ::recvmsg(op.socket, op.msg, op.flags);
            break;
        case IoOpKind::Madvise:
            result = ::madvise(op.buffer, op.length, op.flags);
            break;
        case IoOpKind::Waitid:
            do {
                result = ::waitid(static_cast<idtype_t>(op.idtype),
                                  static_cast<id_t>(op.handle),
                                  static_cast<siginfo_t*>(op.info), op.flags);
            } while (result < 0 && errno == EINTR);
            break;
        case IoOpKind::PollAdd:
            result = to_errno(look(op, -1));
            break;
#ifdef __linux__
        case IoOpKind::Openat2:
            result = store_descriptor(
                op, ::syscall(SYSCALL_OPENAT2, op.handle, op.path, op.how,
                              sizeof(OpenHow)));
            break;
        case IoOpKind::Getxattr:
            result = ::getxattr(op.path, op.xattr->name, op.xattr->value,
                                op.xattr->size);
            break;
        case IoOpKind::Setxattr:
            result = ::setxattr(op.path, op.xattr->name, op.xattr->value,
                                op.xattr->size, op.xattr->flags);
            break;
        case IoOpKind::Fgetxattr:
            result = ::fgetxattr(op.handle, op.xattr->name, op.xattr->value,
                                 op.xattr->size);
            break;
        case IoOpKind::Fsetxattr:
            result = ::fsetxattr(op.handle, op.xattr->name, op.xattr->value,
                                 op.xattr->size, op.xattr->flags);
            break;
        case IoOpKind::Tee:
            result = ::tee(op.handle, op.out_fd, op.length,
                           static_cast<unsigned>(op.flags));
            break;
        case IoOpKind::Pipe:
            result = ::pipe2(op.pipe_fds, op.flags);
            break;
        case IoOpKind::FutexWait:
            if ((static_cast<unsigned>(op.flags) & FUTEX_SIZE_MASK) !=
                IO_FUTEX_SIZE_U32) {
                errno = EINVAL;
                result = -1;
                break;
            }
            do {
                result = ::syscall(
                    SYS_futex, op.futex,
                    futex_operation(FUTEX_WAIT_BITSET_OP, op.flags),
                    static_cast<std::uint32_t>(op.offset), nullptr, nullptr,
                    static_cast<std::uint32_t>(op.futex_mask));
            } while (result < 0 && errno == EINTR);
            break;
        case IoOpKind::FutexWake:
            if ((static_cast<unsigned>(op.flags) & FUTEX_SIZE_MASK) !=
                IO_FUTEX_SIZE_U32) {
                errno = EINVAL;
                result = -1;
                break;
            }
            result =
                ::syscall(SYS_futex, op.futex,
                          futex_operation(FUTEX_WAKE_BITSET_OP, op.flags),
                          static_cast<std::uint32_t>(op.offset), nullptr,
                          nullptr, static_cast<std::uint32_t>(op.futex_mask));
            break;
        case IoOpKind::FutexWaitv:
            do {
                result =
                    ::syscall(SYSCALL_FUTEX_WAITV, op.futex_waitv,
                              static_cast<unsigned>(op.length), 0U, nullptr, 0);
            } while (result < 0 && errno == EINTR);
            break;
        case IoOpKind::EpollCtl:
            result = ::epoll_ctl(op.handle, op.flags,
                                 static_cast<int>(op.offset), op.epoll_events);
            break;
        case IoOpKind::EpollWait:
            result = to_errno(look(op, -1));
            break;
#else
        case IoOpKind::Openat2:
        case IoOpKind::Getxattr:
        case IoOpKind::Setxattr:
        case IoOpKind::Fgetxattr:
        case IoOpKind::Fsetxattr:
        case IoOpKind::Tee:
        case IoOpKind::Pipe:
        case IoOpKind::FutexWait:
        case IoOpKind::FutexWake:
        case IoOpKind::FutexWaitv:
        case IoOpKind::EpollCtl:
        case IoOpKind::EpollWait:
            errno = ENOSYS;
            result = -1;
            break;
#endif
    }
    return result;
}

// One try of `op`, with the value for its result.
std::int64_t run_try(IoOp& op) noexcept {
    const bool closes = is_close(op.kind);
    const std::int64_t result = dstd::detail::probed(
        closes ? dstd::detail::FileCall::Close : dstd::detail::FileCall::IoOp,
        0, [&op](std::size_t) { return run_once(op); });
    if (result >= 0 || (closes && errno == EINTR))
        return std::max<std::int64_t>(result, 0);
    return -errno;
}
}  // namespace

std::int64_t run_blocking(IoOp& op) noexcept {
    std::int64_t result = 0;
    do {
        result = run_try(op);
    } while (result == -EINTR && can_retry(op.kind));
    return result;
}

namespace {
// A wait for a peer and then the call, or -ECANCELED when a cancel came first.
std::int64_t run_when_ready(IoOp& op, int fd, short events,
                            IoThreadPool& pool) noexcept {
    const bool is_read =
        op.kind == IoOpKind::Read || op.kind == IoOpKind::Readv;
    const bool is_look =
        op.kind == IoOpKind::PollAdd || op.kind == IoOpKind::EpollWait;
    const bool has_two_ends =
        op.kind == IoOpKind::Splice || op.kind == IoOpKind::Tee;
    const mode_t type =
        is_read || op.kind == IoOpKind::Splice ? type_of(fd) : 0;
    // A file or a disk never waits for a peer, and keeps what is read.
    const bool is_stored = S_ISREG(type) || S_ISBLK(type);
    if (is_read && is_stored) return run_blocking(op);
    if (is_read && S_ISSOCK(type)) return transfer(op, pool);
    while (
        wait_ready(fd, events, has_two_ends ? op.out_fd : -1, pool, is_read)) {
        if (is_look) {
            const std::int64_t found = look(op, 0);
            if (found != 0) return found;
        } else if (is_stored) {
            return run_blocking(op);
        } else if (pool.begin_take(fd)) {
            const bool is_left = is_ready(fd, events, 0, is_read);
            const std::int64_t result = is_left ? run_try(op) : 0;
            pool.end_take(fd);
            const bool is_again = result == -EINTR && can_retry(op.kind);
            if (is_left && !is_again) return result;
        } else {
            ::poll(nullptr, 0, 1);
        }
    }
    return -ECANCELED;
}
}  // namespace

void ThreadPoolFileOps::execute(IoOp& op) noexcept {
    int fd = -1;
    short events = 0;
    std::int64_t result = 0;
    if (is_transfer(op)) {
        result = transfer(op, pool_);
    } else if (waits_for_peer(op, fd, events)) {
        result = run_when_ready(op, fd, events, pool_);
    } else {
        result = run_blocking(op);
    }

    const bool tracked = !outlasts_cancel(op.kind);
    op.result = result;
    op.complete(op);
    if (tracked) pool_.end_tracked();
}

std::size_t ThreadPoolFileOps::poll(int /*timeout_ms*/) {
    return pool_.flush();
}

int ThreadPoolFileOps::flush() { return static_cast<int>(pool_.flush()); }

}  // namespace dftracer::utils::runtime::io
