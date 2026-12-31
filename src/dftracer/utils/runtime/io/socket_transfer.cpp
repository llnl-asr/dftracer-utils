// SPDX-License-Identifier: MIT
#ifdef __APPLE__
// select() takes descriptors past FD_SETSIZE.
#define _DARWIN_UNLIMITED_SELECT 1
#endif
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/socket_transfer.h>
#include <dftracer/utils/runtime/io/system_types.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>

#ifdef __APPLE__
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/time.h>
#endif

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <limits>

namespace dftracer::utils::runtime::io {

namespace {
#ifdef __APPLE__
// macOS ignores MSG_DONTWAIT on a send. This is MSG_NBIO of its kernel, which
// the header of the SDK leaves out:
// https://github.com/apple-oss-distributions/xnu/blob/xnu-8792.41.9/bsd/sys/socket.h
constexpr int NO_WAIT_SEND = 0x20000;
#else
constexpr int NO_WAIT_SEND = MSG_DONTWAIT;
#endif
using Pieces = std::array<struct iovec, 16>;

// The flags of a recvmsg that make macOS wait in spite of MSG_DONTWAIT.
#ifdef MSG_WAITSTREAM
constexpr int WAIT_FLAGS = MSG_WAITALL | MSG_WAITSTREAM;
#else
constexpr int WAIT_FLAGS = MSG_WAITALL;
#endif

bool is_send(const IoOp& op) noexcept {
    return op.kind == IoOpKind::Send || op.kind == IoOpKind::Sendv ||
           op.kind == IoOpKind::Sendmsg;
}

bool is_raw(const IoOp& op) noexcept {
    return op.kind == IoOpKind::Sendmsg || op.kind == IoOpKind::Recvmsg;
}

bool may_wait(const IoOp& op) noexcept {
    return !is_raw(op) || (op.flags & MSG_DONTWAIT) == 0;
}

bool is_stream(int socket) noexcept {
    int kind = 0;
    socklen_t size = sizeof(kind);
    return ::getsockopt(socket, SOL_SOCKET, SO_TYPE, &kind, &size) == 0 &&
           kind == SOCK_STREAM;
}

std::size_t size_of(const struct msghdr& message) noexcept {
    std::size_t size = 0;
    for (std::size_t i = 0; i < static_cast<std::size_t>(message.msg_iovlen);
         ++i) {
        size += std::min<std::size_t>(
            message.msg_iov[i].iov_len,
            std::numeric_limits<std::size_t>::max() - size);
    }
    return size;
}

struct msghdr message_of(const IoOp& op) noexcept {
    return is_raw(op) ? *op.msg : system_message(op);
}

bool is_read(const IoOp& op) noexcept {
    return op.kind == IoOpKind::Read || op.kind == IoOpKind::Readv;
}

// A read has no flags, and the place of them can hold what an earlier operation
// left there.
MessageFlags flags_of(const IoOp& op) noexcept {
    return is_read(op) ? MessageFlags::None : op.message_flags;
}

// The bytes of the operation, or the error for the count of buffers that every
// system refuses.
std::int64_t size_of(const IoOp& op) noexcept {
    const auto limit = [](std::size_t size) {
        return static_cast<std::int64_t>(std::min<std::size_t>(
            size, std::numeric_limits<std::int64_t>::max()));
    };
    if (op.kind == IoOpKind::Send || op.kind == IoOpKind::Recv ||
        op.kind == IoOpKind::Read)
        return limit(op.length);
    const struct msghdr message = message_of(op);
    const auto count = static_cast<std::int64_t>(message.msg_iovlen);
    if (count < 0 || count > IOV_MAX) return is_read(op) ? -EINVAL : -EMSGSIZE;
    return limit(size_of(message));
}

// The bytes of `whole` from the byte `start`, as far as `pieces` reach.
struct msghdr part_of(const struct msghdr& whole, std::size_t start,
                      Pieces& pieces) noexcept {
    if (start == 0) return whole;
    const auto count = static_cast<std::size_t>(whole.msg_iovlen);
    std::size_t used = 0;
    for (std::size_t i = 0; i < count && used < pieces.size(); ++i) {
        struct iovec piece = whole.msg_iov[i];
        if (start >= piece.iov_len) {
            start -= piece.iov_len;
            continue;
        }
        piece.iov_base = static_cast<char*>(piece.iov_base) + start;
        piece.iov_len -= start;
        start = 0;
        pieces[used++] = piece;
    }
    struct msghdr part = whole;
    part.msg_iov = pieces.data();
    part.msg_iovlen = static_cast<decltype(part.msg_iovlen)>(used);
    return part;
}

// One call that does not wait, or -1 with errno set.
ssize_t move_part(const IoOp& op, std::size_t start) noexcept {
    switch (op.kind) {
        case IoOpKind::Read:
        case IoOpKind::Recv:
            // MSG_WAITALL beats MSG_DONTWAIT on macOS.
            return ::recv(
                op.socket, static_cast<char*>(op.buffer) + start,
                op.length - start,
                (system_flags(flags_of(op)) & ~MSG_WAITALL) | MSG_DONTWAIT);
        case IoOpKind::Readv: {
            struct msghdr message = system_message(op);
            return ::recvmsg(op.handle, &message, MSG_DONTWAIT);
        }
        case IoOpKind::Recvmsg:
            return ::recvmsg(op.socket, op.msg, op.flags | MSG_DONTWAIT);
        case IoOpKind::Send:
            return ::send(op.socket, static_cast<char*>(op.buffer) + start,
                          op.length - start, NO_WAIT_SEND | NO_SIGNAL_FLAG);
        default: {
            Pieces pieces;
            const struct msghdr part = part_of(message_of(op), start, pieces);
            const int flags = op.kind == IoOpKind::Sendmsg ? op.flags : 0;
            return ::sendmsg(op.socket, &part,
                             flags | NO_WAIT_SEND | NO_SIGNAL_FLAG);
        }
    }
}

// Whether a call for `size` bytes can go on while poll() tells of nothing,
// because they are below `mark`, SO_RCVLOWAT or SO_SNDLOWAT, of the socket.
bool is_below_low_mark(int socket, int mark, std::size_t size) noexcept {
    int bytes = 0;
    socklen_t bytes_size = sizeof(bytes);
    return ::getsockopt(socket, SOL_SOCKET, mark, &bytes, &bytes_size) == 0 &&
           bytes > 0 && size < static_cast<std::size_t>(bytes);
}

// Waits until a call for `left` more bytes can go on. A send mostly finds room,
// so the first one goes out unasked. False when the pool was cancelled first.
bool wait_turn(const IoOp& op, std::size_t left, bool was_refused,
               const IoThreadPool& pool) noexcept {
    const bool sends = is_send(op);
    const bool asks = sends ? was_refused : may_wait(op);
    while (!pool.cancelling()) {
        if (!asks ||
            is_ready(op.socket, sends ? POLLOUT : POLLIN, CANCEL_CHECK_MS) ||
            is_below_low_mark(op.socket, sends ? SO_SNDLOWAT : SO_RCVLOWAT,
                              left))
            return true;
    }
    return false;
}

#ifdef __APPLE__
// Whether the last writer of the named pipe `fd` left. The poll and the kevent
// of macOS never tell, only its select does.
bool is_ended_fifo(int fd) {
    struct stat info;
    if (::fstat(fd, &info) != 0 || !S_ISFIFO(info.st_mode)) return false;
    const auto at = static_cast<std::size_t>(fd);
    dstd::Vector<fd_mask> bits(at / NFDBITS + 1);
    bits[at / NFDBITS] = static_cast<fd_mask>(1U << at % NFDBITS);
    struct timeval now{};
    return ::select(fd + 1, reinterpret_cast<fd_set*>(bits.data()), nullptr,
                    nullptr, &now) > 0;
}
#endif
}  // namespace

bool is_ready(int fd, short events, int timeout_ms,
              [[maybe_unused]] bool is_read) {
    // poll() ignores a negative descriptor and would wait out the time.
    if (fd < 0) return true;
    struct pollfd pfd{fd, events, 0};
    const int count = ::poll(&pfd, 1, timeout_ms);
#ifdef __APPLE__
    if (count == 0 && is_read) return is_ended_fifo(fd);
#endif
    return count > 0 || (count < 0 && errno != EINTR);
}

bool wait_ready(int fd, short events, int out_fd, const IoThreadPool& pool,
                bool is_read) {
    // The call reports it, whatever room the other end has.
    if (fd < 0) return true;
    bool is_in_ready = false;
    while (!pool.cancelling()) {
        is_in_ready =
            is_in_ready || is_ready(fd, events, CANCEL_CHECK_MS, is_read);
        if (is_in_ready && is_ready(out_fd, POLLOUT, CANCEL_CHECK_MS))
            return true;
    }
    return false;
}

bool is_transfer(const IoOp& op) noexcept {
    switch (op.kind) {
        case IoOpKind::Send:
        case IoOpKind::Sendv:
        case IoOpKind::Sendmsg:
            return true;
        case IoOpKind::Recv:
            // A second peek gives the same bytes, so it cannot go on.
            return !(has_flag(op.message_flags, MessageFlags::Peek) &&
                     has_flag(op.message_flags, MessageFlags::WaitAll));
        case IoOpKind::Recvmsg:
            return (op.flags & WAIT_FLAGS) == 0;
        default:
            return false;
    }
}

std::int64_t transfer(const IoOp& op, const IoThreadPool& pool) noexcept {
    const std::int64_t size = size_of(op);
    if (size < 0) return size;
    // A read of nothing leaves a datagram where it is.
    if (size == 0 && is_read(op)) return 0;
    const bool goes_on = !is_raw(op) &&
                         has_flag(flags_of(op), MessageFlags::WaitAll) &&
                         is_stream(op.socket);
    std::int64_t moved = 0;
    const auto end = [&moved](std::int64_t error) {
        return moved > 0 ? moved : error;
    };
    bool was_refused = false;
    for (;;) {
        const auto start = static_cast<std::size_t>(moved);
        if (!wait_turn(op, static_cast<std::size_t>(size) - start, was_refused,
                       pool))
            return end(-ECANCELED);
        const ssize_t got = move_part(op, start);
        if (got < 0) {
            const int error = errno;
            if (error != EAGAIN || !may_wait(op)) return end(-error);
            // Room for one peer is not room for each, so do not spin.
            if (was_refused) ::poll(nullptr, 0, 1);
            was_refused = true;
            continue;
        }
        was_refused = false;
        moved += got;
        if (got == 0 || moved == size || !goes_on) return moved;
    }
}

}  // namespace dftracer::utils::runtime::io
