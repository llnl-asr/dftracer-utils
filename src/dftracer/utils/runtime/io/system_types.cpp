// SPDX-License-Identifier: MIT
#include <dftracer/utils/runtime/io/system_types.h>
#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <type_traits>

namespace dftracer::utils::runtime::io {

static_assert(sizeof(Buffer) == sizeof(struct iovec) &&
                  alignof(Buffer) == alignof(struct iovec) &&
                  offsetof(Buffer, data) == offsetof(struct iovec, iov_base) &&
                  offsetof(Buffer, size) == offsetof(struct iovec, iov_len) &&
                  sizeof(Buffer::size) == sizeof(iovec::iov_len),
              "Buffer is the system's struct iovec");
static_assert(sizeof(SocketAddress::bytes) == sizeof(struct sockaddr_storage) &&
                  alignof(SocketAddress) >= alignof(struct sockaddr_storage) &&
                  offsetof(SocketAddress, bytes) == 0,
              "SocketAddress has room for every address of the system");
static_assert(std::is_same_v<socklen_t, std::uint32_t>,
              "the system can store the size of an address");

socklen_t* offer_address_room(IoOp& op) noexcept {
    if (op.address == nullptr) return nullptr;
    op.address->size = sizeof(op.address->bytes);
    return &op.address->size;
}

struct msghdr system_message(const IoOp& op) noexcept {
    struct msghdr message{};
    message.msg_iov = const_cast<struct iovec*>(system_buffers(op));
    message.msg_iovlen =
        static_cast<decltype(message.msg_iovlen)>(op.buffer_count);
    return message;
}

int system_family(SocketFamily family) noexcept {
    switch (family) {
        case SocketFamily::Ipv4:
            return AF_INET;
        case SocketFamily::Ipv6:
            return AF_INET6;
        case SocketFamily::Unix:
            return AF_UNIX;
    }
    return AF_UNSPEC;
}

int system_kind(SocketKind kind) noexcept {
    return kind == SocketKind::Datagram ? SOCK_DGRAM : SOCK_STREAM;
}

int system_side(ShutdownSide side) noexcept {
    switch (side) {
        case ShutdownSide::Receive:
            return SHUT_RD;
        case ShutdownSide::Send:
            return SHUT_WR;
        case ShutdownSide::Both:
            break;
    }
    return SHUT_RDWR;
}

int system_flags(MessageFlags flags) noexcept {
    return (has_flag(flags, MessageFlags::Peek) ? MSG_PEEK : 0) |
           (has_flag(flags, MessageFlags::WaitAll) ? MSG_WAITALL : 0);
}

#ifndef __linux__
static int close_failed(int fd) noexcept {
    const int error = errno;
    ::close(fd);
    errno = error;
    return -1;
}

// What the flags of the call do on Linux.
static int finish_socket(int fd) noexcept {
    if (fd < 0) return fd;
    if (::fcntl(fd, F_SETFD, FD_CLOEXEC) != 0) return close_failed(fd);
#ifdef SO_NOSIGPIPE
    const int on = 1;
    // No error: macOS refuses it for a socket whose peer left already.
    ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif
    return fd;
}
#endif

int make_socket(SocketFamily family, SocketKind kind) noexcept {
#ifdef __linux__
    return ::socket(system_family(family), system_kind(kind) | SOCK_CLOEXEC, 0);
#else
    return finish_socket(::socket(system_family(family), system_kind(kind), 0));
#endif
}

int accept_socket(IoOp& op) noexcept {
    struct sockaddr* const peer = system_address(op);
    socklen_t* const peer_size = offer_address_room(op);
#ifdef __linux__
    return ::accept4(op.socket, peer, peer_size, SOCK_CLOEXEC);
#else
    const int fd = finish_socket(::accept(op.socket, peer, peer_size));
    if (fd < 0) return fd;
    // Only Linux does not take this from the listener.
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ((flags & O_NONBLOCK) != 0 &&
                      ::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) != 0))
        return close_failed(fd);
    return fd;
#endif
}

int system_open_flags(dstd::OpenOptions options) noexcept {
    if (options.caching == dstd::Caching::Bypass) return -EINVAL;
    const auto flags = dstd::File::native_open_flags(options);
    return flags ? *flags : -EINVAL;
}

std::int64_t store_descriptor(IoOp& op, std::int64_t made) noexcept {
    if (made < 0) {
        if (op.kind == IoOpKind::Accept && op.address != nullptr) {
            op.address->size = 0;
        }
        return made;
    }
    const auto descriptor = static_cast<int>(made);
    if (op.kind == IoOpKind::Accept) {
        op.accepted = descriptor;
    } else if (op.kind == IoOpKind::Socket) {
        op.socket = descriptor;
    } else {
        op.handle = descriptor;
    }
    return 0;
}

}  // namespace dftracer::utils::runtime::io
