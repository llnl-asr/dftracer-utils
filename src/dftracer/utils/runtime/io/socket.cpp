// SPDX-License-Identifier: MIT
#include <arpa/inet.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>

namespace dftracer::utils::runtime::io {

namespace {

// A write to a closed peer must be an error, never SIGPIPE. macOS has a socket
// option for it and no flag.
#ifdef MSG_NOSIGNAL
constexpr int SEND_FLAGS = MSG_NOSIGNAL;
#else
constexpr int SEND_FLAGS = 0;
#endif

// Max iovec entries sendmsg(2) accepts. glibc only exposes IOV_MAX under XOPEN
// feature macros and spells it UIO_MAXIOV; sysconf is the portable query.
std::size_t max_pieces() noexcept {
    static const std::size_t value = [] {
        long n = ::sysconf(_SC_IOV_MAX);
        if (n > 0) return static_cast<std::size_t>(n);
#if defined(IOV_MAX)
        return static_cast<std::size_t>(IOV_MAX);
#elif defined(UIO_MAXIOV)
        return static_cast<std::size_t>(UIO_MAXIOV);
#else
        return 1024;
#endif
    }();
    return value;
}

dstd::Unexpected<dstd::Error> socket_error(int error, dstd::StringView what) {
    return dstd::Unexpected(dstd::internal::errno_error(error, what));
}

}  // namespace

dstd::Result<dstd::ScopedFd> listen_tcp(dstd::StringView address,
                                        std::uint16_t port, int backlog) {
    if (address.empty()) address = "0.0.0.0";
    struct sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = htons(port);
    if (address.find('\0') != dstd::StringView::npos ||
        ::inet_pton(AF_INET, dstd::String(address).c_str(), &name.sin_addr) !=
            1)
        return dstd::Unexpected(
            dstd::Error::from_format<"{} is not an IPv4 address">(
                dstd::Condition::InvalidArgument, address));

#ifdef SOCK_CLOEXEC
    dstd::ScopedFd listener(::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0));
    if (!listener.valid()) return socket_error(errno, "socket");
#else
    dstd::ScopedFd listener(::socket(AF_INET, SOCK_STREAM, 0));
    if (!listener.valid()) return socket_error(errno, "socket");
    if (::fcntl(listener.get(), F_SETFD, FD_CLOEXEC) != 0)
        return socket_error(errno, "fcntl");
#endif

    // A restart takes the port again while old connections still wait.
    const int on = 1;
    ::setsockopt(listener.get(), SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

    if (::bind(listener.get(), reinterpret_cast<struct sockaddr*>(&name),
               sizeof(name)) != 0)
        return socket_error(errno, dstd::fmt<"bind {}:{}">(address, port));
    if (::listen(listener.get(), backlog) != 0)
        return socket_error(errno, dstd::fmt<"listen {}:{}">(address, port));
    return listener;
}

coro::CoroTask<dstd::Result<dstd::ScopedFd>> accept_connection(
    dstd::NativeHandle listener) {
    for (;;) {
        const ssize_t fd = co_await io::accept(listener, nullptr, nullptr);
        if (fd == -EINTR || fd == -EAGAIN || fd == -ECONNABORTED) continue;
        if (fd < 0) co_return socket_error(static_cast<int>(-fd), "accept");
        dstd::ScopedFd connection(static_cast<int>(fd));
        // A thread of the pool backend waits in the call itself.
        const int flags = ::fcntl(connection.get(), F_GETFL, 0);
        if (flags < 0 || ::fcntl(connection.get(), F_SETFD, FD_CLOEXEC) != 0 ||
            ::fcntl(connection.get(), F_SETFL, flags & ~O_NONBLOCK) < 0)
            co_return socket_error(errno, "fcntl");
        co_return connection;
    }
}

coro::CoroTask<dstd::Result<std::size_t>> receive(dstd::NativeHandle socket,
                                                  dstd::Span<char> buffer) {
    for (;;) {
        const ssize_t got =
            co_await io::recv(socket, buffer.data(), buffer.size(), 0);
        if (got == -EINTR) continue;
        if (got < 0) co_return socket_error(static_cast<int>(-got), "recv");
        co_return static_cast<std::size_t>(got);
    }
}

coro::CoroTask<dstd::Result<void>> send_all(
    dstd::NativeHandle socket, dstd::Span<const dstd::StringView> pieces) {
    if (std::ranges::all_of(pieces, &dstd::StringView::empty))
        co_return dstd::Result<void>{};
#ifdef SO_NOSIGPIPE
    // It fails for a connection that is already broken.
    const int on = 1;
    if (::setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on)) != 0)
        co_return socket_error(errno, "send");
#endif
    dstd::Vector<struct iovec> parts;
    parts.reserve(std::min(pieces.size(), max_pieces()));
    std::size_t next = 0;   // the first piece that is not in `parts` yet
    std::size_t first = 0;  // the first part with bytes left
    for (;;) {
        if (first == parts.size()) {
            parts.clear();
            first = 0;
            for (; next < pieces.size() && parts.size() < max_pieces(); ++next)
                if (!pieces[next].empty())
                    parts.push_back({const_cast<char*>(pieces[next].data()),
                                     pieces[next].size()});
            if (parts.empty()) co_return dstd::Result<void>{};
        }
        struct msghdr message{};
        message.msg_iov = parts.data() + first;
        message.msg_iovlen =
            static_cast<decltype(message.msg_iovlen)>(parts.size() - first);
        const ssize_t sent = co_await io::sendmsg(socket, &message, SEND_FLAGS);
        if (sent == -EINTR) continue;
        if (sent <= 0)
            co_return socket_error(sent == 0 ? EIO : static_cast<int>(-sent),
                                   "send");
        auto left = static_cast<std::size_t>(sent);
        while (left != 0) {
            struct iovec& part = parts[first];
            const std::size_t used = std::min(left, part.iov_len);
            part.iov_base = static_cast<char*>(part.iov_base) + used;
            part.iov_len -= used;
            left -= used;
            if (part.iov_len == 0) ++first;
        }
    }
}

}  // namespace dftracer::utils::runtime::io
