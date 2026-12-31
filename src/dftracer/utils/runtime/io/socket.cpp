// SPDX-License-Identifier: MIT
#include <arpa/inet.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/os.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/runtime/io/ops.h>
#include <dftracer/utils/runtime/io/socket.h>
#include <dftracer/utils/runtime/io/system_types.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <utility>

namespace dftracer::utils::runtime::io {

namespace {

// Max pieces sendmsg(2) accepts. glibc only exposes IOV_MAX under XOPEN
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

bool parse_ipv4(dstd::StringView text, struct in_addr& out) noexcept {
    char name[INET_ADDRSTRLEN] = {};
    if (text.size() >= sizeof(name) ||
        text.find('\0') != dstd::StringView::npos)
        return false;
    text.copy(name, text.size());
    return ::inet_pton(AF_INET, name, &out) == 1;
}

}  // namespace

dstd::Result<dstd::ScopedSocket> listen_tcp(dstd::StringView address,
                                            std::uint16_t port, int backlog) {
    if (address.empty()) address = "0.0.0.0";
    struct sockaddr_in name{};
    name.sin_family = AF_INET;
    name.sin_port = htons(port);
    if (!parse_ipv4(address, name.sin_addr))
        return dstd::Unexpected(
            dstd::Error::from_format<"{} is not an IPv4 address">(
                dstd::Condition::InvalidArgument, address));

    dstd::ScopedSocket listener(
        make_socket(SocketFamily::Ipv4, SocketKind::Stream));
    if (!listener.valid()) return socket_error(errno, "socket");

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

coro::CoroTask<dstd::Result<dstd::ScopedSocket>> accept_connection(
    dstd::NativeSocket listener) {
    for (;;) {
        auto accepting = io::accept(listener);
        auto accepted = co_await accepting;
        if (!accepted) {
            const int error = accepted.error();
            if (error == EINTR || error == EAGAIN || error == ECONNABORTED)
                continue;
            co_return socket_error(error, "accept");
        }
        co_return std::move(*accepted);
    }
}

coro::CoroTask<dstd::Result<std::size_t>> receive(dstd::NativeSocket socket,
                                                  dstd::Span<char> buffer) {
    for (;;) {
        const std::int64_t got =
            co_await io::recv(socket, buffer.data(), buffer.size());
        if (got == -EINTR) continue;
        if (got < 0) co_return socket_error(static_cast<int>(-got), "recv");
        co_return static_cast<std::size_t>(got);
    }
}

coro::CoroTask<dstd::Result<void>> send_all(
    dstd::NativeSocket socket, dstd::Span<const dstd::StringView> pieces) {
    if (std::ranges::all_of(pieces, &dstd::StringView::empty))
        co_return dstd::Result<void>{};
#ifdef SO_NOSIGPIPE
    // It fails for a connection that is already broken.
    const int on = 1;
    if (::setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on)) != 0)
        co_return socket_error(errno, "send");
#endif
    dstd::Vector<Buffer> parts;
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
        const auto left_parts = dstd::Span<const Buffer>(parts).subspan(first);
        const std::int64_t sent = co_await io::sendv(socket, left_parts);
        if (sent == -EINTR) continue;
        if (sent <= 0)
            co_return socket_error(sent == 0 ? EIO : static_cast<int>(-sent),
                                   "send");
        auto left = static_cast<std::size_t>(sent);
        while (left != 0) {
            Buffer& part = parts[first];
            const std::size_t used = std::min(left, part.size);
            part.data = static_cast<char*>(part.data) + used;
            part.size -= used;
            left -= used;
            if (part.size == 0) ++first;
        }
    }
}

void interrupt(dstd::NativeSocket socket) noexcept {
    ::shutdown(socket, SHUT_RDWR);
}

bool peer_has_closed(dstd::NativeSocket socket) noexcept {
    char byte;
    const ssize_t got = ::recv(socket, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
    return got == 0 || (got < 0 && errno != EAGAIN && errno != EWOULDBLOCK);
}

dstd::Vector<dstd::String> machine_names(bool full) {
    dstd::Vector<dstd::String> names;
    char name[256] = {};
    if (::gethostname(name, sizeof(name) - 1) != 0) return names;
    const dstd::StringView own = name;
    if (own.empty()) return names;
    names.emplace_back(own);
    names.emplace_back(own.substr(0, own.find('.')));
    if (!full) return names;
    struct addrinfo hints{};
    hints.ai_flags = AI_CANONNAME;
    struct addrinfo* found = nullptr;
    if (::getaddrinfo(name, nullptr, &hints, &found) != 0) return names;
    if (found->ai_canonname != nullptr) names.emplace_back(found->ai_canonname);
    ::freeaddrinfo(found);
    return names;
}

bool is_ipv4_address(dstd::StringView text) noexcept {
    struct in_addr address;
    return parse_ipv4(text, address);
}

}  // namespace dftracer::utils::runtime::io
